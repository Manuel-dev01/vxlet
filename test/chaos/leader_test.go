package chaos

import (
	"cmp"
	"context"
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/Manuel-dev01/vxlet/internal/report"
	"github.com/Manuel-dev01/vxlet/internal/state"
	"github.com/Manuel-dev01/vxlet/test/kubeapi"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

const (
	// takeoversVariable is how often TestTakeover kills the leader: three times when it is not set.
	takeoversVariable = "VXLET_CHAOS_TAKEOVERS"
	// takeoverMost is how long the node may be without a vxlet: 15 s for the Lease and twice the 4.4 s between two looks
	// at it at the most, and what vxlet takes to start.
	takeoverMost = 30 * time.Second
)

// host is a server with a vxlet: its own address, where its relay is, and its own files.
type host struct {
	address, port string
	socket        string // of its CSI driver
	flags         []string
}

// hosts are two servers. Both addresses are of this computer, so what is listened on has to be told apart by them.
func (w *world) hosts() [2]*host {
	w.Helper()
	var both [2]*host
	for i := range both {
		address := fmt.Sprint("127.0.0.", i+1)
		ports, err := kubeapi.FreePorts(1)
		if err != nil {
			w.Fatal(err)
		}
		_, port, _ := net.SplitHostPort(ports[0])
		dir := filepath.Join(w.dir, fmt.Sprint("host-", i+1))
		if err := os.MkdirAll(dir, 0o700); err != nil {
			w.Fatal(err)
		}
		socket := filepath.Join(dir, "csi.sock")
		both[i] = &host{address, port, socket, []string{"--leader-elect", "--kubelet-address=" + address, "--kubelet-port=" + port,
			"--listen=" + net.JoinHostPort(address, port), "--dir=" + dir, "--csi-socket=" + socket}}
	}
	return both
}

func (h *host) serves() bool {
	conn, err := net.DialTimeout("tcp", net.JoinHostPort(h.address, h.port), time.Second)
	if err == nil {
		_ = conn.Close()
	}
	return err == nil
}

// standsBy waits until a vxlet knows that another one leads.
func (w *world) standsBy(one *vxlet, at *host) {
	w.Helper()
	w.until("the second vxlet stands by", func() bool { return one.has("this one stands by") })
	// The file of the socket can be there still, of the vxlet that was killed.
	conn, err := net.DialTimeout("unix", at.socket, time.Second)
	if err == nil {
		_ = conn.Close()
	}
	if at.serves() || err == nil || one.has("the node is up") {
		w.Error("a vxlet that stands by serves something")
	}
}

// census keeps every machine that each pod has had, until the test ends.
type census struct {
	mu  sync.Mutex
	had map[string]map[string]bool // by the pod's uid
}

func (w *world) count() *census {
	c := &census{had: map[string]map[string]bool{}}
	ctx, stop := context.WithCancel(context.Background())
	ended := make(chan struct{})
	w.Cleanup(func() { stop(); <-ended })
	go func() {
		defer close(ended)
		// An answer takes 5 ms to get to a vxlet, so a machine that one finds and removes again is there for longer.
		for ; ctx.Err() == nil; time.Sleep(2 * time.Millisecond) {
			list, err := w.virtax.Machine.List(ctx, &machinepb.ListRequest{Matching: &modelpb.Matching{Labels: state.ForCluster(clusterName, state.RolePod)}})
			if err != nil {
				continue
			}
			c.mu.Lock()
			for _, one := range list.GetMachines() {
				uid := one.GetLabels()[state.LabelPodUID]
				if c.had[uid] == nil {
					c.had[uid] = map[string]bool{}
				}
				c.had[uid][one.GetId()] = true
			}
			c.mu.Unlock()
		}
	}()
	return c
}

func (c *census) check(t *testing.T) (pods int) {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	for uid, machines := range c.had {
		if len(machines) != 1 {
			t.Errorf("the pod %s has had %d machines", uid, len(machines))
		}
	}
	return len(c.had)
}

// reachedAt fails when Kubernetes does not reach the kubelet API at a host.
func (w *world) reachedAt(at *host, pod string) {
	w.Helper()
	w.until("the node has the address of its new vxlet", func() bool {
		node, err := w.kube.CoreV1().Nodes().Get(w.Context(), nodeName, metav1.GetOptions{})
		return err == nil && len(node.Status.Addresses) == 1 && node.Status.Addresses[0].Address == at.address &&
			fmt.Sprint(node.Status.DaemonEndpoints.KubeletEndpoint.Port) == at.port
	})
	if _, err := w.kube.CoreV1().Pods(w.namespace).GetLogs(pod, &corev1.PodLogOptions{}).DoRaw(w.Context()); err != nil {
		w.Errorf("logs through %s: %v", at.address, err)
	}
}

// The leader is killed while it makes pods, again and again, and the vxlet on the other host goes on.
func TestTakeover(t *testing.T) {
	times := 3
	if text := os.Getenv(takeoversVariable); text != "" {
		var err error
		if times, err = strconv.Atoi(text); err != nil || times < 1 {
			t.Fatalf("%s=%q is no number of times", takeoversVariable, text)
		}
	}
	w := newWorld(t)
	w.fake.Latency("Machine.Create", 50*time.Millisecond)
	w.fake.Latency("Disk.Copy", 20*time.Millisecond)
	machines, on := w.count(), w.hosts()

	leader := w.start(on[0].flags...)
	w.deploy("api", 1)
	w.pod("stays")
	w.converges()
	standby := w.begin("", on[1].flags...)
	w.standsBy(standby, on[1])
	var took []time.Duration
	midway := 0
	for n := range times {
		w.vxlet = leader
		const fresh = 12
		had := len(w.machines())
		w.scale("api", int32(4*(n+1)))
		var left int
		var killed time.Time
		for i, last := 0, 4+rand.IntN(fresh-4); i < fresh; i++ { // one after the other, so that each has got to another step
			w.pod(fmt.Sprintf("one-%d-%d", n, i))
			time.Sleep(time.Duration(10+rand.IntN(20)) * time.Millisecond)
			if i == last {
				leader.kill()
				killed, left = time.Now(), len(w.machines())
			}
		}
		leader, standby = standby, leader
		on[0], on[1] = on[1], on[0]
		w.vxlet = leader // the one that is to go on
		w.isUp(leader)
		took = append(took, time.Since(killed))
		w.converges()
		w.reachedAt(on[0], "stays")
		all := len(w.machines())
		t.Logf("takeover %d: %v, with %d of %d new machines made when the leader was killed", n+1, took[n].Round(time.Millisecond), left-had, all-had)
		if left < all {
			midway++
		}
		if took[n] > takeoverMost {
			t.Errorf("it took longer than %v", takeoverMost)
		}
		standby = w.begin("", on[1].flags...) // as systemd would
		w.standsBy(standby, on[1])
	}
	t.Logf("%d pods had one machine each", machines.check(t))
	if n := w.restarts(); n != 0 {
		t.Errorf("the containers were started again %d times", n)
	}
	if midway == 0 {
		t.Error("the leader was never killed while it had machines to make")
	}
	slices.SortFunc(took, cmp.Compare)
	t.Logf("from the kill until the node is up: %v at the least, %v in the middle, %v at the most", took[0], took[len(took)/2], took[len(took)-1])
}

// A leader that is cut off from Kubernetes, and still reaches virtax, ends itself before the other begins.
func TestLeaderIsCutOff(t *testing.T) {
	w := newWorld(t)
	ports, err := kubeapi.FreePorts(1)
	if err != nil {
		t.Fatal(err)
	}
	way := newLink(t, ports[0], strings.TrimPrefix(shared.api.Config.Host, "https://"))
	machines, on := w.count(), w.hosts()
	leader := w.start(append(on[0].flags, "--kubeconfig="+w.limited("https://"+ports[0]))...)
	other := w.begin("", append(on[1].flags, "--kubeconfig="+w.limited(""))...)
	w.vxlet = leader
	w.standsBy(other, on[1])
	w.pod("web")
	w.ready("web")
	w.fake.Latency("Machine.Create", 50*time.Millisecond)
	for i := range 8 {
		w.pod(fmt.Sprint("one-", i))
	}
	time.Sleep(200 * time.Millisecond)
	way.down()
	cut := time.Now()
	select {
	case <-leader.ended:
	case <-time.After(takeoverMost):
		t.Fatal("the leader goes on without its Lease")
	}
	ended := time.Now()
	if code := leader.cmd.ProcessState.ExitCode(); code != 1 || !leader.has("does not run the node any more") {
		t.Errorf("it ended with %d", code)
	}
	if other.has("this vxlet runs the node") || on[1].serves() {
		t.Error("the other began before the end of the leader")
	}
	w.vxlet = other
	w.isUp(other)
	t.Logf("cut off: the leader ended after %v, and the other was up %v later", ended.Sub(cut).Round(time.Millisecond), time.Since(ended).Round(time.Millisecond))
	w.converges()
	w.reachedAt(on[1], "web")
	machines.check(t)
}

// Somebody else writes himself into the Lease, as when the leader's server was frozen for a while. It ends within
// some seconds, and another starts anew.
func TestLeaseIsTaken(t *testing.T) {
	w := newWorld(t)
	on := w.hosts()
	leader := w.start(on[0].flags...)
	leases := w.kube.CoordinationV1().Leases(report.Namespace)
	for {
		lease, err := leases.Get(t.Context(), "vxlet-"+nodeName, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		who, now := "somebody", metav1.NowMicro()
		lease.Spec.HolderIdentity, lease.Spec.RenewTime = &who, &now
		if _, err := leases.Update(t.Context(), lease, metav1.UpdateOptions{}); err == nil {
			break // or it was renewed in between
		}
	}
	began := time.Now()
	select {
	case <-leader.ended:
		t.Logf("the leader ended after %v", time.Since(began).Round(time.Millisecond))
	case <-time.After(5 * time.Second):
		t.Fatal("the leader goes on, and another holds the Lease")
	}
}
