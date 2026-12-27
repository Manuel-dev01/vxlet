package chaos

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/registry"
	"github.com/google/go-containerregistry/pkg/v1/random"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"google.golang.org/grpc"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/Manuel-dev01/vxlet/agent/guest/guesttest"
	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/internal/chaos"
	"github.com/Manuel-dev01/vxlet/internal/state"
	"github.com/Manuel-dev01/vxlet/test/kubeapi"
	"github.com/Manuel-dev01/vxlet/test/proc"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

const (
	nodeName    = "virtax-amd64"
	clusterName = "chaos"
	// convergeTime is what the design gives a controller to converge in after it was started again.
	convergeTime = 60 * time.Second
	// scanTime is how long a virus scanner may take to get to know the program.
	scanTime = 6 * time.Minute
	// pointTime is how long a captured point takes to be ready, so that there is a time in which it is not.
	pointTime = 400 * time.Millisecond
	// answerTime is how long an answer of virtax is on its way. A controller that is killed meanwhile has made a
	// change that it never heard of.
	answerTime = 5 * time.Millisecond
)

// shared is what all tests use: one Kubernetes API, one vxlet binary and one registry.
var shared struct {
	scratch string
	once    sync.Once
	err     error
	api     *kubeapi.API
	vxlet   string
	images  *httptest.Server
	image   string
}

func TestMain(m *testing.M) { os.Exit(run(m)) }

func run(m *testing.M) (code int) {
	var err error
	if shared.scratch, err = os.MkdirTemp("", "vxlet-chaos-"); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer func() { _ = os.RemoveAll(shared.scratch) }()
	defer func() {
		if shared.images != nil {
			shared.images.Close()
		}
		if shared.api == nil {
			return
		}
		if err := shared.api.Stop(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			code = max(code, 1)
		}
	}()
	return m.Run()
}

func setUp() error {
	assets := os.Getenv(kubeapi.Variable)
	built := filepath.Join(shared.scratch, "vxlet")
	if runtime.GOOS == "windows" {
		built += ".exe"
	}
	build := exec.Command("go", "build", "-trimpath", "-buildvcs=false", "-o", built, "../../cmd/vxlet")
	if said, err := build.CombinedOutput(); err != nil {
		return fmt.Errorf("build vxlet: %w\n%s", err, said)
	}
	shared.vxlet = built
	// On Windows a virus scanner may look into a program that it has not seen before by running it, several times and
	// next to the start that was asked for. One of those would have the port of a test's vxlet, or be a second
	// controller. It is let finish. The same source gives the same program, so it has to do that once.
	for end := time.Now().Add(scanTime); ; {
		began := time.Now()
		if said, err := exec.Command(built, "version").CombinedOutput(); err != nil {
			return fmt.Errorf("run vxlet: %w\n%s", err, said)
		}
		if time.Since(began) < 2*time.Second || time.Now().After(end) {
			break
		}
	}

	shared.images = httptest.NewServer(registry.New(registry.Logger(slog.NewLogLogger(slog.DiscardHandler, slog.LevelInfo))))
	shared.image = strings.TrimPrefix(shared.images.URL, "http://") + "/app:v1"
	ref, err := name.ParseReference(shared.image)
	if err != nil {
		return err
	}
	image, err := random.Image(100, 1)
	if err != nil {
		return err
	}
	if err := remote.Write(ref, image); err != nil {
		return err
	}
	shared.api, err = kubeapi.Start(context.Background(), assets, shared.scratch)
	return err
}

// world is a Kubernetes cluster with vxlet, and the virtax cluster under it.
type world struct {
	*testing.T
	kube      *kubernetes.Clientset
	fake      *fakecontrol.Control
	virtax    *client.Client // past the link, so it works when the link does not
	link      *link
	guests    *guests
	namespace string
	sets      *replicaSets
	checker   *Checker

	dir, socket, listen, key string
	vxlet                    *vxlet // the one that runs, or ran last
	all                      []*vxlet
}

// newWorld makes a world without a vxlet. It is empty: what other tests had in Kubernetes is gone.
func newWorld(t *testing.T, options ...fakecontrol.Option) *world {
	t.Helper()
	if os.Getenv(kubeapi.Variable) == "" {
		t.Skipf("%s is not set: it names the directory with etcd and kube-apiserver. See test/kubeapi for where to get them", kubeapi.Variable)
	}
	shared.once.Do(func() { shared.err = setUp() })
	if shared.err != nil {
		t.Fatal(shared.err)
	}
	guests := &guests{boots: guesttest.Boots(t), machines: map[string]*agent{}}
	options = append([]fakecontrol.Option{
		fakecontrol.GuestService(agentv1.ServiceName, guests.start), fakecontrol.PointsReadyAfter(pointTime),
	}, options...)
	w := &world{
		T: t, kube: shared.api.Client, fake: fakecontrol.New(t, options...), guests: guests,
		namespace: "t-" + strings.ToLower(rand.Text()[:8]), key: hex.EncodeToString([]byte(rand.Text())),
	}
	w.virtax = w.fake.Dial()
	ports, err := kubeapi.FreePorts(2)
	if err != nil {
		t.Fatal(err)
	}
	w.listen = ports[0]
	w.link = newLink(t, ports[1], strings.TrimPrefix(w.fake.Endpoint(), "http://"))
	w.checker = &Checker{Virtax: w.virtax, Kube: w.kube, Cluster: clusterName, Node: nodeName, Table: func() uint64 { return w.vxlet.table.Load() }}

	if w.dir, err = os.MkdirTemp("", "v"); err != nil { // a socket's path has about a hundred characters at most
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(w.dir) })
	w.socket = filepath.Join(w.dir, "csi.sock")

	if err := shared.api.Namespace(t.Context(), w.namespace); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.clear)
	w.sets = playReplicaSets(w)
	t.Cleanup(func() {
		w.sets.stop()
		for _, one := range w.all {
			one.kill()
		}
		for _, one := range w.all {
			for _, line := range one.errors() {
				t.Logf("%s: %s", filepath.Base(one.file), line)
			}
		}
		if t.Failed() && w.vxlet != nil {
			t.Logf("the end of vxlet's log:\n%s", w.vxlet.tail())
		}
	})
	return w
}

// clear takes out of Kubernetes what the test had there.
func (w *world) clear() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	now := metav1.NewDeleteOptions(0)
	err := errors.Join(
		w.kube.AppsV1().ReplicaSets(w.namespace).DeleteCollection(ctx, *now, metav1.ListOptions{}),
		w.kube.CoreV1().Pods(w.namespace).DeleteCollection(ctx, *now, metav1.ListOptions{}),
		w.kube.DiscoveryV1().EndpointSlices(w.namespace).DeleteCollection(ctx, *now, metav1.ListOptions{}),
		w.kube.CoreV1().Nodes().DeleteCollection(ctx, *now, metav1.ListOptions{}),
	)
	services, failed := w.kube.CoreV1().Services(w.namespace).List(ctx, metav1.ListOptions{})
	err = errors.Join(err, failed)
	for i := range services.Items {
		err = errors.Join(err, w.kube.CoreV1().Services(w.namespace).Delete(ctx, services.Items[i].Name, *now))
	}
	if err != nil {
		w.Error(err)
	}
}

// guests has the agents of the machines, so that a test can kill one.
type guests struct {
	boots func(fakecontrol.Host, any) *guesttest.Machine

	mu       sync.Mutex
	machines map[string]*agent // by machine
}

// agent is the guest service of one machine, whichever process serves it now.
type agent struct {
	now atomic.Pointer[guesttest.Machine]
}

func (g *guests) start(host fakecontrol.Host, memory any) fakecontrol.Guest {
	one := &agent{}
	one.now.Store(g.boots(host, memory))
	g.mu.Lock()
	defer g.mu.Unlock()
	g.machines[host.Machine()] = one
	return one
}

func (a *agent) Memory() any { return a.now.Load().Memory() }

// Register has each call go to the agent that runs then.
func (a *agent) Register(to grpc.ServiceRegistrar) { a.now.Load().Register(redirect{to, a}) }

type redirect struct {
	to grpc.ServiceRegistrar
	a  *agent
}

func (r redirect) RegisterService(service *grpc.ServiceDesc, first any) {
	calls := *service
	calls.Methods = nil
	for _, one := range service.Methods {
		handler := one.Handler
		one.Handler = func(_ any, ctx context.Context, read func(any) error, around grpc.UnaryServerInterceptor) (any, error) {
			return handler(ticking{r.a.now.Load()}, ctx, read, around)
		}
		calls.Methods = append(calls.Methods, one)
	}
	r.to.RegisterService(&calls, first)
}

// ticking is an agent on a machine whose processor has done something, as every real one has. vxlet takes a count of 0
// for one that began anew, and then no pod would sleep.
type ticking struct{ *guesttest.Machine }

func (a ticking) Stats(ctx context.Context, r *agentv1.StatsRequest) (*agentv1.PodStats, error) {
	stats, err := a.Machine.Stats(ctx, r)
	if err == nil && stats.CpuUsageCoreNanoseconds == 0 {
		stats.CpuUsageCoreNanoseconds = 1
	}
	return stats, err
}

// restart is what init does when the agent of a machine was killed.
func (g *guests) restart(t testing.TB, machine string) {
	t.Helper()
	g.mu.Lock()
	one := g.machines[machine]
	g.mu.Unlock()
	if one == nil {
		t.Fatalf("no agent runs in %s", machine)
	}
	next, err := one.now.Load().Again(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	one.now.Store(next)
}

// link is the network between vxlet and virtax. It can be cut, and what comes back over it takes a while.
type link struct {
	t           testing.TB
	to, address string

	mu       sync.Mutex
	listener net.Listener
	open     map[net.Conn]bool
	running  sync.WaitGroup
}

func newLink(t testing.TB, address, to string) *link {
	l := &link{t: t, to: to, address: address, open: map[net.Conn]bool{}}
	l.up()
	t.Cleanup(func() { l.down(); l.running.Wait() })
	return l
}

func (l *link) up() {
	l.t.Helper()
	listener, err := net.Listen("tcp", l.address)
	if err != nil {
		l.t.Fatal(err)
	}
	l.mu.Lock()
	l.listener = listener
	l.mu.Unlock()
	l.running.Go(func() {
		for {
			from, err := listener.Accept()
			if err != nil {
				return
			}
			l.running.Go(func() { l.carry(listener, from) })
		}
	})
}

// down cuts every connection, and takes no other.
func (l *link) down() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.listener != nil {
		_ = l.listener.Close()
	}
	l.listener = nil
	for one := range l.open {
		_ = one.Close()
	}
}

// carry sees to one connection. It takes it only while the listener that it came from is up.
func (l *link) carry(by net.Listener, from net.Conn) {
	to, err := net.Dial("tcp", l.to)
	if err != nil {
		_ = from.Close()
		return
	}
	l.mu.Lock()
	if l.listener != by {
		_, _ = from.Close(), to.Close()
	}
	l.open[from], l.open[to] = true, true
	l.mu.Unlock()
	defer func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		delete(l.open, from)
		delete(l.open, to)
	}()

	type piece struct {
		bytes []byte
		at    time.Time
	}
	answers := make(chan piece, 1024)
	var parts sync.WaitGroup
	parts.Go(func() {
		_, _ = io.Copy(to, from)
		_ = to.Close()
	})
	parts.Go(func() {
		defer close(answers)
		for {
			buffer := make([]byte, 32<<10)
			n, err := to.Read(buffer)
			if n > 0 {
				answers <- piece{buffer[:n], time.Now().Add(answerTime)}
			}
			if err != nil {
				return
			}
		}
	})
	parts.Go(func() {
		for one := range answers {
			time.Sleep(time.Until(one.at))
			if _, err := from.Write(one.bytes); err != nil {
				_ = to.Close()
			}
		}
		_ = from.Close()
	})
	parts.Wait()
}

// vxlet is one run of the binary.
type vxlet struct {
	cmd   *exec.Cmd
	file  string        // its log
	ended chan struct{} // closed when it has
	table atomic.Uint64 // the newest Service table that it told of
	up    chan struct{} // closed once it says that the node is up
	trap  atomic.Value  // the crash point that it killed itself at
}

// begin starts vxlet, to be killed at a crash point when one is given. Flags in more are used in place of the usual ones.
func (w *world) begin(crashAt string, more ...string) *vxlet {
	w.Helper()
	_, port, err := net.SplitHostPort(w.listen)
	if err != nil {
		w.Fatal(err)
	}
	one := &vxlet{ended: make(chan struct{}), up: make(chan struct{}), file: filepath.Join(w.dir, fmt.Sprintf("vxlet-%d.log", len(w.all)))}
	one.cmd = exec.Command(shared.vxlet, "up", "--debug", "--cluster="+clusterName, "--kubeconfig="+shared.api.Kubeconfig,
		"--kubelet-address=127.0.0.1", "--kubelet-port="+port, "--listen="+w.listen, "--service-cidr="+kubeapi.ServiceCIDR,
		"--dir="+filepath.Join(w.dir, "state"), "--csi-socket="+w.socket, "--debug-listen=", "--wake-listen=")
	one.cmd.Args = append(one.cmd.Args, more...)
	one.cmd.Env = append(w.environment(), chaos.Variable+"="+crashAt)
	log, err := os.Create(one.file)
	if err != nil {
		w.Fatal(err)
	}
	read, write, err := os.Pipe()
	if err != nil {
		w.Fatal(err)
	}
	one.cmd.Stdout, one.cmd.Stderr = write, write
	if err := proc.Start(one.cmd); err != nil {
		w.Fatal(err)
	}
	_ = write.Close()
	go func() {
		defer close(one.ended)
		one.follow(read, log)
		_ = one.cmd.Wait()
		_, _ = read.Close(), log.Close()
	}()
	w.vxlet, w.all = one, append(w.all, one)
	return one
}

// environment is this process's, but for the clusters that it may name.
func (w *world) environment() []string {
	var kept []string
	for _, one := range os.Environ() {
		if !strings.HasPrefix(one, "VIRTAX_") && !strings.HasPrefix(one, "KUBECONFIG=") && !strings.HasPrefix(one, chaos.Variable+"=") {
			kept = append(kept, one)
		}
	}
	return append(kept, "VIRTAX_API=http://"+w.link.address, "VIRTAX_API_KEY="+w.key)
}

// follow keeps what vxlet writes until it has ended, and takes from it what the test wants to know.
func (v *vxlet) follow(from io.Reader, to io.Writer) {
	lines := bufio.NewScanner(from)
	lines.Buffer(nil, 1<<20)
	for lines.Scan() {
		line := lines.Text()
		_, _ = fmt.Fprintln(to, line)
		if name, dies := strings.CutPrefix(line, chaos.Mark); dies {
			v.trap.Store(name)
		}
		if strings.Contains(line, `msg="the node is up"`) {
			close(v.up)
		}
		if _, after, found := strings.Cut(line, `msg="the Services changed" version=`); found {
			number, _, _ := strings.Cut(after, " ")
			if version, err := strconv.ParseUint(number, 10, 64); err == nil {
				v.table.Store(version)
			}
		}
	}
}

// start starts vxlet and waits until its node is up.
func (w *world) start(more ...string) *vxlet {
	w.Helper()
	one := w.begin("", more...)
	w.isUp(one)
	return one
}

func (w *world) isUp(one *vxlet) {
	w.Helper()
	select {
	case <-one.up:
	case <-one.ended:
		w.Fatalf("vxlet ended by itself: %v", one.cmd.ProcessState)
	case <-time.After(convergeTime):
		w.Fatal("the node does not come up")
	}
}

func (v *vxlet) kill() { proc.Kill(v.cmd, v.ended) }

func (v *vxlet) runs() bool {
	select {
	case <-v.ended:
		return false
	default:
		return true
	}
}

// killedAt waits until vxlet has killed itself, and says where.
func (w *world) killedAt(v *vxlet) string {
	w.Helper()
	select {
	case <-v.ended:
	case <-time.After(convergeTime):
		w.Fatal("vxlet did not get to its crash point")
	}
	name, _ := v.trap.Load().(string)
	if name == "" {
		w.Fatalf("vxlet ended by itself: %v", v.cmd.ProcessState)
	}
	return name
}

// tail is the end of the log without what only debugging needs.
func (v *vxlet) tail() string {
	text, err := os.ReadFile(v.file)
	if err != nil {
		return err.Error()
	}
	var kept []string
	for line := range strings.Lines(string(text)) {
		if !strings.Contains(line, "level=DEBUG") {
			kept = append(kept, line)
		}
	}
	return strings.Join(kept[max(0, len(kept)-80):], "")
}

// errors are the lines of the log that tell of one.
func (v *vxlet) errors() (lines []string) {
	log, err := os.ReadFile(v.file)
	if err != nil {
		return []string{err.Error()}
	}
	for line := range strings.Lines(string(log)) {
		if strings.Contains(line, "level=ERROR") {
			lines = append(lines, strings.TrimSpace(line))
		}
	}
	return lines
}

// has says whether the log has a line with a text.
func (v *vxlet) has(text string) bool {
	log, err := os.ReadFile(v.file)
	return err == nil && bytes.Contains(log, []byte(text))
}

// until waits for something that vxlet brings about.
func (w *world) until(what string, is func() bool) {
	w.Helper()
	for end := time.Now().Add(convergeTime); !is(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(end) {
			w.Fatalf("never: %s", what)
		}
		if w.vxlet != nil && !w.vxlet.runs() {
			w.Fatalf("vxlet ended (%v) before %s", w.vxlet.cmd.ProcessState, what)
		}
	}
}

// converges fails the test when the invariants do not come to hold.
func (w *world) converges() {
	w.Helper()
	if err := w.checker.Hold(w.Context(), convergeTime); err != nil {
		w.Fatal(err)
	}
	if !w.vxlet.runs() {
		w.Fatalf("vxlet ended by itself: %v", w.vxlet.cmd.ProcessState)
	}
	if w.vxlet.has("panic:") {
		w.Error("vxlet panicked")
	}
}

// pod makes a pod on the node, as the scheduler would place it.
func (w *world) pod(name string, change ...func(*corev1.Pod)) *corev1.Pod {
	w.Helper()
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       corev1.PodSpec{NodeName: nodeName, Containers: []corev1.Container{{Name: "main", Image: shared.image}}},
	}
	for _, one := range change {
		one(pod)
	}
	made, err := w.kube.CoreV1().Pods(w.namespace).Create(w.Context(), pod, metav1.CreateOptions{})
	if err != nil {
		w.Fatal(err)
	}
	return made
}

// get gives a pod, or nil when it is gone.
func (w *world) get(name string) *corev1.Pod {
	w.Helper()
	pod, err := w.kube.CoreV1().Pods(w.namespace).Get(w.Context(), name, metav1.GetOptions{})
	if err != nil {
		return nil
	}
	return pod
}

func (w *world) ready(name string) {
	w.Helper()
	w.until("the pod "+name+" is ready", func() bool { pod := w.get(name); return pod != nil && isReady(pod) })
}

func (w *world) remove(name string) {
	w.Helper()
	if err := w.kube.CoreV1().Pods(w.namespace).Delete(w.Context(), name, metav1.DeleteOptions{}); err != nil {
		w.Fatal(err)
	}
}

// machines are those of all pods.
func (w *world) machines() []*clusterpb.Placed {
	w.Helper()
	list, err := w.virtax.Machine.List(w.Context(), &machinepb.ListRequest{Matching: &modelpb.Matching{Labels: state.ForCluster(clusterName, state.RolePod)}})
	if err != nil {
		w.Fatal(err)
	}
	return list.GetMachines()
}

func (w *world) machineOf(pod string) *clusterpb.Placed {
	w.Helper()
	for _, one := range w.machines() {
		if one.GetLabels()[state.LabelPod] == pod {
			return one
		}
	}
	w.Fatalf("the pod %s has no machine", pod)
	return nil
}

// forks counts the machines that came out of the memory of another.
func (w *world) forks() (n int) {
	w.Helper()
	for _, one := range w.machines() {
		if one.GetLabels()[state.LabelForkedFrom] != "" {
			n++
		}
	}
	return n
}
