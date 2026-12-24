package provider

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/virtual-kubelet/virtual-kubelet/node/api"
	"google.golang.org/protobuf/proto"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/intstr"
	appsv1listers "k8s.io/client-go/listers/apps/v1"
	corev1listers "k8s.io/client-go/listers/core/v1"
	discoveryv1listers "k8s.io/client-go/listers/discovery/v1"
	"k8s.io/client-go/tools/cache"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	sleeping "github.com/Manuel-dev01/vxlet/internal/idle"
	"github.com/Manuel-dev01/vxlet/internal/netsvc"
	"github.com/Manuel-dev01/vxlet/internal/relay"
	insidepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/inside"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

// window is how long the pods of these tests have to be unused.
const window = 500 * time.Millisecond

// nap is all of scale-to-zero around a rig: the relay, the manager, the Service web, its EndpointSlice and the
// table. A machine's port 8080 is a server of the test's, which counts its connections as the kernel would.
type nap struct {
	*rig
	services, slices cache.Indexer
	ports            relay.PortRange
	wake             net.Listener // where the relay forwards to
	stopRelay        func()
	stopManager      func()
	hold             time.Duration

	mu       sync.Mutex
	accepted map[string]*atomic.Uint64 // by machine
	servers  map[string]string
	rewrite  func(*agentv1.ServiceTable)
	used     atomic.Uint64 // of the processor, by every machine
	visitors atomic.Bool   // a client from outside has a connection open
}

func (n *nap) count(machine string) *atomic.Uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.accepted[machine] == nil {
		n.accepted[machine] = &atomic.Uint64{}
	}
	return n.accepted[machine]
}

// serverOf is the app in a machine: it answers each line with the machine's id and the line.
func (n *nap) serverOf(machine string) string {
	count := n.count(machine)
	n.mu.Lock()
	defer n.mu.Unlock()
	if at := n.servers[machine]; at != "" {
		return at
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		n.t.Error(err)
		return ""
	}
	n.t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			count.Add(1)
			go func() {
				defer conn.Close()
				for lines := bufio.NewScanner(conn); lines.Scan(); {
					fmt.Fprintln(conn, machine, lines.Text())
				}
			}()
		}
	}()
	n.servers[machine] = ln.Addr().String()
	return n.servers[machine]
}

func (g inGuest) machine() (id string) {
	g.r.agents.Range(func(machine, in any) bool {
		if in.(inGuest).Machine == g.Machine {
			id = machine.(string)
		}
		return id == ""
	})
	return id
}

// probesNap answers a probe as the agent would whose app is a server of a nap's. The check of the relay really connects.
func (g inGuest) probesNap(ctx context.Context, r *agentv1.ProbeRequest) *agentv1.ProbeResult {
	n := g.r.nap.Load()
	if n == nil {
		return nil
	}
	if to := r.GetTcp(); to.GetHost() != "" {
		conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", net.JoinHostPort(to.GetHost(), strconv.Itoa(int(to.GetPort()))))
		if err != nil {
			return &agentv1.ProbeResult{Message: err.Error()}
		}
		_ = conn.Close()
		return &agentv1.ProbeResult{Success: true}
	}
	n.count(g.machine()).Add(1)
	time.Sleep(time.Millisecond)
	return &agentv1.ProbeResult{Success: true}
}

func (g inGuest) Stats(ctx context.Context, r *agentv1.StatsRequest) (*agentv1.PodStats, error) {
	n := g.r.nap.Load()
	if n == nil {
		return g.sized(ctx, r) // resize_test.go
	}
	open := uint32(0)
	if n.visitors.Load() {
		open = 1
	}
	return &agentv1.PodStats{TimeUnixNano: time.Now().UnixNano(), ConnectionsAccepted: n.count(g.machine()).Load(), ConnectionsOpen: &open,
		CpuUsageCoreNanoseconds: 1000 + n.used.Load()}, nil
}

func newNap(t *testing.T, options ...fakecontrol.Option) *nap {
	index := func() cache.Indexer {
		return cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	}
	n := &nap{rig: newRig(t, options...), services: index(), slices: index(), accepted: map[string]*atomic.Uint64{}, servers: map[string]string{}, hold: 10 * time.Second}
	n.rig.nap.Store(n)
	n.cluster.OnTunnel(func(machine, address string, port uint32) string {
		if port != 8080 || address == "" {
			return ""
		}
		return n.serverOf(machine)
	})
	service := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "web", UID: "service"},
		Spec: corev1.ServiceSpec{ClusterIP: "10.43.0.80", Selector: map[string]string{"app": "web"},
			Ports: []corev1.ServicePort{{Name: "http", Port: 80, TargetPort: intstr.FromInt32(8080)}}},
	}
	if _, err := n.kube.CoreV1().Services("default").Create(t.Context(), service, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	wake, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	n.wake = wake
	n.startRelay(wake.Addr().String(), true)
	n.manage()
	go n.follow(t.Context())
	return n
}

// startRelay runs the relay on the ports of the range, which it finds first.
func (n *nap) startRelay(target string, announce bool) {
	n.t.Helper()
	var all []net.Listener
	for range 50 {
		first, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			n.t.Fatal(err)
		}
		port := first.Addr().(*net.TCPAddr).Port
		all = []net.Listener{first}
		for i := 1; i < 4; i++ {
			if ln, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port+i))); err == nil {
				all = append(all, ln)
			}
		}
		if len(all) == 4 {
			n.ports = relay.PortRange{First: uint16(port), Last: uint16(port + 3)}
			break
		}
		for _, ln := range all {
			_ = ln.Close()
		}
	}
	if n.ports.Empty() {
		n.t.Fatal("no four ports in a row are free")
	}
	ctx, stop := context.WithCancel(context.Background())
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		r := &relay.Relay{Target: target, Announce: announce, DrainTimeout: time.Millisecond}
		if err := r.Serve(ctx, relay.Join(all...)); err != nil {
			n.t.Error(err)
		}
	}()
	n.stopRelay = func() { stop(); <-ended }
	n.t.Cleanup(n.stopRelay)
}

// manage starts a manager, in the place of the one before.
func (n *nap) manage() {
	if n.stopManager != nil {
		n.stopManager()
	}
	ctx, stop := context.WithCancel(context.Background())
	listener := n.wake
	manager := sleeping.New(sleeping.Config{
		Virtax: n.api, Kube: n.kube, Pods: n.Provider, PodLister: corev1listers.NewPodLister(n.pods), Services: corev1listers.NewServiceLister(n.services),
		Slices: discoveryv1listers.NewEndpointSliceLister(n.slices), ReplicaSets: appsv1listers.NewReplicaSetLister(n.sets), Table: n.table.Load, Captured: n.Forks.Busy,
		Relay: netip.MustParseAddr("127.0.0.1"), Ports: n.ports, Listener: listener, Events: n.events, Log: slog.New(slog.NewTextHandler(n.t.Output(), nil)),
		Allowed: func(context.Context, netip.Addr) (bool, error) { return true, nil },
		Times:   sleeping.Times{Least: time.Millisecond, Tick: 5 * time.Millisecond, Settle: 50 * time.Millisecond, Hold: n.hold},
	})
	n.mu.Lock()
	n.rewrite = manager.Rewrite
	n.mu.Unlock()
	var parts sync.WaitGroup
	parts.Go(func() { _ = manager.Run(ctx) })
	parts.Go(func() { _ = manager.Serve(ctx) })
	n.stopManager = func() { stop(); parts.Wait() }
	n.t.Cleanup(n.stopManager)
}

// again is a controller that ends, and another that starts.
func (n *nap) again() {
	n.t.Helper()
	at := n.wake.Addr().String()
	n.stopManager()
	n.stopManager = nil
	n.restart()
	for _, pod := range n.pods.List() { // as virtual-kubelet does
		_ = n.CreatePod(n.t.Context(), pod.(*corev1.Pod))
	}
	wake, err := net.Listen("tcp", at)
	if err != nil {
		n.t.Fatal(err)
	}
	n.wake = wake
	n.manage()
}

// follow does what Kubernetes and the watcher of the Services do: the pods' endpoints, and the table made of them.
func (n *nap) follow(ctx context.Context) {
	for version := uint64(10); ctx.Err() == nil; time.Sleep(2 * time.Millisecond) {
		services, err := n.kube.CoreV1().Services("default").List(ctx, metav1.ListOptions{})
		if err != nil {
			continue
		}
		var all []*corev1.Service
		var slices []*discoveryv1.EndpointSlice
		for i := range services.Items {
			service := &services.Items[i]
			_ = n.services.Update(service)
			slice := &discoveryv1.EndpointSlice{
				ObjectMeta:  metav1.ObjectMeta{Namespace: "default", Name: service.Name + "-1", Labels: map[string]string{discoveryv1.LabelServiceName: service.Name}},
				AddressType: discoveryv1.AddressTypeIPv4,
				Ports:       []discoveryv1.EndpointPort{{Name: &service.Spec.Ports[0].Name, Port: proto.Int32(8080), Protocol: new(corev1.ProtocolTCP)}},
			}
			for _, one := range n.pods.List() {
				pod := one.(*corev1.Pod)
				if pod.Status.PodIP != "" && labels.SelectorFromSet(service.Spec.Selector).Matches(labels.Set(pod.Labels)) {
					slice.Endpoints = append(slice.Endpoints, discoveryv1.Endpoint{
						Addresses: []string{pod.Status.PodIP}, Conditions: discoveryv1.EndpointConditions{Ready: new(is(pod.Status, corev1.PodReady))},
						TargetRef: &corev1.ObjectReference{Kind: "Pod", Namespace: "default", Name: pod.Name, UID: pod.UID},
					})
				}
			}
			_ = n.slices.Update(slice)
			all, slices = append(all, service), append(slices, slice)
		}
		table, _ := netsvc.BuildTable(version, all, slices)
		n.mu.Lock()
		rewrite := n.rewrite
		n.mu.Unlock()
		rewrite(table)
		if !netsvc.Equal(n.table.Load(), table) {
			version++
			n.table.Store(table)
			n.ServicesChanged()
		}
	}
}

// sleepy is a replica of a Deployment that is to sleep.
func sleepy(name string, change ...func(*corev1.Pod)) *corev1.Pod {
	return podOf(name, append([]func(*corev1.Pod){func(pod *corev1.Pod) {
		pod.Labels = map[string]string{"app": "web"}
		pod.Annotations = map[string]string{sleeping.AnnotationAfter: window.String()}
		pod.OwnerReferences = []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "web-1", UID: "rs", Controller: proto.Bool(true)}}
		pod.Spec.Containers[0].ReadinessProbe = &corev1.Probe{PeriodSeconds: 1, ProbeHandler: corev1.ProbeHandler{TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromInt32(8080)}}}
		pod.Spec.Containers[0].LivenessProbe = pod.Spec.Containers[0].ReadinessProbe.DeepCopy()
	}}, change...)...)
}

// deploy runs pods as the replicas of one ReplicaSet.
func (n *nap) deploy(pods ...*corev1.Pod) {
	n.t.Helper()
	_ = n.sets.Add(&appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "web-1", UID: "rs"}, Spec: appsv1.ReplicaSetSpec{Replicas: proto.Int32(int32(len(pods)))}})
	for _, pod := range pods {
		n.create(pod)
	}
	for _, pod := range pods {
		n.ready(pod)
	}
}

func (n *nap) phases() []modelpb.Phase {
	var all []modelpb.Phase
	for _, machine := range n.machines() {
		all = append(all, machine.GetPhase())
	}
	return all
}

func (n *nap) sleeps(pods ...*corev1.Pod) {
	n.t.Helper()
	n.until("all sleep", func() bool {
		return len(n.phases()) == len(pods) && !slices.ContainsFunc(n.phases(), func(p modelpb.Phase) bool { return p != modelpb.Phase_PHASE_HIBERNATED })
	})
	for _, pod := range pods {
		n.until("it says so", func() bool {
			status := n.status(pod)
			return is(status, sleeping.Hibernated) && !is(status, corev1.PodReady)
		})
		if status := n.status(pod); status.Phase != corev1.PodRunning || status.ContainerStatuses[0].RestartCount != 0 || status.ContainerStatuses[0].State.Running == nil {
			n.t.Errorf("a pod that sleeps is %+v", status)
		}
	}
}

// endpoint is where the table leads the clients of the Service.
func (n *nap) endpoint() string {
	for _, service := range n.table.Load().GetServices() {
		if to := service.GetPorts()[0].GetEndpoints(); service.GetName() == "web" && len(to) > 0 {
			return net.JoinHostPort(to[0].GetAddress(), strconv.Itoa(int(to[0].GetPort())))
		}
	}
	return ""
}

func (n *nap) leadsToRelay() bool { return strings.HasPrefix(n.endpoint(), "127.0.0.1:") }

// visit is a client of the Service whose table leads to the relay. It gives the answer of a pod.
func visit(at, text string) (string, error) {
	conn, err := net.Dial("tcp", at)
	if err != nil {
		return "", err
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(20 * time.Second))
	if _, err := fmt.Fprintln(conn, text); err != nil {
		return "", err
	}
	if err := conn.(*net.TCPConn).CloseWrite(); err != nil {
		return "", err
	}
	answer, err := io.ReadAll(conn)
	return strings.TrimSpace(string(answer)), err
}

// said is the events so far. It takes them.
func (n *nap) said() string {
	var all []string
	for {
		select {
		case one := <-n.events.Events:
			all = append(all, one)
		default:
			return strings.Join(all, "\n")
		}
	}
}

func TestSleepsAndWakes(t *testing.T) {
	n := newNap(t)
	pod := sleepy("web")
	n.deploy(pod)
	began := time.Now()
	n.sleeps(pod)
	if after := time.Since(began); after < window {
		t.Errorf("it slept after %s", after)
	}
	n.until("the table leads to the relay", n.leadsToRelay)
	id := n.machines()[0].GetId()
	service, _ := n.kube.CoreV1().Services("default").Get(t.Context(), "web", metav1.GetOptions{})
	if ports := service.Annotations[sleeping.AnnotationPorts]; !strings.HasPrefix(ports, "80=") {
		t.Errorf("the Service has the ports %q", ports)
	}

	// Its probes stand still, and nothing else touches it.
	probes := n.count(id).Load()
	time.Sleep(1500 * time.Millisecond)
	if now := n.count(id).Load(); now != probes {
		t.Errorf("%d probes while it slept", now-probes)
	}

	for range 2 {
		answer, err := visit(n.endpoint(), "hello")
		if err != nil || answer != id+" hello" {
			t.Fatalf("the first visitor got %q, %v", answer, err)
		}
		end := n.Use(pod.UID) // or a slow machine would miss it
		n.ready(pod)
		n.until("the table leads to the pod", func() bool { return n.endpoint() == n.status(pod).PodIP+":8080" })
		status := n.status(pod)
		if is(status, sleeping.Hibernated) || status.ContainerStatuses[0].RestartCount != 0 {
			t.Errorf("awake it is %+v", status)
		}
		end()
		n.sleeps(pod)
		n.until("the table leads to the relay again", n.leadsToRelay)
	}
	if said := n.said(); strings.Contains(said, "Killing") || strings.Contains(said, "Unhealthy") || !strings.Contains(said, "FellAsleep") {
		t.Errorf("the events are\n%s", said)
	}
	if n := len(n.cluster.Calls("Machine.Create")); n != 1 {
		t.Errorf("%d machines were made", n)
	}
}

func TestManyVisitorsWakeOnce(t *testing.T) {
	n := newNap(t)
	pods := []*corev1.Pod{sleepy("web"), sleepy("web-b"), sleepy("web-cc")}
	n.deploy(pods...)
	n.sleeps(pods...)
	n.until("the table leads to the relay", n.leadsToRelay)
	n.cluster.Latency("Machine.Wake", 50*time.Millisecond)
	at := n.endpoint()
	var all sync.WaitGroup
	var mu sync.Mutex
	by := map[string]int{}
	for i := range 60 {
		all.Go(func() {
			answer, err := visit(at, fmt.Sprint(i))
			machine, text, _ := strings.Cut(answer, " ")
			if err != nil || text != fmt.Sprint(i) {
				t.Errorf("visitor %d got %q, %v", i, answer, err)
			}
			mu.Lock()
			by[machine]++
			mu.Unlock()
		})
	}
	all.Wait()
	for _, pod := range pods {
		n.ready(pod)
	}
	woken := map[string]int{}
	for _, call := range n.cluster.Calls("Machine.Wake") {
		woken[call.Request.(*machinepb.WakeRequest).GetMachine()]++
	}
	if len(woken) != 3 || woken[n.machines()[0].GetId()] != 1 || woken[n.machines()[1].GetId()] != 1 || woken[n.machines()[2].GetId()] != 1 {
		t.Errorf("woken %v", woken)
	}
	t.Logf("served by %v", by)
}

// What keeps a pod awake, each by itself.
func TestStaysAwake(t *testing.T) {
	awake := func(t *testing.T, n *nap, pod *corev1.Pod, use func()) {
		t.Helper()
		for end := time.Now().Add(4 * window); time.Now().Before(end); time.Sleep(window / 10) {
			use()
			if n.phases()[0] != modelpb.Phase_PHASE_RUNNING {
				t.Fatal("it slept")
			}
		}
	}
	for name, use := range map[string]func(t *testing.T, n *nap, id string) func(){
		"connections": func(_ *testing.T, n *nap, id string) func() { return func() { n.count(id).Add(1) } },
		"the processor": func(_ *testing.T, n *nap, _ string) func() {
			return func() { n.used.Add(uint64(window / 10 / 20)) } // 5% of a core
		},
		"an open connection": func(_ *testing.T, n *nap, _ string) func() { n.visitors.Store(true); return func() {} },
		"an exec": func(t *testing.T, n *nap, _ string) func() {
			n.cluster.OnExec(func(ctx context.Context, _ fakecontrol.Command) (fakecontrol.Ran, error) {
				<-ctx.Done()
				return fakecontrol.Ran{}, ctx.Err()
			})
			go func() { _ = n.RunInContainer(t.Context(), "default", "web", "main", []string{"sleep"}, quiet{}) }()
			n.until("it runs", func() bool { return len(n.cluster.Calls("Inside.Exec")) > 0 })
			return func() {}
		},
		"a log follow": func(t *testing.T, n *nap, _ string) func() {
			log, err := n.GetContainerLogs(t.Context(), "default", "web", "main", api.ContainerLogOpts{Follow: true})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = log.Close() })
			return func() {}
		},
		"a replica that is missing": func(_ *testing.T, n *nap, _ string) func() {
			_ = n.sets.Update(&appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "web-1", UID: "rs"}, Spec: appsv1.ReplicaSetSpec{Replicas: proto.Int32(2)}})
			return func() {}
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			n := newNap(t)
			pod := sleepy("web")
			n.deploy(pod)
			awake(t, n, pod, use(t, n, n.machines()[0].GetId()))
		})
	}
}

// The time that a pod has to be unused for begins when a connection ends, and not when it began.
func TestSleepsAWindowAfterTheLastConnection(t *testing.T) {
	t.Parallel()
	n := newNap(t)
	n.visitors.Store(true)
	pod := sleepy("web")
	n.deploy(pod)
	for tenths := range time.Duration(10) { // it ends at another moment between two tries to sleep each time
		time.Sleep(window * (12 + tenths) / 10)
		ended := time.Now()
		n.visitors.Store(false)
		n.until("it sleeps", func() bool { return n.phases()[0] == modelpb.Phase_PHASE_HIBERNATED })
		if after := time.Since(ended); after < window {
			t.Fatalf("it slept %s after its last connection, which is less than %s", after, window)
		}
		n.visitors.Store(true)
		n.Waken(pod.UID)
		n.until("it is awake", func() bool { return n.phases()[0] == modelpb.Phase_PHASE_RUNNING })
	}
}

// quiet is a kubectl exec that wants nothing.
type quiet struct{}

func (quiet) Stdin() io.Reader            { return nil }
func (quiet) Stdout() io.WriteCloser      { return nil }
func (quiet) Stderr() io.WriteCloser      { return nil }
func (quiet) TTY() bool                   { return false }
func (quiet) Resize() <-chan api.TermSize { return nil }

// kubectl reaches a pod that sleeps, which wakes for it.
func TestKubectlWakes(t *testing.T) {
	for name, use := range map[string]func(*testing.T, *nap) error{
		"exec": func(t *testing.T, n *nap) error {
			return n.RunInContainer(t.Context(), "default", "web", "main", []string{"true"}, quiet{})
		},
		"logs": func(t *testing.T, n *nap) error {
			log, err := n.GetContainerLogs(t.Context(), "default", "web", "main", api.ContainerLogOpts{})
			if err != nil {
				return err
			}
			defer log.Close()
			if text, err := io.ReadAll(log); err != nil || string(text) != "hello\n" {
				return fmt.Errorf("the log is %q, %w", text, err)
			}
			return nil
		},
		"port-forward": func(t *testing.T, n *nap) error {
			here, there := net.Pipe()
			ended := make(chan error, 1)
			go func() {
				ended <- n.PortForward(t.Context(), "default", "web", 80, there) // where nothing listens
			}()
			defer here.Close()
			if err := <-ended; err == nil || !strings.Contains(err.Error(), "listens") {
				return fmt.Errorf("the forward gives %w", err)
			}
			return nil
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			n := newNap(t)
			pod := sleepy("web")
			n.deploy(pod)
			n.cluster.Log(n.machines()[0].GetId(), insidepb.Line_STREAM_OUTPUT, "hello")
			n.sleeps(pod)
			if err := use(t, n); err != nil {
				t.Fatal(err)
			}
			n.ready(pod)
			n.sleeps(pod)
		})
	}
}

// A machine that has no room is tried again while the connection waits, which is closed when that takes too long.
func TestNoRoomToWake(t *testing.T) {
	n := newNap(t)
	n.hold = 2 * time.Second
	n.wake = relisten(t, n)
	n.manage()
	pod := sleepy("web")
	n.deploy(pod)
	n.sleeps(pod)
	n.until("the table leads to the relay", n.leadsToRelay)
	id, at := n.machines()[0].GetId(), n.endpoint()
	n.said()
	n.cluster.FailNext("Machine.Wake", fakecontrol.NoRoom("the workers are full"), 3)
	if answer, err := visit(at, "hello"); err != nil || answer != id+" hello" {
		t.Errorf("with room after a while: %q, %v", answer, err)
	}
	if said := n.said(); strings.Count(said, "FailedWake") != 1 || !strings.Contains(said, "no worker has room") {
		t.Errorf("the events are\n%s", said)
	}

	n.sleeps(pod)
	n.until("the table leads to the relay", n.leadsToRelay)
	n.cluster.FailNext("Machine.Wake", fakecontrol.NoRoom("the workers are full"), 1000)
	began := time.Now()
	if answer, err := visit(at, "hello"); err == nil {
		t.Errorf("with no room at all: %q", answer)
	}
	if after := time.Since(began); after < n.hold || after > 3*n.hold {
		t.Errorf("the connection was closed after %s", after)
	}
	if status := n.status(pod); status.Phase != corev1.PodRunning || !is(status, sleeping.Hibernated) {
		t.Errorf("the pod is %+v", status)
	}
}

// relisten is the listener of the manager that ran, for the next one.
func relisten(t *testing.T, n *nap) net.Listener {
	t.Helper()
	at := n.wake.Addr().String()
	n.stopManager()
	n.stopManager = nil
	wake, err := net.Listen("tcp", at)
	if err != nil {
		t.Fatal(err)
	}
	return wake
}

// A controller that starts anew leaves a pod asleep, and serves the next visitor. One that ended while it woke a
// pod, or put it to sleep, leaves nothing half done.
func TestRestartsAndSleep(t *testing.T) {
	t.Run("asleep", func(t *testing.T) {
		t.Parallel()
		n := newNap(t)
		pod := sleepy("web")
		n.deploy(pod)
		n.sleeps(pod)
		n.again()
		time.Sleep(2 * window)
		n.sleeps(pod)
		n.until("the table leads to the relay", n.leadsToRelay)
		if answer, err := visit(n.endpoint(), "hello"); err != nil || !strings.HasSuffix(answer, " hello") {
			t.Fatalf("got %q, %v", answer, err)
		}
		n.ready(pod)
		if status := n.status(pod); status.ContainerStatuses[0].RestartCount != 0 {
			t.Errorf("it is %+v", status)
		}
		n.sleeps(pod)
	})
	t.Run("waking", func(t *testing.T) {
		t.Parallel()
		n := newNap(t)
		pod := sleepy("web")
		n.deploy(pod)
		n.sleeps(pod)
		n.until("the table leads to the relay", n.leadsToRelay)
		n.probeHangs.Store(true) // so that it runs and is not ready yet
		lost := make(chan error, 1)
		at := n.endpoint()
		go func() { _, err := visit(at, "hello"); lost <- err }()
		n.until("it runs", func() bool { return n.phases()[0] == modelpb.Phase_PHASE_RUNNING })
		n.again()
		if err := <-lost; err == nil {
			t.Error("the connection outlived its controller")
		}
		n.probeHangs.Store(false)
		n.ready(pod)
		if status := n.status(pod); is(status, sleeping.Hibernated) || status.ContainerStatuses[0].RestartCount != 0 {
			t.Errorf("it is %+v", status)
		}
		n.sleeps(pod)
	})
	t.Run("falling asleep", func(t *testing.T) {
		t.Parallel()
		n := newNap(t)
		pod := sleepy("web")
		n.cluster.FailNext("Machine.Hibernate", errors.New("not now"), 1000)
		n.deploy(pod)
		n.until("it is told to be asleep", func() bool { return is(n.status(pod), sleeping.Hibernated) })
		n.again()
		n.ready(pod)
		if status := n.status(pod); is(status, sleeping.Hibernated) {
			t.Errorf("it is %+v", status)
		}
	})
}

// The containers besides the main one sleep with it: nobody probes them, or kills them for a probe that fails, and
// what they did at their start is not done again.
func TestSeveralContainersSleep(t *testing.T) {
	n := newNap(t)
	s := n.plays("migrate", "proxy", "log")
	pod := sleepy("web", withOthers, func(pod *corev1.Pod) {
		probe := pod.Spec.Containers[0].LivenessProbe.DeepCopy()
		probe.FailureThreshold = 1
		pod.Spec.InitContainers[1].LivenessProbe, pod.Spec.Containers[1].LivenessProbe = probe, probe
	})
	go func() {
		n.until("the machine runs", func() bool { return slices.Contains(n.phases(), modelpb.Phase_PHASE_RUNNING) })
		s.begin("migrate")
		s.end("migrate", 0, true)
		s.begin("proxy")
		s.begin("", "log")
	}()
	n.deploy(pod)
	n.sleeps(pod)
	id := n.machines()[0].GetId()
	n.until("the table leads to the relay", n.leadsToRelay)
	probed := n.count(id).Load()
	time.Sleep(1500 * time.Millisecond) // more than the period of the probes
	if now := n.count(id).Load(); now != probed {
		t.Errorf("%d probes came while it slept", now-probed)
	}
	// The pod is not ready, by its main container. Of the others the last that is known is told.
	n.shows(pod, "Running: migrate ended 0 ready, proxy runs ready, main runs, log runs ready")

	if answer, err := visit(n.endpoint(), "hello"); err != nil || answer != id+" hello" {
		t.Errorf("got %q, %v", answer, err)
	}
	n.sleeps(pod)
	if s.called("kill proxy")+s.called("kill log") != 0 || s.called("started proxy") != 1 {
		t.Errorf("the agent was called for %q", s.calls)
	}
}

// A pod is ready with all of its containers, and only then is it one that may sleep.
func TestAllReady(t *testing.T) {
	ready := besideSight{ready: true}
	for name, c := range map[string]struct {
		main   bool
		beside map[string]besideSight
		want   bool
	}{
		"all":              {true, map[string]besideSight{"proxy": ready, "log": ready}, true},
		"not the main one": {false, map[string]besideSight{"proxy": ready, "log": ready}, false},
		"not the sidecar":  {true, map[string]besideSight{"log": ready}, false},
		"not the second":   {true, map[string]besideSight{"proxy": ready}, false},
		"nobody knows":     {true, nil, false},
	} {
		if got := allReady(podOf("web", withOthers), &sight{ready: c.main, beside: c.beside}); got != c.want {
			t.Errorf("%s: %v", name, got)
		}
	}
	if !allReady(podOf("web"), &sight{ready: true}) {
		t.Error("a pod with one container")
	}
}

func TestDeleteWhileAsleep(t *testing.T) {
	n := newNap(t)
	pod := sleepy("web")
	n.deploy(pod)
	n.sleeps(pod)
	if err := n.DeletePod(t.Context(), pod); err != nil {
		t.Fatal(err)
	}
	n.gone(pod)
	n.nothingLeft()
	if n := len(n.cluster.Calls("Machine.Wake")); n != 0 {
		t.Errorf("it was woken %d times", n)
	}
}

// Without the annotation a pod that sleeps wakes.
func TestAnnotationTakenAway(t *testing.T) {
	n := newNap(t)
	pod := sleepy("web")
	n.deploy(pod)
	n.sleeps(pod)
	now, err := n.kube.CoreV1().Pods("default").Get(t.Context(), "web", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	delete(now.Annotations, sleeping.AnnotationAfter)
	if now, err = n.kube.CoreV1().Pods("default").Update(t.Context(), now, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	_ = n.pods.Update(now)
	_ = n.UpdatePod(t.Context(), now)
	n.ready(pod)
	time.Sleep(2 * window)
	if n.phases()[0] != modelpb.Phase_PHASE_RUNNING {
		t.Error("it sleeps again")
	}
}

// A ReplicaSet lets go of a pod whose labels are changed, as somebody does who wants to look into it, and of all when it
// is deleted without them. Such a pod is not to sleep for ever: nothing would wake it any more.
func TestPodThatItsReplicaSetLetsGoWhileAsleep(t *testing.T) {
	n := newNap(t)
	pod := sleepy("web")
	n.deploy(pod)
	n.sleeps(pod)
	now, err := n.kube.CoreV1().Pods("default").Get(t.Context(), "web", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	now.OwnerReferences = nil
	if now, err = n.kube.CoreV1().Pods("default").Update(t.Context(), now, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	_ = n.pods.Update(now)
	_ = n.UpdatePod(t.Context(), now)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := n.RunInContainer(ctx, "default", "web", "main", []string{"true"}, quiet{}); err != nil {
		t.Errorf("kubectl exec: %v", err)
	}
	n.ready(pod)
}

// With a relay of before, or one that forwards to somewhere else, pods stay awake and say why.
func TestOldRelay(t *testing.T) {
	for name, c := range map[string]struct {
		change func(*testing.T, *nap)
		says   string
	}{
		"it does not listen": {func(_ *testing.T, n *nap) { n.stopRelay() }, "does not listen"},
		"it forwards to somewhere else": {func(t *testing.T, n *nap) {
			n.stopRelay()
			elsewhere, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = elsewhere.Close() })
			n.wake = relisten(t, n)
			n.startRelay(elsewhere.Addr().String(), true)
			n.manage()
		}, "does not come to vxlet"},
		"a Service with a UDP port": {func(t *testing.T, n *nap) {
			service, _ := n.kube.CoreV1().Services("default").Get(t.Context(), "web", metav1.GetOptions{})
			service.Spec.Ports = append(service.Spec.Ports, corev1.ServicePort{Name: "dns", Port: 53, Protocol: corev1.ProtocolUDP})
			_, _ = n.kube.CoreV1().Services("default").Update(t.Context(), service, metav1.UpdateOptions{})
		}, "only a TCP connection wakes a pod"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			n := newNap(t)
			c.change(t, n)
			pod := sleepy("web")
			n.deploy(pod)
			var said string
			n.until("it says why", func() bool { said += n.said(); return strings.Contains(said, c.says) })
			if len(n.cluster.Calls("Machine.Hibernate")) != 0 || !is(n.status(pod), corev1.PodReady) || !strings.Contains(said, "CannotSleep") {
				t.Errorf("it slept, or said %s", said)
			}
		})
	}
}

// A machine that is being captured stays awake until the point is ready.
func TestSourceStaysAwake(t *testing.T) {
	n := newNap(t)
	pod := sleepy("web")
	n.deploy(pod)
	id := n.machines()[0].GetId()
	point, err := n.api.Machine.Capture(t.Context(), &machinepb.CaptureRequest{Machine: id, Described: &modelpb.Described{
		Labels: &modelpb.Labels{Labels: map[string]string{"vxlet.dev/cluster": "test", "vxlet.dev/role": "ready-point"}}}})
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(4 * window)
	if n := len(n.cluster.Calls("Machine.Hibernate")); n != 0 {
		t.Fatalf("it was hibernated %d times", n)
	}
	if status := n.status(pod); !is(status, corev1.PodReady) || is(status, sleeping.Hibernated) {
		t.Errorf("it is %+v", status)
	}
	n.cluster.AdvancePoint(point.GetId())
	n.Forks.Captured()
	n.sleeps(pod)
}
