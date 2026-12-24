package idle

import (
	"context"
	"io"
	"net"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	corev1listers "k8s.io/client-go/listers/core/v1"
	discoveryv1listers "k8s.io/client-go/listers/discovery/v1"
	"k8s.io/client-go/tools/cache"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/internal/relay"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	networkpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/network"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

func TestSince(t *testing.T) {
	before := sample{at: time.Unix(100, 0), accepted: 50, probed: 20, used: 1e9}
	for name, c := range map[string]struct {
		accepted, probed, used uint64 // more than before
		open, wasOpen          uint32 // connections now, and at the look before
		again                  bool   // the counters begin anew
		inUse                  bool
	}{
		"nothing":                    {},
		"probes alone":               {accepted: 12, probed: 12},
		"probes and one visitor":     {accepted: 13, probed: 12, inUse: true},
		"fewer than there were made": {accepted: 11, probed: 12, inUse: true},
		"a little of the processor":  {used: 1.9e8},
		"2% of a core":               {used: 2e8, inUse: true},
		"a quiet connection":         {open: 1, wasOpen: 1, inUse: true},
		"one that has ended since":   {wasOpen: 1, inUse: true},
		"another boot":               {again: true, inUse: true},
	} {
		now := sample{at: before.at.Add(10 * time.Second), accepted: 50 + c.accepted, probed: 20 + c.probed, used: 1e9 + c.used, open: c.open}
		before.open = c.wasOpen
		if c.again {
			now.accepted, now.used = 1, 5
		}
		if got := now.since(before); (got != "") != c.inUse {
			t.Errorf("%s: %q", name, got)
		}
	}
}

func TestAfter(t *testing.T) {
	of := []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "web", UID: "rs", Controller: proto.Bool(true)}}
	pod := func(text string, owners []metav1.OwnerReference) *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{AnnotationAfter: text}, OwnerReferences: owners}}
	}
	for text, want := range map[string]time.Duration{"10m": 10 * time.Minute, "90s": 90 * time.Second, "": 0} {
		if got, err := After(pod(text, of)); got != want || err != nil {
			t.Errorf("%q gives %s, %v", text, got, err)
		}
	}
	for _, text := range []string{"10", "ten minutes", "-1m", "0s"} {
		if got, err := After(pod(text, of)); err == nil {
			t.Errorf("%q gives %s", text, got)
		}
	}
	if got, err := After(pod("10m", nil)); got != 0 || err != nil || Sleeps(pod("10m", nil)) {
		t.Errorf("a pod of nobody's sleeps after %s, %v", got, err)
	}
}

func index[T any](all ...T) cache.Indexer {
	made := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	for _, one := range all {
		_ = made.Add(one)
	}
	return made
}

func service(name string, age time.Duration, annotation string, ports ...int32) *corev1.Service {
	s := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: name, UID: types.UID(name), CreationTimestamp: metav1.NewTime(time.Now().Add(-age))}}
	if annotation != "" {
		s.Annotations = map[string]string{AnnotationPorts: annotation}
	}
	for _, port := range ports {
		s.Spec.Ports = append(s.Spec.Ports, corev1.ServicePort{Port: port, Protocol: corev1.ProtocolTCP})
	}
	return s
}

// Each port of each Service has a port of its own, which stays the same for as long as the Service is there.
func TestAssign(t *testing.T) {
	old, copied, plain := service("old", time.Hour, "80=20002", 80, 443), service("copied", time.Minute, "80=20002", 80), service("plain", 0, "", 80)
	kube := fake.NewClientset(old, copied, plain)
	m := New(Config{Kube: kube, Services: corev1listers.NewServiceLister(index(old, copied, plain)), Ports: relay.PortRange{First: 20000, Last: 20004}})
	for range 2 { // the second time the lister is still as it was
		for _, one := range []*corev1.Service{copied, old, plain} {
			if err := m.assign(t.Context(), one); err != nil {
				t.Fatal(err)
			}
		}
	}
	assigned, err := m.assigned()
	if err != nil || len(assigned) != 4 || assigned[20002].service.Name != "old" || assigned[20000].uid != "" {
		t.Errorf("assigned %v, %v", assigned, err)
	}
	if n := len(kube.Actions()); n != 3 {
		t.Errorf("%d writes", n)
	}
	for _, name := range []string{"old", "copied", "plain"} {
		now, err := kube.CoreV1().Services("default").Get(t.Context(), name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		ports := readPorts(now.Annotations[AnnotationPorts])
		if len(ports) != len(now.Spec.Ports) {
			t.Errorf("%s has %v", name, ports)
		}
		for own, wake := range ports {
			if of := assigned[wake]; of.uid != now.UID || of.port != own {
				t.Errorf("%d of %s is %v", wake, name, of)
			}
		}
	}
	if err := m.assign(t.Context(), service("more", 0, "", 80)); err != errNoPort {
		t.Errorf("one more than there are ports: %v", err)
	}
}

// A port leads to the relay only when it has no endpoint, and one of its pods sleeps or is just back.
func TestRewrite(t *testing.T) {
	const wake = 20001
	condition := func(kind corev1.PodConditionType) []corev1.PodCondition {
		return []corev1.PodCondition{{Type: kind, Status: corev1.ConditionTrue}}
	}
	for name, c := range map[string]struct {
		conditions []corev1.PodCondition
		change     func(*corev1.Pod, *discoveryv1.EndpointSlice, *agentv1.ServicePort)
		wakes      bool
	}{
		"asleep":                      {conditions: condition(Hibernated), wakes: true},
		"ready, and its slice lags":   {conditions: condition(corev1.PodReady), wakes: true},
		"not ready for other reasons": {},
		"asleep, and another is ready": {conditions: condition(Hibernated), change: func(_ *corev1.Pod, _ *discoveryv1.EndpointSlice, p *agentv1.ServicePort) {
			p.Endpoints = []*agentv1.Endpoint{{Address: "10.64.0.9", Port: 80}}
		}},
		"asleep, and on its way out": {conditions: condition(Hibernated), change: func(p *corev1.Pod, _ *discoveryv1.EndpointSlice, _ *agentv1.ServicePort) {
			p.DeletionTimestamp = new(metav1.Now())
		}},
		"another of its name": {conditions: condition(Hibernated), change: func(p *corev1.Pod, _ *discoveryv1.EndpointSlice, _ *agentv1.ServicePort) { p.UID = "other" }},
		"a port that is not the pod's": {conditions: condition(Hibernated), change: func(_ *corev1.Pod, s *discoveryv1.EndpointSlice, _ *agentv1.ServicePort) {
			s.Ports[0].Name = new("other")
		}},
		"ready, but not one that sleeps": {conditions: condition(corev1.PodReady), change: func(p *corev1.Pod, _ *discoveryv1.EndpointSlice, _ *agentv1.ServicePort) { p.Annotations = nil }},
	} {
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "web-0", UID: "pod", Annotations: map[string]string{AnnotationAfter: "10m"},
				OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "web", UID: "rs", Controller: proto.Bool(true)}}},
			Status: corev1.PodStatus{Phase: corev1.PodRunning, Conditions: c.conditions},
		}
		slice := &discoveryv1.EndpointSlice{
			ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "web-1", Labels: map[string]string{discoveryv1.LabelServiceName: "web"}},
			Ports:      []discoveryv1.EndpointPort{{Name: new(""), Port: proto.Int32(8080)}},
			Endpoints: []discoveryv1.Endpoint{{Addresses: []string{"10.64.0.7"}, Conditions: discoveryv1.EndpointConditions{Ready: new(false)},
				TargetRef: &corev1.ObjectReference{Kind: "Pod", Name: "web-0", UID: "pod"}}},
		}
		port := &agentv1.ServicePort{Port: 80, Protocol: agentv1.Protocol_PROTOCOL_TCP}
		if c.change != nil {
			c.change(pod, slice, port)
		}
		listener := newListener(t)
		m := New(Config{
			Services: corev1listers.NewServiceLister(index(service("web", 0, "80=20001", 80))), Slices: discoveryv1listers.NewEndpointSliceLister(index(slice)),
			PodLister: corev1listers.NewPodLister(index(pod)), Relay: netip.MustParseAddr("10.64.255.250"), Ports: relay.PortRange{First: 20000, Last: 20004}, Listener: listener,
		})
		table := &agentv1.ServiceTable{Services: []*agentv1.Service{{Namespace: "default", Name: "web", Ports: []*agentv1.ServicePort{port}}}}
		m.Rewrite(table)
		if to := port.GetEndpoints(); c.wakes != (len(to) == 1 && to[0].GetAddress() == "10.64.255.250" && to[0].GetPort() == wake) {
			t.Errorf("%s: it leads to %v", name, to)
		}
	}
}

// Only the machines of the pods' network may wake pods.
func TestOurs(t *testing.T) {
	control := fakecontrol.New(t)
	api := control.Dial()
	machine := func(network string) netip.Addr {
		t.Helper()
		made, err := api.Network.Create(t.Context(), &networkpb.CreateRequest{Described: &modelpb.Described{Name: &network}})
		if err != nil {
			t.Fatal(err)
		}
		disk, err := api.Disk.FromImage(t.Context(), &diskpb.FromImageRequest{Image: "nginx"})
		if err != nil {
			t.Fatal(err)
		}
		placed, err := api.Machine.Create(t.Context(), &machinepb.CreateRequest{
			Devices: []*modelpb.Device{{Kind: &modelpb.Device_Net{Net: &modelpb.NetDevice{Name: "eth0", Network: made.Id}}}},
			Start: &modelpb.Start{From: &modelpb.Start_Oci{Oci: &modelpb.FromOci{
				Disk: disk.Id, Size: &modelpb.Size{Cpus: 1, Memory: 1 << 30}, Inside: &modelpb.Inside{},
			}}},
		})
		if err != nil {
			t.Fatal(err)
		}
		for _, device := range placed.GetShape().GetDevices() {
			if card := device.GetNet(); card != nil {
				return netip.MustParseAddr(card.GetAddress())
			}
		}
		t.Fatal("the machine has no address")
		return netip.Addr{}
	}
	stranger := machine("strangers")
	pod := machine("pods")
	list, err := api.Network.List(t.Context(), &networkpb.ListRequest{Matching: &modelpb.Matching{Name: new("pods")}})
	if err != nil {
		t.Fatal(err)
	}
	m := New(Config{Virtax: api, Network: list.GetNetworks()[0].GetId()})
	for address, want := range map[netip.Addr]bool{pod: true, stranger: false, netip.MustParseAddr("127.0.0.1"): false} {
		if got, err := m.ours(t.Context(), address); got != want || err != nil {
			t.Errorf("%s: %v, %v", address, got, err)
		}
	}
}

func newListener(t *testing.T) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	return ln
}

// When vxlet stops, those that wait see that their connection broke, and not an empty answer.
func TestStopWhileTheyWait(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	const visitors = 100
	var waiting atomic.Int64
	m := New(Config{Virtax: fakecontrol.New(t).Dial(), Listener: ln, Ports: relay.PortRange{First: 20000, Last: 20010}, Allowed: func(ctx context.Context, _ netip.Addr) (bool, error) {
		waiting.Add(1)
		<-ctx.Done()
		return false, ctx.Err()
	}})
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	ended := make(chan error, 1)
	go func() { ended <- m.Serve(ctx) }()
	client, to := net.TCPAddrFromAddrPort(netip.MustParseAddrPort("10.0.0.2:4000")), net.TCPAddrFromAddrPort(netip.MustParseAddrPort("10.0.0.1:20001"))
	answers := make(chan error, visitors)
	for range visitors {
		conn, err := net.Dial("tcp", ln.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		if _, err := io.WriteString(conn, relay.Header(client, to)); err != nil {
			t.Fatal(err)
		}
		go func() { _, err := io.ReadAll(conn); answers <- err }()
	}
	for end := time.Now().Add(10 * time.Second); waiting.Load() < visitors; time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("%d of them wait", waiting.Load())
		}
	}
	stop()
	for range visitors {
		if err := <-answers; err == nil {
			t.Error("one took it for an empty answer")
		}
	}
	if err := <-ended; err != nil {
		t.Error(err)
	}
}
