package expose

import (
	"context"
	"fmt"
	"net/netip"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/Manuel-dev01/vxlet/internal/state"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	portpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/port"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

const (
	nodePort     = corev1.ServiceTypeNodePort
	loadBalancer = corev1.ServiceTypeLoadBalancer
	clusterIP    = corev1.ServiceTypeClusterIP
)

func TestNodePort(t *testing.T) {
	r := newRig(t)
	r.service("web", nodePort)
	r.look()
	r.holds("") // no pod: a port that leads nowhere would be of no use
	one := r.pod("web-1")
	r.look()
	r.holds("tcp 30080 -> web-1:62848")
	r.says("Normal PublicPortOpen TCP port 30080 of 203.0.113.10 leads to this Service's port 80")
	if got := r.address("web"); got != "" {
		t.Errorf("a NodePort has the address %q", got)
	}

	// More pods change nothing, as the entry spreads what comes in.
	r.pod("web-2")
	r.pod("web-3")
	before := r.changes()
	r.look()
	r.look()
	if n := r.changes() - before; n != 0 {
		t.Errorf("%d changes in virtax for more pods", n)
	}

	for name, change := range map[string]func(*corev1.Pod){"is not ready": unready, "is to be deleted": leaving, "sleeps": asleep} {
		r.start("vxlet", nil) // and also right after a start
		was := r.entry(30080)
		pod, err := r.Pods.Pods("default").Get(was)
		if err != nil {
			t.Fatal(err)
		}
		r.change(pod, change)
		r.look()
		if now := r.entry(30080); now == was || now == "" {
			t.Errorf("the entry %s: the port leads to %q", name, now)
		}
		r.change(pod)
	}
	r.gone(one)

	// None is ready. The last entry refuses the connections, which a client learns of at once.
	last := r.entry(30080)
	for _, pod := range []string{"web-2", "web-3"} {
		if pod, err := r.Pods.Pods("default").Get(pod); err == nil {
			r.change(pod, unready)
		}
	}
	r.look()
	if now := r.entry(30080); now != last {
		t.Errorf("with no pod ready the port leads to %q, and led to %q", now, last)
	}
}

func TestGoesWithTheService(t *testing.T) {
	r := newRig(t)
	r.pod("web-1")
	r.pod("db-1")
	r.service("web", nodePort)
	r.service("db", nodePort, ports(port("", 5432, 5432, 30432)))
	r.look()
	r.holds("tcp 30080 -> web-1:62848\ntcp 30432 -> db-1:63200")

	// Another node port.
	r.alter("web", func(s *corev1.Service) { s.Spec.Ports[0].NodePort = 30081 })
	r.look()
	r.holds("tcp 30081 -> web-1:62849\ntcp 30432 -> db-1:63200")

	// What happens while vxlet is down is made up for when it starts.
	r.alter("web", func(s *corev1.Service) { s.Spec.Type, s.Spec.Ports[0].NodePort = clusterIP, 0 })
	r.drop("db")
	r.start("vxlet", nil)
	r.look()
	r.holds("")

	// Another Service with the name of one that is gone does not get its port, but one of its own.
	r.service("db", nodePort, ports(port("", 5432, 5432, 30432)), func(s *corev1.Service) { s.UID = "svc-db-2" })
	r.look()
	r.holds("tcp 30432 -> db-1:63200")
}

func TestStaysAtAStart(t *testing.T) {
	r := newRig(t)
	for i := range 5 {
		r.pod(fmt.Sprint("web-", i))
	}
	r.service("web", loadBalancer)
	r.look()
	was, address := r.held(), r.address("web")
	before := r.changes()

	// The agents have not answered yet, and then have the table of before.
	r.start("vxlet", nil)
	r.lock.Lock()
	known := r.machines
	r.machines = map[types.UID]Machine{}
	r.lock.Unlock()
	if after := r.look(); after > time.Second {
		t.Errorf("it looks again in %s", after)
	}
	r.lock.Lock()
	r.machines = known
	r.lock.Unlock()
	r.look()
	if n := r.changes() - before; n != 0 || r.held() != was {
		t.Errorf("%d changes in virtax: %s, and it was %s", n, r.held(), was)
	}
	if got := r.address("web"); got != address {
		t.Errorf("the address is %q, and was %q", got, address)
	}
	r.says("PublicPortNotGiven") // of port 80, and nothing of pods
}

func TestWaitsForTheTable(t *testing.T) {
	r := newRig(t)
	r.pod("web-1")
	r.lagging = true
	r.service("web", nodePort)
	if after := r.look(); after > again {
		t.Errorf("it looks again in %s", after)
	}
	r.holds("") // its agent would refuse the connection
	r.lagging = false
	r.follow()
	r.look()
	r.holds("tcp 30080 -> web-1:62848")
}

func TestLoadBalancer(t *testing.T) {
	r := newRig(t, everyPort())
	r.service("web", loadBalancer, ports(port("http", 80, 8080, 30080), port("same", 30443, 8443, 30443)))
	r.look()
	if got := r.address("web"); got != "" {
		t.Errorf("without a pod it has the address %q", got)
	}
	pod := r.pod("web-1")
	r.look()
	r.holds("tcp 30080 -> web-1:62848\ntcp 30443 -> web-1:63211\ntcp 80 -> web-1:62848")
	const both = "203.0.113.10 80/TCP 30443/TCP"
	if got := r.address("web"); got != both {
		t.Errorf("the address is %q, want %q", got, both)
	}
	if mode := r.now("web").Status.LoadBalancer.Ingress[0].IPMode; mode == nil || *mode != corev1.LoadBalancerIPModeProxy {
		t.Errorf("the mode of the address is %v", mode)
	}
	patches := len(r.kube.Actions())
	r.look()
	for _, action := range r.kube.Actions()[patches:] {
		if action.GetVerb() == "patch" {
			t.Error("the status is written again without a change")
		}
	}

	// Nobody answers any more, so nothing says that somebody does.
	r.change(pod, unready)
	r.look()
	if got := r.address("web"); got != "" {
		t.Errorf("with no pod ready it has the address %q", got)
	}
	r.change(pod)
	r.look()
	if got := r.address("web"); got != both {
		t.Errorf("the address is %q, want %q", got, both)
	}

	// A type that has no address.
	r.alter("web", func(s *corev1.Service) { s.Spec.Type = clusterIP })
	r.look()
	r.holds("")
	if got := r.address("web"); got != "" {
		t.Errorf("a Service that is no load balancer any more has the address %q", got)
	}
}

func TestLoadBalancerWithoutItsPort(t *testing.T) {
	r := newRig(t) // gives out 30000 to 32767
	r.pod("web-1")
	r.service("web", loadBalancer)
	r.look()
	r.holds("tcp 30080 -> web-1:62848")
	if got := r.address("web"); got != "" {
		t.Errorf("it has the address %q, at which port 80 does not answer", got)
	}
	r.says("Warning PublicPortNotGiven no range of virtax's configuration gives out TCP port 80 of 203.0.113.10. The Service is reached at 203.0.113.10:30080")
	r.look()
	r.says()

	// One port of two is there.
	r.pod("two-1")
	r.service("two", loadBalancer, ports(port("a", 81, 8080, 30081), port("b", 30082, 8080, 30082)))
	r.look()
	if got, want := r.address("two"), "203.0.113.10 81/TCP!vxlet.dev/PublicPortNotGiven 30082/TCP"; got != want {
		t.Errorf("the address is %q, want %q", got, want)
	}
}

func TestPortsThatOthersHave(t *testing.T) {
	r := newRig(t)
	pod := r.pod("web-1")
	k3s := func() *clusterpb.PublicPort {
		p, err := r.Virtax.Port.Allocate(t.Context(), &portpb.AllocateRequest{Range: "ports", Port: exactly(30643),
			To: target(r.machines[pod.UID].ID, 6443), Described: &modelpb.Described{Name: proto.String("k3s-api")}})
		if err != nil {
			t.Fatal(err)
		}
		return p
	}()
	r.service("web", nodePort, ports(port("", 80, 8080, 30643)))
	if after := r.look(); after < firstWait/2 || after > firstWait {
		t.Errorf("it tries again in %s", after)
	}
	r.holds("tcp 30643 -> web-1:6443")
	r.says("Warning PublicPortTaken TCP port 30643 is taken by the public port k3s-api (" + k3s.GetId() + ")")

	// Nor does it let it go with the Service.
	r.drop("web")
	r.look()
	r.holds("tcp 30643 -> web-1:6443")

	// It gets the port once that is free.
	r.service("web", nodePort, ports(port("", 80, 8080, 30643)))
	r.look()
	if _, err := r.Virtax.Port.Release(t.Context(), &portpb.ReleaseRequest{Port: k3s.GetId()}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(firstWait + 10*time.Millisecond)
	r.look()
	r.holds("tcp 30643 -> web-1:63411")
}

func exactly(number uint32) *modelpb.PortOrRange {
	return &modelpb.PortOrRange{PortOrRange: &modelpb.PortOrRange_Port{Port: number}}
}

func TestTwoServicesWithOnePort(t *testing.T) {
	r := newRig(t, everyPort())
	r.pod("web-1")
	r.pod("api-1")
	r.service("web", loadBalancer)
	r.service("api", loadBalancer, ports(port("", 80, 8080, 30081)))
	r.look()
	r.holds("tcp 30080 -> web-1:62848\ntcp 30081 -> api-1:62849\ntcp 80 -> web-1:62848")
	r.says("Warning PublicPortTaken TCP port 80 of 203.0.113.10 is taken by the Service default/web. The Service is reached at 203.0.113.10:30081")
	if got := r.address("api"); got != "" {
		t.Errorf("the Service without the port has the address %q", got)
	}
	r.drop("web")
	time.Sleep(firstWait + 10*time.Millisecond)
	r.look()
	r.holds("tcp 30081 -> api-1:62849\ntcp 80 -> api-1:62849")
}

func TestProtocols(t *testing.T) {
	r := newRig(t)
	r.pod("dns-1")
	r.service("dns", nodePort, ports(
		corev1.ServicePort{Name: "udp", Protocol: corev1.ProtocolUDP, Port: 53, NodePort: 30053, TargetPort: port("", 0, 5353, 0).TargetPort},
		port("tcp", 53, 5353, 30053),
		corev1.ServicePort{Name: "sctp", Protocol: corev1.ProtocolSCTP, Port: 54, NodePort: 30054},
	))
	r.look()
	r.holds("tcp 30053 -> dns-1:62821\nudp 30053 -> dns-1:62821")
}

func TestLocal(t *testing.T) {
	r := newRig(t)
	one, two := r.pod("web-1"), r.pod("web-2")
	r.service("web", nodePort, local)
	r.look()
	first := r.entry(30080)
	r.holds("tcp 30080 -> " + first + ":8080") // its port itself, so that the address of the client is kept
	pods := map[string]*corev1.Pod{"web-1": one, "web-2": two}
	r.change(pods[first], unready)
	r.look()
	second := r.entry(30080)
	if second == first || second == "" {
		t.Fatalf("it leads to %q", second)
	}

	// A pod that is not the Service's any more gets nothing of it, even when there is no other.
	r.change(pods[second], func(pod *corev1.Pod) { pod.Labels = map[string]string{"app": "secret"} })
	r.look()
	r.holds("tcp 30080 -> nowhere")

	r.change(pods[first])
	r.look()
	r.holds("tcp 30080 -> " + first + ":8080")
	r.alter("web", func(s *corev1.Service) { s.Spec.ExternalTrafficPolicy = corev1.ServiceExternalTrafficPolicyCluster })
	r.look()
	r.holds("tcp 30080 -> " + first + ":62848")
	if got := r.said(); strings.Contains(got, "Warning") {
		t.Errorf("told %s", got)
	}
}

func TestSourceRanges(t *testing.T) {
	r := newRig(t)
	r.pod("web-1")
	r.service("web", loadBalancer, from("198.51.100.7/24", " 192.0.2.0/24", "192.0.2.0/24", "2001:db8::/32"))
	r.look()
	r.holds("tcp 30080 -> web-1:62848 from 192.0.2.0/24 198.51.100.0/24")
	before := r.changes()
	r.alter("web", from("192.0.2.9/24", "198.51.100.0/24")) // the same in other words
	r.look()
	if n := r.changes() - before; n != 0 {
		t.Errorf("%d changes in virtax for the same source ranges", n)
	}
	r.holds("tcp 30080 -> web-1:62848 from 192.0.2.0/24 198.51.100.0/24")

	r.alter("web", from("203.0.113.0/24"))
	r.look()
	r.holds("tcp 30080 -> web-1:62848 from 203.0.113.0/24")
	if got := r.entry(30080); got != "" {
		t.Errorf("who is not let in gets to %s", got)
	}

	// Some are named, and none that virtax can let in. To let everybody in would be the opposite.
	r.said()
	r.alter("web", from("2001:db8::/32"))
	r.look()
	r.holds("")
	r.says("Warning NoSourceRange")

	r.alter("web", from())
	r.look()
	r.holds("tcp 30080 -> web-1:62848")
	r.alter("web", func(s *corev1.Service) {
		s.Annotations = map[string]string{annotationSources: "192.0.2.0/24, 10.0.0.0/8"}
	})
	r.look()
	r.holds("tcp 30080 -> web-1:62848 from 10.0.0.0/8 192.0.2.0/24")
}

func TestPodsThatSleep(t *testing.T) {
	r := newRig(t)
	web := r.pod("web-1", maySleep)
	r.pod("kube-system/coredns-1")
	r.pod("other/app-1")
	r.service("web", nodePort)
	r.look()
	r.holds("tcp 30080 -> web-1:62848")

	// An awake pod takes the connection, and its table leads to what wakes the Service's.
	r.change(web, asleep)
	r.look()
	r.holds("tcp 30080 -> coredns-1:62848")

	// The connection that woke it goes through there, so the port stays.
	r.change(web, awake)
	r.look()
	r.holds("tcp 30080 -> coredns-1:62848")

	// One of its own namespace comes first, but no pod that may sleep itself.
	r.gone(must(t)(r.Pods.Pods("kube-system").Get("coredns-1")))
	r.look()
	r.holds("tcp 30080 -> web-1:62848")
	r.pod("sleepy-1", maySleep)
	r.pod("near-1")
	r.pod("kube-system/coredns-2")
	r.change(web, asleep)
	r.look()
	r.holds("tcp 30080 -> near-1:62848")

	// Pods of other namespaces could read what comes through them.
	r.gone(must(t)(r.Pods.Pods("default").Get("near-1")))
	r.gone(must(t)(r.Pods.Pods("kube-system").Get("coredns-2")))
	r.said()
	r.look()
	if got := r.entry(30080); got == "app-1" || got == "sleepy-1" {
		t.Errorf("the entry is %s", got)
	}
	r.says("Warning NoEntry TCP port 30080: no pod can take the connections")
}

func must(t *testing.T) func(*corev1.Pod, error) *corev1.Pod {
	return func(pod *corev1.Pod, err error) *corev1.Pod {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return pod
	}
}

// Pods whose agent is older than this package cannot spread connections. They are served all the same.
func TestOldAgents(t *testing.T) {
	r := newRig(t)
	r.pod("web-1")
	r.pod("web-2")
	for uid, machine := range r.machines {
		machine.Entries = false
		r.machines[uid] = machine
	}
	r.service("web", nodePort)
	r.look()
	first := r.entry(30080)
	r.holds("tcp 30080 -> " + first + ":8080")
	r.says("Warning OnePodServes TCP port 30080: one pod gets all connections from outside")
	r.pod("web-3")
	r.look()
	r.holds("tcp 30080 -> web-3:62848")
}

func TestTwoClusters(t *testing.T) {
	r := newRig(t)
	r.pod("web-1")
	r.service("web", nodePort)
	r.look()
	other := r.another("vxlet", func(c *Config) { c.Cluster = "other" })
	other.look() // it has the Service in its cache too, but no pod of its own
	r.holds("tcp 30080 -> web-1:62848")
	other.pod("web-9")
	other.look()
	r.holds("tcp 30080 -> web-1:62848")
	other.says("Warning PublicPortTaken")
	other.drop("web")
	other.look()
	r.holds("tcp 30080 -> web-1:62848")
}

func TestTwoNodesOfOneCluster(t *testing.T) {
	r := newRig(t)
	r.pod("web-1")
	r.service("web", nodePort)
	arm := r.another("vxlet-arm64", nil)
	arm.pod("web-2")
	r.look()
	arm.look()
	r.holds("tcp 30080 -> web-1:62848")
	arm.says()

	// Both began with a Service at one moment, and each has a port of it. The first by name keeps the Service.
	r.pod("two-1")
	arm.pod("two-2")
	r.service("two", nodePort, ports(port("a", 80, 8080, 30081), port("b", 81, 8080, 30082)))
	r.follow()
	name := "race"
	if _, err := r.Virtax.Port.Allocate(t.Context(), &portpb.AllocateRequest{Range: "ports", Port: exactly(30082), Described: &modelpb.Described{
		Name: &name, Labels: &modelpb.Labels{Labels: state.ForPublicPort("test", "vxlet-arm64", "default", "two", "svc-two")},
	}}); err != nil {
		t.Fatal(err)
	}
	r.look() // it has 30081, and hears that 30082 is taken
	time.Sleep(firstWait + 10*time.Millisecond)
	arm.start("vxlet-arm64", nil)
	arm.look() // it lets go of its own
	r.look()
	r.holds("tcp 30080 -> web-1:62848\ntcp 30081 -> two-1:62849\ntcp 30082 -> two-1:62850")
}

func TestNothingIsServed(t *testing.T) {
	r := newRig(t, everyPort())
	r.pod("web-1")
	r.service("web", loadBalancer)
	r.look()
	r.start("vxlet", func(c *Config) { c.Range = Nothing })
	r.look()
	r.holds("")
	if got := r.address("web"); got != "" {
		t.Errorf("it still has the address %q", got)
	}

	// The address that another load balancer gives is not vxlet's to take away.
	r.alter("web", func(s *corev1.Service) {
		s.Status.LoadBalancer.Ingress = []corev1.LoadBalancerIngress{{IP: "192.0.2.77"}}
	})
	r.look()
	if got := r.address("web"); got != "192.0.2.77" {
		t.Errorf("the address of another is now %q", got)
	}
}

func TestOneRangeAndAnotherAddress(t *testing.T) {
	block := []string{fakecontrol.PublicAddress + "/32"}
	r := newRig(t, fakecontrol.Ranges(
		&clusterpb.Range{Name: "all", Use: clusterpb.RangeUse_RANGE_USE_PORTS, Blocks: []string{"203.0.113.99/32"}},
		&clusterpb.Range{Name: "ports", Use: clusterpb.RangeUse_RANGE_USE_PORTS, Blocks: block},
	))
	r.start("vxlet", func(c *Config) { c.Range, c.Address = "ports", netip.MustParseAddr("192.0.2.1") })
	r.pod("web-1")
	r.service("web", loadBalancer)
	r.look()
	if got := r.address("web"); got != "192.0.2.1 80/TCP" {
		t.Errorf("the address is %q", got)
	}
	if r.entry(80) != "web-1" {
		t.Error("the port is not of the range that was named")
	}
	r.start("vxlet", nil)
	r.alter("web", func(s *corev1.Service) { s.Spec.LoadBalancerIP = "203.0.113.99" })
	r.look()
	if got := r.address("web"); got != "203.0.113.99 80/TCP" {
		t.Errorf("the address is %q", got)
	}
}

func TestOtherLoadBalancers(t *testing.T) {
	r := newRig(t, everyPort())
	r.pod("web-1")
	r.service("web", loadBalancer, func(s *corev1.Service) {
		s.Spec.LoadBalancerClass = new("example.com/lb")
		s.Status.LoadBalancer.Ingress = []corev1.LoadBalancerIngress{{IP: fakecontrol.PublicAddress}}
	})
	r.look()
	r.holds("tcp 30080 -> web-1:62848") // the node port is anybody's to use
	if got := r.address("web"); got != fakecontrol.PublicAddress {
		t.Errorf("the address of another is now %q", got)
	}
}

// An answer that is lost must not make a second port, nor have one stay.
func TestAnswersThatAreLost(t *testing.T) {
	for _, method := range []string{"Port.Allocate", "Port.Point", "Port.Allow", "Port.Release", "Port.List", "Range.List"} {
		for when, fail := range map[string]func(*fakecontrol.Control, string, error, int){
			"before": (*fakecontrol.Control).FailNext, "after": (*fakecontrol.Control).FailNextAfterChange,
		} {
			t.Run(method+" "+when, func(t *testing.T) {
				r := newRig(t)
				one := r.pod("web-1")
				r.service("web", loadBalancer)
				fail(r.control, method, fakecontrol.OutcomeUnknown("a test"), 1)
				settle := func(want string) {
					t.Helper()
					for range 200 {
						r.look()
						if r.held() == want {
							break
						}
						time.Sleep(10 * time.Millisecond)
					}
					r.holds(want)
				}
				settle("tcp 30080 -> web-1:62848")
				r.pod("web-2")
				r.change(one, unready)
				r.alter("web", from("192.0.2.0/24"))
				settle("tcp 30080 -> web-2:62848 from 192.0.2.0/24")
				r.drop("web")
				settle("")
			})
		}
	}
}

// Somebody has led a port elsewhere, or let it go. That is seen when the ports are listed anew.
func TestSetsRight(t *testing.T) {
	r := newRig(t)
	r.start("vxlet", func(c *Config) { c.Every = time.Millisecond })
	r.pod("web-1")
	r.service("web", nodePort)
	r.look()
	was := r.held()
	held, err := r.Virtax.Port.List(t.Context(), &portpb.ListRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Virtax.Port.Point(t.Context(), &portpb.PointRequest{Port: held.Ports[0].Id}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * time.Millisecond)
	r.look()
	r.holds(was)
	if _, err := r.Virtax.Port.Release(t.Context(), &portpb.ReleaseRequest{Port: held.Ports[0].Id}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * time.Millisecond)
	r.look()
	r.holds(was)
}

func TestOrphans(t *testing.T) {
	r := newRig(t)
	r.pod("web-1")
	r.pod("db-1")
	r.service("web", nodePort)
	r.service("db", nodePort, ports(port("", 5432, 5432, 30432)))
	r.look()
	r.drop("db")
	r.alter("web", func(s *corev1.Service) { s.Spec.Type = clusterIP })
	web := r.now("web")
	orphans, err := Orphans(t.Context(), r.Config, []*corev1.Service{web})
	if err != nil || len(orphans) != 2 {
		t.Fatalf("%v, %v", orphans, err)
	}
	why := orphans[0].Why + ", " + orphans[1].Why
	if !strings.Contains(why, "its Service is gone (default/db)") || !strings.Contains(why, "does not ask for it any more (default/web)") {
		t.Errorf("they are orphans as %s", why)
	}
	r.look()
	if orphans, err = Orphans(t.Context(), r.Config, []*corev1.Service{web}); err != nil || len(orphans) != 0 {
		t.Errorf("after they were released: %v, %v", orphans, err)
	}
}

// How long a client is sent to an entry that is gone, from the moment that Kubernetes tells of it, with 200 Services
// that all have it as theirs. The time that virtax takes for a change is not in it, which nobody has measured.
func TestHowFastItGoesOn(t *testing.T) {
	const services = 200
	r := newRig(t)
	one := r.pod("web-1", func(pod *corev1.Pod) { pod.Labels["app"] = "web" })
	for i := range services {
		r.service(fmt.Sprint("web", i), nodePort, ports(port("", 80, 8080, 30100+int32(i))), func(s *corev1.Service) { s.Spec.Selector = map[string]string{"app": "web"} })
	}
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan error)
	go func() { done <- r.Run(ctx) }()
	defer func() {
		stop()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	all := func(want string) {
		t.Helper()
		for end := time.Now().Add(20 * time.Second); ; {
			n := 0
			for i := range services {
				if r.entry(uint16(30100+i)) == want {
					n++
				}
			}
			if n == services {
				return
			}
			if time.Now().After(end) {
				t.Fatalf("%d of %d ports lead to %s", n, services, want)
			}
		}
	}
	r.Look()
	all("web-1")
	r.pod("web-2", func(pod *corev1.Pod) { pod.Labels["app"] = "web" })
	r.Look()
	r.change(one, unready)
	began := time.Now()
	r.Look()
	all("web-2")
	took := time.Since(began)
	t.Logf("%d ports led elsewhere in %s", services, took)
	if took > 5*time.Second {
		t.Errorf("it took %s", took)
	}
}
