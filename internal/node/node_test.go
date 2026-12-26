package node

import (
	"context"
	"net/netip"
	"reflect"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	vknode "github.com/virtual-kubelet/virtual-kubelet/node"
	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/Manuel-dev01/vxlet/internal/state"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	clusterapi "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/cluster"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

const (
	amd64 = modelpb.Architecture_ARCHITECTURE_X86_64
	arm64 = modelpb.Architecture_ARCHITECTURE_ARM64
	gib   = 1 << 30
)

var relay = netip.MustParseAddr("10.64.255.250")

var _ vknode.NodeProvider = (*Provider)(nil)

func TestNodeSpec(t *testing.T) {
	node := NodeSpec(Config{Architecture: arm64, Address: relay, Version: "v1.37.1-vxlet"})
	want := map[string]string{
		"kubernetes.io/arch": "arm64", "kubernetes.io/os": "linux", "kubernetes.io/hostname": "virtax-arm64",
		"type": "virtual-kubelet", "vxlet.dev/node": "true",
	}
	if node.Name != "virtax-arm64" || !reflect.DeepEqual(node.Labels, want) {
		t.Errorf("the node is %s with the labels %v", node.Name, node.Labels)
	}
	if len(node.Spec.Taints) != 0 {
		t.Errorf("taints: %v", node.Spec.Taints)
	}
	if a := node.Status.Addresses; len(a) != 1 || a[0] != (corev1.NodeAddress{Type: corev1.NodeInternalIP, Address: "10.64.255.250"}) {
		t.Errorf("addresses: %v", a)
	}
	if port := node.Status.DaemonEndpoints.KubeletEndpoint.Port; port != 10250 {
		t.Errorf("kubelet port %d", port)
	}
	if status, reason := readiness(&node); status != corev1.ConditionFalse || reason != ReasonStarting {
		t.Errorf("Ready is %s, %s", status, reason)
	}
	if !node.Status.Allocatable.Pods().IsZero() {
		t.Error("pods are taken before virtax was asked")
	}
}

func readiness(node *corev1.Node) (corev1.ConditionStatus, string) {
	for _, c := range node.Status.Conditions {
		if c.Type == corev1.NodeReady {
			return c.Status, c.Reason
		}
	}
	return "", ""
}

func TestCapacity(t *testing.T) {
	member := func(name string, cpus uint32, memory uint64, most *clusterpb.Overcommit, change func(*clusterpb.Member)) *clusterpb.Member {
		m := &clusterpb.Member{
			Node: &clusterpb.Learner{Kind: &clusterpb.Learner_Worker{Worker: &clusterpb.Worker{Name: name}}},
			Cpus: &cpus, MemoryTotal: &memory, Overcommit: most,
		}
		if change != nil {
			change(m)
		}
		return m
	}
	times := func(n float64) *clusterpb.Overcommit {
		return &clusterpb.Overcommit{Most: &clusterpb.Overcommit_Times{Times: n}}
	}
	disabled := &clusterpb.Overcommit{Most: &clusterpb.Overcommit_Disabled{Disabled: true}}
	isArm := func(m *clusterpb.Member) { m.Has = &modelpb.Has{Architecture: arm64} }
	// both has the two amd64 workers and the arm64 one that the machines below are on.
	both := func(most *clusterpb.Overcommit) []*clusterpb.Member {
		return []*clusterpb.Member{
			member("worker-1", 32, 64*gib, most, nil), member("worker-2", 32, 64*gib, most, nil), member("arm-1", 32, 64*gib, most, isArm),
			{Node: &clusterpb.Learner{Kind: &clusterpb.Learner_Ingress{Ingress: &clusterpb.Ingress{Name: "ingress-0"}}}},
		}
	}
	// without has a second worker that takes no machines.
	without := func(change func(*clusterpb.Member)) []*clusterpb.Member {
		return []*clusterpb.Member{member("worker-1", 32, 64*gib, times(2), nil), member("worker-2", 32, 64*gib, times(2), change)}
	}
	machine := func(memory uint64, labels state.Labels, change func(*clusterpb.Placed)) *clusterpb.Placed {
		m := &clusterpb.Placed{Shape: &modelpb.Shape{Memory: memory}, Labels: labels, On: proto.String("worker-1")}
		if change != nil {
			change(m)
		}
		return m
	}
	machines := []*clusterpb.Placed{
		machine(32*gib, state.ForPod("test", state.RolePod, state.Pod{UID: "1"}), nil),         // the scheduler counts it
		machine(4*gib, state.ForCluster("test", state.RoleK3s), nil),                           // 4
		machine(3*gib, state.ForCluster("other", state.RolePod), nil),                          // 3
		machine(2*gib, nil, func(m *clusterpb.Placed) { m.Moving = proto.String("worker-2") }), // 2 on each side
		machine(64*gib, nil, func(m *clusterpb.Placed) { m.On = nil }),                         // stopped
		machine(1*gib, nil, func(m *clusterpb.Placed) { m.On = proto.String("arm-1") }),        // of the other node
	}
	for _, test := range []struct {
		name               string
		architecture       modelpb.Architecture
		members            []*clusterpb.Member
		cpus, pods         int64
		capacity, allocate int64 // GiB
	}{
		{"amd64", amd64, both(times(2)), 64, 1000, 256, 256 - 4 - 3 - 4},
		{"arm64", arm64, both(times(2)), 32, 1000, 128, 127},
		{"a broken ratio", amd64, both(times(1.5)), 64, 1000, 192, 181},
		{"as in deploy/cluster.toml.example", amd64, both(times(8)), 64, 1000, 1024, 1013},
		{"more given than there is", amd64, both(times(0.0625)), 64, 1000, 8, 0},
		{"a worker that has not said", amd64, both(nil), 64, 1000, 256, 245},
		// A pod is at most as large as a worker, so 1000 of them never reach this.
		{"disabled", amd64, both(disabled), 64, 1000, 128_000, 128_000},
		{"a dead worker", amd64, without(func(m *clusterpb.Member) { m.Health = clusterpb.Health_HEALTH_DEAD }), 32, 1000, 128, 119},
		{"a drained worker", amd64, without(func(m *clusterpb.Member) { m.Membership = clusterpb.Membership_MEMBERSHIP_DRAINED }), 32, 1000, 128, 119},
		{"an excluded worker", amd64, without(func(m *clusterpb.Member) { m.Placement = clusterpb.Placement_PLACEMENT_EXCLUDED.Enum() }), 32, 1000, 128, 119},
		{"no worker of the architecture", arm64, without(nil), 0, 0, 0, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			all, free := capacity(Config{Cluster: "test", Architecture: test.architecture}, test.members, machines, nil)
			if got := all.Memory().Value(); got != test.capacity*gib {
				t.Errorf("capacity %v GiB, want %d", float64(got)/gib, test.capacity)
			}
			if got := free.Memory().Value(); got != test.allocate*gib {
				t.Errorf("allocatable %v GiB, want %d", float64(got)/gib, test.allocate)
			}
			for _, list := range []corev1.ResourceList{all, free} {
				if list.Cpu().Value() != test.cpus || list.Pods().Value() != test.pods {
					t.Errorf("%v processors and %v pods, want %d and %d", list.Cpu(), list.Pods(), test.cpus, test.pods)
				}
			}
		})
	}
}

// The pods of a worker that is lost are still taken off the node's room by the scheduler. What they have counts on, so
// that the room on the other worker can be used.
func TestCapacityWithPodsOnADeadWorker(t *testing.T) {
	worker := func(name string, health clusterpb.Health) *clusterpb.Member {
		return &clusterpb.Member{
			Node: &clusterpb.Learner{Kind: &clusterpb.Learner_Worker{Worker: &clusterpb.Worker{Name: name}}},
			Cpus: proto.Uint32(8), MemoryTotal: proto.Uint64(8 * gib), Health: health,
		}
	}
	machine := func(on string, labels state.Labels) *clusterpb.Placed {
		return &clusterpb.Placed{Shape: &modelpb.Shape{Cpus: 2, Memory: 3 * gib}, Labels: labels, On: &on}
	}
	pod := state.ForPod("test", state.RolePod, state.Pod{UID: "1"})
	all, free := capacity(Config{Cluster: "test"}, []*clusterpb.Member{
		worker("worker-1", clusterpb.Health_HEALTH_ALIVE), worker("worker-2", clusterpb.Health_HEALTH_DEAD),
	}, []*clusterpb.Placed{machine("worker-1", pod), machine("worker-2", pod), machine("worker-2", pod), machine("worker-2", nil)}, nil)
	for _, list := range []corev1.ResourceList{all, free} {
		if got := list.Memory().Value(); got != (2*8+2*3)*gib {
			t.Errorf("%v GiB, want 16 of the one that lives and 6 of the pods on the other", float64(got)/gib)
		}
		if got := list.Cpu().Value(); got != 8+2*2 {
			t.Errorf("%d processors, want 12", got)
		}
	}
}

func TestStorage(t *testing.T) {
	pool := func(reserve uint64, volumes ...*clusterapi.PoolVolumeSeen) *clusterapi.PoolAnswer {
		return &clusterapi.PoolAnswer{Reserve: reserve * gib, Volumes: volumes}
	}
	volume := func(size, used uint64) *clusterapi.PoolVolumeSeen {
		return &clusterapi.PoolVolumeSeen{Size: size * gib, Used: used * gib}
	}
	const no, yes = corev1.ConditionFalse, corev1.ConditionTrue
	for _, test := range []struct {
		name               string
		pool               *clusterapi.PoolAnswer
		before, pressure   corev1.ConditionStatus
		capacity, allocate int64 // GiB; nothing is said when there is no capacity
	}{
		{"nobody has said", nil, no, no, 0, 0},
		{"a pool with no volumes yet", pool(0), no, no, 0, 0},
		{"an empty pool", pool(64, volume(1024, 0)), no, no, 1024, 960},
		{"what is in use is not taken off", pool(64, volume(1024, 500)), no, no, 1024, 960},
		{"two volumes", pool(100, volume(1024, 1024), volume(1024, 100)), no, no, 2048, 1948},
		{"down to the reserve", pool(64, volume(1024, 960)), no, yes, 1024, 960},
		{"a little above it", pool(64, volume(1024, 959)), no, no, 1024, 960},
		{"a little above it, and it was full", pool(64, volume(1024, 959)), yes, yes, 1024, 960},
		{"there is room again", pool(64, volume(1024, 900)), yes, no, 1024, 960},
	} {
		t.Run(test.name, func(t *testing.T) {
			node := NodeSpec(Config{Address: relay})
			set(&node, corev1.NodeDiskPressure, test.before, "", "")
			all, free := capacity(Config{}, nil, nil, test.pool)
			pressure(&node, test.pool)
			if got := all.StorageEphemeral().Value(); got != test.capacity*gib {
				t.Errorf("capacity %d GiB, want %d", got/gib, test.capacity)
			}
			if got := free.StorageEphemeral().Value(); got != test.allocate*gib {
				t.Errorf("allocatable %d GiB, want %d", got/gib, test.allocate)
			}
			if _, said := all[corev1.ResourceEphemeralStorage]; said != (test.capacity > 0) {
				t.Errorf("the storage is in the capacity: %v", said)
			}
			for _, c := range node.Status.Conditions {
				if c.Type == corev1.NodeDiskPressure && c.Status != test.pressure {
					t.Errorf("DiskPressure is %s, want %s", c.Status, test.pressure)
				}
			}
		})
	}
}

func TestNewRefuses(t *testing.T) {
	if _, err := New(Config{}); err == nil {
		t.Error("a node without an address is taken")
	}
}

// The whole way: virtax, the Provider, virtual-kubelet's own controller, and the API server's copy of the
// node.
func TestNodeFollowsVirtax(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		control := fakecontrol.New(t)
		control.CapacityMemory(64*gib, 2)
		kube := fake.NewClientset()
		cfg := Config{Virtax: control.Dial(), Cluster: "test", Address: relay}
		provider, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		spec := NodeSpec(cfg)
		controller, err := vknode.NewNodeController(provider, &spec, kube.CoreV1().Nodes())
		if err != nil {
			t.Fatal(err)
		}
		ctx, stop := context.WithCancel(t.Context())
		go controller.Run(ctx) //nolint:errcheck
		defer func() {
			stop()
			<-controller.Done()
		}()

		look := func(status corev1.ConditionStatus, reason string, memory int64) *corev1.Node {
			t.Helper()
			synctest.Wait()
			node, err := kube.CoreV1().Nodes().Get(ctx, "virtax-amd64", metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if s, r := readiness(node); s != status || r != reason {
				t.Errorf("Ready is %s, %s, want %s, %s", s, r, status, reason)
			}
			if got := node.Status.Allocatable.Memory().Value(); got != memory*gib {
				t.Errorf("allocatable %d GiB, want %d", got/gib, memory)
			}
			return node
		}
		time.Sleep(time.Second)
		if got := look(corev1.ConditionTrue, ReasonReady, 128).Status.Allocatable.StorageEphemeral().Value(); got != (1024-64)*gib {
			t.Errorf("%d GiB of storage are allocatable, want those of the pool without its reserve", got/gib)
		}
		// A cluster that does not say how large its pool is makes no worse node.
		control.Override("Cluster.Pool", func(context.Context, proto.Message) (proto.Message, error) { return nil, fakecontrol.NoLeader() })

		control.CapacityMemory(32*gib, 8)
		time.Sleep(DefaultRefresh)
		look(corev1.ConditionTrue, ReasonReady, 256)

		control.CapacityMemory(32*gib, 2)
		time.Sleep(DefaultRefresh)
		look(corev1.ConditionTrue, ReasonReady, 64)

		control.Override("Cluster.Nodes", func(context.Context, proto.Message) (proto.Message, error) {
			return nil, fakecontrol.NoLeader()
		})
		time.Sleep(DefaultGiveUp - 2*DefaultRefresh)
		look(corev1.ConditionTrue, ReasonReady, 64) // an election passes
		time.Sleep(3 * DefaultRefresh)
		node := look(corev1.ConditionFalse, ReasonUnreachable, 64)
		for _, c := range node.Status.Conditions {
			if c.Type == corev1.NodeReady && !strings.Contains(c.Message, "has not answered since 20") {
				t.Errorf("the message is %q", c.Message)
			}
		}

		control.Override("Cluster.Nodes", nil)
		time.Sleep(DefaultRefresh)
		look(corev1.ConditionTrue, ReasonReady, 64)
	})
}

// A call that hangs is no answer either, and a status that did not change is not sent again.
func TestNotifyNodeStatus(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		control := fakecontrol.New(t)
		provider, err := New(Config{Virtax: control.Dial(), Address: relay})
		if err != nil {
			t.Fatal(err)
		}
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		var told []corev1.ConditionStatus
		provider.NotifyNodeStatus(ctx, func(node *corev1.Node) {
			status, _ := readiness(node)
			told = append(told, status)
		})
		time.Sleep(time.Hour)
		control.Latency("Machine.List", time.Hour)
		time.Sleep(10 * time.Minute)
		control.Latency("Machine.List", 0)
		time.Sleep(time.Hour)
		stop()
		synctest.Wait()
		if want := []corev1.ConditionStatus{"True", "False", "True"}; !reflect.DeepEqual(told, want) {
			t.Errorf("told %v, want %v", told, want)
		}
	})
}
