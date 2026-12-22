// Package node is what Kubernetes sees of a virtax cluster: one virtual node for each processor
// architecture, how much it holds, whether it answers, and the certificate and the access rules of its
// kubelet API.
package node

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"net/netip"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/Manuel-dev01/vxlet/internal/state"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	clusterapi "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/cluster"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

const (
	// LabelNode marks the nodes that are vxlet's.
	LabelNode = "vxlet.dev/node"
	// DefaultPort is the port of the kubelet API.
	DefaultPort = 10250

	maxPods = 1000

	// defaultOvercommit is virtax's own, for a worker that has not said how many times its memory it gives.
	defaultOvercommit = 2.0
)

// The reasons of the node's Ready condition.
const (
	ReasonStarting    = "VirtaxNotAskedYet"
	ReasonReady       = "VirtaxReady"
	ReasonUnreachable = "VirtaxUnreachable"
)

// Defaults for the fields of Config that are left at zero.
const (
	DefaultRefresh = 15 * time.Second
	DefaultGiveUp  = time.Minute
)

// callTimeout ends a call that hangs, so that it counts as no answer.
const callTimeout = 10 * time.Second

// Config describes one virtual node.
type Config struct {
	Virtax       *client.Client
	Cluster      string // the vxlet cluster, as in state.LabelCluster
	Architecture modelpb.Architecture
	// Address is where the API server finds the kubelet API: the vxlet-kubelet relay's.
	Address netip.Addr
	// Port is the port of the kubelet API there. The nodes of two architectures share the relay's address,
	// so the second one needs another port.
	Port int32
	// Version is shown as the node's kubelet version.
	Version string

	Refresh time.Duration // between looks at the capacity
	GiveUp  time.Duration // how long virtax may be silent before the node is not ready
	Log     *slog.Logger
}

// Name is the name of an architecture's node.
func Name(architecture modelpb.Architecture) string { return "virtax-" + goarch(architecture) }

func goarch(architecture modelpb.Architecture) string {
	if architecture == modelpb.Architecture_ARCHITECTURE_ARM64 {
		return "arm64"
	}
	return "amd64"
}

// NodeSpec is the node as it is registered: not ready, and with room for nothing, until virtax was asked.
// It has no taint, as it is the cluster's only place for pods.
func NodeSpec(cfg Config) corev1.Node {
	name, arch := Name(cfg.Architecture), goarch(cfg.Architecture)
	port := cfg.Port
	if port == 0 {
		port = DefaultPort
	}
	node := corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{
			corev1.LabelArchStable: arch,
			corev1.LabelOSStable:   "linux",
			corev1.LabelHostname:   name,
			"type":                 "virtual-kubelet",
			LabelNode:              "true",
		}},
		Status: corev1.NodeStatus{
			// No Hostname address: nothing resolves the node's name.
			Addresses:       []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: cfg.Address.String()}},
			DaemonEndpoints: corev1.NodeDaemonEndpoints{KubeletEndpoint: corev1.DaemonEndpoint{Port: port}},
			NodeInfo: corev1.NodeSystemInfo{
				Architecture: arch, OperatingSystem: "linux", KubeletVersion: cfg.Version, ContainerRuntimeVersion: "virtax://",
			},
		},
	}
	node.Status.Capacity, node.Status.Allocatable = capacity(cfg, nil, nil)
	now := metav1.Now()
	for _, kind := range []corev1.NodeConditionType{
		corev1.NodeReady, corev1.NodeMemoryPressure, corev1.NodeDiskPressure, corev1.NodePIDPressure,
		corev1.NodeNetworkUnavailable,
	} {
		condition := corev1.NodeCondition{
			Type: kind, Status: corev1.ConditionFalse, LastTransitionTime: now, LastHeartbeatTime: now,
		}
		if kind == corev1.NodeReady {
			condition.Reason, condition.Message = ReasonStarting, "virtax was not asked yet"
		}
		node.Status.Conditions = append(node.Status.Conditions, condition)
	}
	return node
}

// capacity follows virtax's rule for the memory of a worker: what it has given to its machines, the new one
// included, stays within its memory times its overcommit. The scheduler then refuses what virtax would. The
// sum over the workers hides that a pod may fit on none of them; virtax answers NoRoom to that one.
//
// Without a ratio a worker adds nothing up, and only looks at whether the new machine fits beside the memory
// in use now. Kubernetes has no such rule. A ratio of 1 would refuse most of what virtax takes. So such a
// worker counts once for every pod the node may hold: no sum of pods that fit a worker reaches that, the
// scheduler never stops at memory, and virtax alone decides.
//
// Only workers that take machines count: not one that is dead, drained or excluded.
func capacity(cfg Config, members []*clusterpb.Member, machines []*clusterpb.Placed) (all, free corev1.ResourceList) {
	others := givenToOthers(cfg, machines)
	var cpus, pods int64
	var most, left float64
	for _, member := range members {
		worker := member.GetNode().GetWorker()
		if worker == nil || member.GetHealth() != clusterpb.Health_HEALTH_ALIVE ||
			member.GetMembership() != clusterpb.Membership_MEMBERSHIP_SERVING ||
			member.GetPlacement() != clusterpb.Placement_PLACEMENT_INCLUDED ||
			member.GetHas().GetArchitecture() != cfg.Architecture { // one that has not said is x86-64, the zero value
			continue
		}
		pods = maxPods // with no worker it stays 0, or a pod that asks for nothing would be sent here
		cpus += int64(member.GetCpus())
		memory := float64(member.GetMemoryTotal())
		if member.GetOvercommit().GetDisabled() {
			most += memory * maxPods
			left += memory * maxPods
			continue
		}
		times := defaultOvercommit
		if said, ok := member.GetOvercommit().GetMost().(*clusterpb.Overcommit_Times); ok {
			times = said.Times
		}
		most += memory * times
		left += memory*times - float64(others[worker.GetName()])
	}
	list := func(memory float64) corev1.ResourceList {
		return corev1.ResourceList{
			corev1.ResourceCPU:    *resource.NewQuantity(cpus, resource.DecimalSI),
			corev1.ResourceMemory: *resource.NewQuantity(int64(min(max(memory, 0), math.MaxInt64/2)), resource.BinarySI),
			corev1.ResourcePods:   *resource.NewQuantity(pods, resource.DecimalSI),
		}
	}
	return list(most), list(left)
}

// givenToOthers is the memory that each worker has given to machines the scheduler knows nothing of: the k3s
// server, and what is not vxlet's. A machine that is on no worker counts for nothing, and one that moves
// counts on both.
func givenToOthers(cfg Config, machines []*clusterpb.Placed) map[string]uint64 {
	given := map[string]uint64{}
	ours := state.ForCluster(cfg.Cluster, state.RolePod)
	for _, m := range machines {
		pod := true
		for key, value := range ours {
			pod = pod && m.GetLabels()[key] == value
		}
		if pod {
			continue
		}
		for _, worker := range []*string{m.On, m.Moving} {
			if worker != nil {
				given[*worker] += m.GetShape().GetMemory()
			}
		}
	}
	return given
}

// Provider keeps a node's status true. It is virtual-kubelet's node.NodeProvider.
type Provider struct {
	cfg Config
	log *slog.Logger
}

// New makes the Provider of a node.
func New(cfg Config) (*Provider, error) {
	if !cfg.Address.IsValid() {
		return nil, fmt.Errorf("the node %s has no address", Name(cfg.Architecture))
	}
	if cfg.Refresh == 0 {
		cfg.Refresh = DefaultRefresh
	}
	if cfg.GiveUp == 0 {
		cfg.GiveUp = DefaultGiveUp
	}
	log := cfg.Log
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &Provider{cfg: cfg, log: log.With("node", Name(cfg.Architecture))}, nil
}

// Ping says that this process lives. It does not speak for virtax: after a failed ping virtual-kubelet
// updates neither the node's lease nor its status, so the reason for the trouble would never be seen.
func (p *Provider) Ping(ctx context.Context) error { return ctx.Err() }

// NotifyNodeStatus asks virtax at once and then on a timer, and calls notify with each change, until ctx ends.
//
// A node that is not ready is no small thing: by default Kubernetes evicts its pods after five minutes.
func (p *Provider) NotifyNodeStatus(ctx context.Context, notify func(*corev1.Node)) {
	go func() {
		node := NodeSpec(p.cfg)
		answered := time.Now()
		for {
			before := node.DeepCopy()
			members, machines, err := p.ask(ctx)
			switch {
			case ctx.Err() != nil:
				return
			case err == nil:
				answered = time.Now()
				node.Status.Capacity, node.Status.Allocatable = capacity(p.cfg, members, machines)
				ready(&node, corev1.ConditionTrue, ReasonReady, "virtax answers")
			default:
				p.log.Warn("virtax does not answer", "since", answered, "error", err)
				if time.Since(answered) >= p.cfg.GiveUp {
					// The capacity stays as last known: the pods are still there. The message has no error
					// in it, as one that changed each time would be an update each time.
					ready(&node, corev1.ConditionFalse, ReasonUnreachable,
						"the virtax API has not answered since "+answered.UTC().Format(time.RFC3339))
				}
			}
			if !equality.Semantic.DeepEqual(before, &node) {
				notify(node.DeepCopy()) // virtual-kubelet writes to what it gets
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(p.cfg.Refresh):
			}
		}
	}()
}

func (p *Provider) ask(ctx context.Context) ([]*clusterpb.Member, []*clusterpb.Placed, error) {
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	nodes, err := p.cfg.Virtax.Cluster.Nodes(ctx, &clusterapi.NodesRequest{})
	if err != nil {
		return nil, nil, err
	}
	machines, err := p.cfg.Virtax.Machine.List(ctx, &machinepb.ListRequest{})
	return nodes.GetMembers(), machines.GetMachines(), err
}

func ready(node *corev1.Node, status corev1.ConditionStatus, reason, message string) {
	for i := range node.Status.Conditions {
		c := &node.Status.Conditions[i]
		if c.Type != corev1.NodeReady {
			continue
		}
		if c.Status != status {
			c.LastTransitionTime = metav1.Now()
		}
		c.Status, c.Reason, c.Message = status, reason, message
	}
}
