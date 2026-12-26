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

// The reasons of its DiskPressure condition.
const (
	ReasonPoolFull    = "PoolFull"
	ReasonPoolHasRoom = "PoolHasRoom"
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
	node.Status.Capacity, node.Status.Allocatable = capacity(cfg, nil, nil, nil)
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
// Only workers that take machines count: not one that is dead, drained or excluded. What such a worker has given to
// pods counts still, and no more than that. The scheduler goes on taking those pods off the node's room, also while
// they are on their way out, and without this a pod that is made in their place would find no room on the workers
// that are left.
//
// The pool is one for all workers, whatever their architecture, so the nodes of two architectures both have all of it.
func capacity(cfg Config, members []*clusterpb.Member, machines []*clusterpb.Placed, pool *clusterapi.PoolAnswer) (all, free corev1.ResourceList) {
	others := givenToOthers(cfg, machines)
	ours := state.ForCluster(cfg.Cluster, state.RolePod)
	var cpus, pods int64
	var most, left float64
	for _, member := range members {
		worker := member.GetNode().GetWorker()
		if worker == nil || member.GetHas().GetArchitecture() != cfg.Architecture {
			continue
		}
		if !Takes(member, Name(cfg.Architecture)) {
			for _, machine := range machines {
				if machine.GetOn() == worker.GetName() && has(machine, ours) {
					cpus += int64(machine.GetShape().GetCpus())
					most += float64(machine.GetShape().GetMemory())
					left += float64(machine.GetShape().GetMemory())
				}
			}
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
	size, _ := room(pool)
	list := func(memory float64, storage uint64) corev1.ResourceList {
		of := corev1.ResourceList{
			corev1.ResourceCPU:    *resource.NewQuantity(cpus, resource.DecimalSI),
			corev1.ResourceMemory: *resource.NewQuantity(int64(min(max(memory, 0), math.MaxInt64/2)), resource.BinarySI),
			corev1.ResourcePods:   *resource.NewQuantity(pods, resource.DecimalSI),
		}
		if size > 0 { // or else nobody has said, and nothing is claimed
			of[corev1.ResourceEphemeralStorage] = *resource.NewQuantity(int64(min(storage, math.MaxInt64/2)), resource.BinarySI)
		}
		return of
	}
	// As with a kubelet's own disk, what is in use is not taken off: the scheduler takes off what the pods ask for, and
	// what they wrote would count twice. That the pool fills up is for the node's DiskPressure to say.
	return list(most, size), list(left, size-min(size, pool.GetReserve()))
}

// room is the size of the storage pool and how much of it holds nothing.
func room(pool *clusterapi.PoolAnswer) (size, free uint64) {
	for _, volume := range pool.GetVolumes() {
		size += volume.GetSize()
		free += volume.GetSize() - min(volume.GetSize(), volume.GetUsed())
	}
	return size, free
}

// Takes says whether virtax puts new machines on a member of the cluster, and whether these can be pods of the node:
// it is a worker of the node's architecture, and is not dead, drained or excluded.
func Takes(member *clusterpb.Member, node string) bool {
	return member.GetNode().GetWorker() != nil && member.GetHealth() == clusterpb.Health_HEALTH_ALIVE &&
		member.GetMembership() == clusterpb.Membership_MEMBERSHIP_SERVING &&
		member.GetPlacement() == clusterpb.Placement_PLACEMENT_INCLUDED &&
		Name(member.GetHas().GetArchitecture()) == node // one that has not said is x86-64, the zero value
}

func has(machine *clusterpb.Placed, labels state.Labels) bool {
	for key, value := range labels {
		if machine.GetLabels()[key] != value {
			return false
		}
	}
	return true
}

// givenToOthers is the memory that each worker has given to machines the scheduler knows nothing of: the k3s
// server, and what is not vxlet's. A machine that is on no worker counts for nothing, and one that moves
// counts on both.
func givenToOthers(cfg Config, machines []*clusterpb.Placed) map[string]uint64 {
	given := map[string]uint64{}
	ours := state.ForCluster(cfg.Cluster, state.RolePod)
	for _, m := range machines {
		if has(m, ours) {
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
		var pool *clusterapi.PoolAnswer // as it was said last
		for {
			before := node.DeepCopy()
			members, machines, err := p.ask(ctx)
			if now := p.askPool(ctx); now != nil {
				pool = now
			}
			switch {
			case ctx.Err() != nil:
				return
			case err == nil:
				answered = time.Now()
				node.Status.Capacity, node.Status.Allocatable = capacity(p.cfg, members, machines, pool)
				set(&node, corev1.NodeReady, corev1.ConditionTrue, ReasonReady, "virtax answers")
				pressure(&node, pool)
			default:
				p.log.Warn("virtax does not answer", "since", answered, "error", err)
				if time.Since(answered) >= p.cfg.GiveUp {
					// The capacity stays as last known: the pods are still there. The message has no error
					// in it, as one that changed each time would be an update each time.
					set(&node, corev1.NodeReady, corev1.ConditionFalse, ReasonUnreachable,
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

// askPool asks for the storage pool. A node whose virtax does not say is as good as another, so that is no failure.
func (p *Provider) askPool(ctx context.Context) *clusterapi.PoolAnswer {
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	pool, err := p.cfg.Virtax.Cluster.Pool(ctx, &clusterapi.PoolRequest{})
	if err != nil {
		p.log.Debug("virtax does not say how large its pool is", "error", err)
		return nil
	}
	return pool
}

// pressure sets the node's DiskPressure. virtax keeps a reserve of the pool for new disks, points and memory, and has
// writes to the disks that are there wait once no more than that is free. A pod that starts then could not write, and
// with the condition Kubernetes sends no more. It ends only when a tenth of the reserve is free beyond it, so that it
// does not come and go with every segment that is written.
func pressure(node *corev1.Node, pool *clusterapi.PoolAnswer) {
	size, free := room(pool)
	if size == 0 {
		return
	}
	enough := pool.GetReserve()
	for _, c := range node.Status.Conditions {
		if c.Type == corev1.NodeDiskPressure && c.Status == corev1.ConditionTrue {
			enough += enough / 10
		}
	}
	if free <= enough {
		set(node, corev1.NodeDiskPressure, corev1.ConditionTrue, ReasonPoolFull,
			"the virtax storage pool has no more room free than its reserve, and writes to disks wait")
		return
	}
	set(node, corev1.NodeDiskPressure, corev1.ConditionFalse, ReasonPoolHasRoom, "the virtax storage pool has room")
}

func set(node *corev1.Node, kind corev1.NodeConditionType, status corev1.ConditionStatus, reason, message string) {
	for i := range node.Status.Conditions {
		c := &node.Status.Conditions[i]
		if c.Type != kind {
			continue
		}
		if c.Status != status {
			c.LastTransitionTime = metav1.Now()
		}
		c.Status, c.Reason, c.Message = status, reason, message
	}
}
