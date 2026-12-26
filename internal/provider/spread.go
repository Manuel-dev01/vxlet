package provider

import (
	"cmp"
	"context"
	"slices"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"

	"github.com/Manuel-dev01/vxlet/internal/node"
	"github.com/Manuel-dev01/vxlet/internal/state"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	clusterapi "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/cluster"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

const (
	// spreadAgain is how long it holds which worker each pod is on. Pods that are made meanwhile are counted by hand.
	spreadAgain = time.Second
	// spreadTime is how long that may take to find out. A pod does not wait longer for a better place.
	spreadTime = 2 * time.Second
)

// spreading is where the pods are, for those that are made now.
type spreading struct {
	mu      sync.Mutex
	at      time.Time            // of the last look
	workers []string             // that take pods of the node, the one first that has given the least of its memory
	on      map[types.UID]string // the worker of each pod, as it was then or as it was made since
	pending map[types.UID]string // the worker that a pod is being made on
}

// spread makes a pod's machine on the worker that has the fewest pods of the same owner, so that a Service outlives the
// loss of one. virtax by itself looks at memory alone. A worker that does not take the machine is no reason to fail: then
// it is the one with the next fewest, and at last virtax has the choice.
func (p *Provider) spread(ctx context.Context, pod *corev1.Pod, request *machinepb.CreateRequest) (*clusterpb.Placed, error) {
	for tried := []string(nil); ; {
		on := p.choose(ctx, pod, tried)
		if request.On = nil; on != "" {
			request.On = &on
		}
		machine, err := p.Virtax.Machine.Create(ctx, request)
		p.chosen(pod.UID, machine.GetOn())
		if err == nil || on == "" || !refused(err) {
			return machine, err
		}
		p.Log.Debug("the worker does not take the pod", "pod", nameOf(pod), "worker", on, "error", err)
		tried = append(tried, on)
	}
}

// refused says that no machine was made, for a reason that another worker may not have. A create whose answer was lost
// is none of these, and must not be made twice.
func refused(err error) bool {
	return client.Is(err, "no-room") || client.IsClass(err, client.Conflict) || client.IsClass(err, client.Missing)
}

// choose gives the worker for a pod, and counts the pod there until chosen is called. It is empty when there is nothing
// to choose: the pod has no owner, there is one worker, or all were tried.
func (p *Provider) choose(ctx context.Context, pod *corev1.Pod, tried []string) string {
	owner := metav1.GetControllerOf(pod)
	if owner == nil {
		return ""
	}
	s := &p.spreading
	s.mu.Lock()
	defer s.mu.Unlock()
	if time.Since(s.at) >= spreadAgain {
		p.lookWhere(ctx)
	}
	if len(s.workers) < 2 {
		return ""
	}
	pods, err := p.Pods.Pods(pod.Namespace).List(labels.Everything())
	if err != nil {
		return ""
	}
	siblings, pending := map[string]int{}, map[string]int{}
	for _, one := range pods {
		if of := metav1.GetControllerOf(one); of != nil && of.UID == owner.UID && one.UID != pod.UID && one.DeletionTimestamp == nil && !ended(one) {
			siblings[cmp.Or(s.pending[one.UID], s.on[one.UID])]++
		}
	}
	for _, on := range s.pending {
		pending[on]++
	}
	left := slices.DeleteFunc(slices.Clone(s.workers), func(one string) bool { return slices.Contains(tried, one) })
	if len(left) == 0 {
		return ""
	}
	on := slices.MinFunc(left, func(a, b string) int { // the first of those that are equal
		return cmp.Or(cmp.Compare(siblings[a], siblings[b]), cmp.Compare(pending[a], pending[b]))
	})
	s.pending[pod.UID] = on
	return on
}

// chosen says where a pod's machine was made. on is empty when it was not.
func (p *Provider) chosen(pod types.UID, on string) {
	s := &p.spreading
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.pending, pod)
	if on != "" {
		s.on[pod] = on
	}
}

// lookWhere asks which workers there are and which pods they have. When that is not known, virtax has the choice for a
// while. With the lock of spreading held.
func (p *Provider) lookWhere(ctx context.Context) {
	s := &p.spreading
	s.workers = nil
	defer func() { s.at = time.Now() }()
	ctx, cancel := context.WithTimeout(ctx, spreadTime)
	defer cancel()
	nodes, err := p.Virtax.Cluster.Nodes(ctx, &clusterapi.NodesRequest{})
	if err != nil {
		p.Log.Debug("the pods are not spread, as the workers are not known", "error", err)
		return
	}
	takes := slices.DeleteFunc(nodes.GetMembers(), func(one *clusterpb.Member) bool { return !node.Takes(one, p.Cluster.NodeName) })
	if len(takes) < 2 {
		return
	}
	list, err := p.Virtax.Machine.List(ctx, &machinepb.ListRequest{Matching: &modelpb.Matching{Labels: state.ForCluster(p.Cluster.Name, state.RolePod)}})
	if err != nil {
		p.Log.Debug("the pods are not spread, as it is not known where they are", "error", err)
		return
	}
	s.on = map[types.UID]string{}
	for _, machine := range list.GetMachines() {
		if on := cmp.Or(machine.GetMoving(), machine.GetOn()); on != "" {
			s.on[types.UID(machine.GetLabels()[state.LabelPodUID])] = on
		}
	}
	given := func(one *clusterpb.Member) float64 {
		return float64(one.GetMemoryGiven()) / max(1, float64(one.GetMemoryTotal()))
	}
	slices.SortStableFunc(takes, func(a, b *clusterpb.Member) int { return cmp.Compare(given(a), given(b)) })
	for _, one := range takes {
		s.workers = append(s.workers, one.GetNode().GetWorker().GetName())
	}
}
