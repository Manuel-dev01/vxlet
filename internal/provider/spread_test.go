package provider

import (
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/Manuel-dev01/vxlet/internal/state"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	pointpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/point"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

// sibling is the nth pod of an owner.
func sibling(owner string, n int) *corev1.Pod {
	return podOf(fmt.Sprint(owner, "-", n), func(pod *corev1.Pod) {
		pod.UID = types.UID(fmt.Sprint(owner, "-uid-", n))
		pod.OwnerReferences = []metav1.OwnerReference{{Kind: "ReplicaSet", Name: owner, UID: types.UID(owner), Controller: proto.Bool(true)}}
	})
}

// spreads makes a machine of so much memory for a pod, from the image or from a point, without a worker of the provider.
func (r *rig) spreads(pod *corev1.Pod, memory uint64, point *modelpb.Point) (*clusterpb.Placed, error) {
	r.t.Helper()
	// Or the provider's first look at the cluster could take its machine for one of a pod that is gone.
	if _, err := r.kube.CoreV1().Pods(pod.Namespace).Create(r.t.Context(), pod, metav1.CreateOptions{}); err != nil {
		return nil, err
	}
	_ = r.pods.Add(pod)
	from := r.image.GetId()
	if point != nil {
		from = point.GetDisks()[0].GetDisk()
	}
	disk, err := r.api.Disk.Copy(r.t.Context(), &diskpb.CopyRequest{Disk: from})
	if err == nil {
		_, err = r.api.DiskReady(r.t.Context(), disk.GetId())
	}
	if err != nil {
		return nil, err
	}
	start := &modelpb.Start{From: &modelpb.Start_Oci{Oci: &modelpb.FromOci{Disk: disk.GetId(), Size: &modelpb.Size{Cpus: 1, Memory: memory}}}}
	if point != nil {
		start = &modelpb.Start{From: &modelpb.Start_Point{Point: &modelpb.FromPoint{Point: point.GetId(), Disk: disk.GetId()}}}
	}
	return r.spread(r.t.Context(), pod, &machinepb.CreateRequest{Start: start, Described: &modelpb.Described{Labels: &modelpb.Labels{
		Labels: state.ForPod("test", state.RolePod, state.Pod{UID: string(pod.UID), Namespace: pod.Namespace, Name: pod.Name})}}})
}

// where counts the pods of an owner on each worker.
func (r *rig) where(owner string, n int) map[string]int {
	r.t.Helper()
	count := map[string]int{}
	for _, machine := range r.machines() {
		for i := range n {
			if machine.GetLabels()[state.LabelPodUID] == fmt.Sprint(owner, "-uid-", i) {
				count[machine.GetOn()]++
			}
		}
	}
	return count
}

const gib = 1 << 30

// Pods that are made at once or one after the other are spread. A large one of somebody else's has virtax itself put
// all of them on the other worker.
func TestSpread(t *testing.T) {
	for _, atOnce := range []bool{false, true} {
		t.Run(fmt.Sprint("at once ", atOnce), func(t *testing.T) {
			t.Parallel()
			r := newRig(t, fakecontrol.Workers("worker-1", "worker-2"))
			if _, err := r.spreads(sibling("large", 0), 32*gib, nil); err != nil {
				t.Fatal(err)
			}
			var all sync.WaitGroup
			for i := range 6 {
				one := func() {
					if _, err := r.spreads(sibling("web", i), gib, nil); err != nil {
						t.Error(err)
					}
				}
				if atOnce {
					all.Go(one)
				} else {
					one()
				}
			}
			all.Wait()
			if got := r.where("web", 6); got["worker-1"] != 3 || got["worker-2"] != 3 {
				t.Errorf("the replicas are on %v", got)
			}
		})
	}
}

// The machines of real pods are made so too, once a pod's worker makes them with spread.
func TestPodsAreSpread(t *testing.T) {
	if !has(t, "w.p.spread(") {
		t.Skip("worker.go does not call spread yet")
	}
	r := newRig(t, fakecontrol.Workers("worker-1", "worker-2"))
	if _, err := r.spreads(sibling("large", 0), 32*gib, nil); err != nil {
		t.Fatal(err)
	}
	for i := range 4 {
		pod := sibling("web", i)
		r.create(pod)
		r.ready(pod)
	}
	if got := r.where("web", 4); got["worker-1"] != 2 || got["worker-2"] != 2 {
		t.Errorf("the replicas are on %v", got)
	}
}

// It is a preference: what does not fit there goes elsewhere, and what fits nowhere is told so by virtax.
func TestSpreadIsAPreference(t *testing.T) {
	r := newRig(t, fakecontrol.Workers("worker-1", "worker-2", "worker-3"))
	r.cluster.CapacityMemory(8*gib, 1)
	for i := range 2 { // 2 of 8 GiB are left on two of the workers
		if _, err := r.spreads(sibling("large", i), 6*gib, nil); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 2 { // the first goes to the third worker, and the second has no other
		if machine, err := r.spreads(sibling("web", i), 4*gib, nil); err != nil {
			t.Errorf("the replica %d: %v", i, err)
		} else if n := r.where("large", 2)[machine.GetOn()]; n != 0 {
			t.Errorf("the replica %d is where it does not fit", i)
		}
	}
	asked := len(r.cluster.Calls("Machine.Create"))
	if _, err := r.spreads(sibling("web", 2), 4*gib, nil); !client.Is(err, "no-room") {
		t.Errorf("with room nowhere: %v", err)
	}
	calls := r.cluster.Calls("Machine.Create")[asked:]
	if last := calls[len(calls)-1].Request.(*machinepb.CreateRequest); last.On != nil {
		t.Errorf("virtax was never asked without a worker, last with %q", last.GetOn())
	}
}

// With the answer lost there may be a machine, and another must not be made.
func TestSpreadWithTheAnswerLost(t *testing.T) {
	r := newRig(t, fakecontrol.Workers("worker-1", "worker-2"))
	r.cluster.FailNextAfterChange("Machine.Create", fakecontrol.OutcomeUnknown("the leader changed"), 1)
	if _, err := r.spreads(sibling("web", 0), gib, nil); !client.Is(err, client.CodeOutcomeUnknown) {
		t.Errorf("it says %v", err)
	}
	if n := len(r.machines()); n != 1 {
		t.Errorf("%d machines", n)
	}
}

// Nobody is asked, and nothing is named, for a pod that has no siblings or when there is one worker. A dead worker, or
// a sibling that is on its way out, does not count.
func TestSpreadCounts(t *testing.T) {
	r := newRig(t, fakecontrol.Workers("worker-1", "worker-2", "worker-3"))
	first, err := r.spreads(sibling("web", 0), gib, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.spreads(podOf("alone"), gib, nil); err != nil {
		t.Fatal(err)
	}
	if last := r.cluster.Calls("Machine.Create")[1].Request.(*machinepb.CreateRequest); last.On != nil {
		t.Errorf("a pod of nobody is put on %q", last.GetOn())
	}
	left := slices.DeleteFunc([]string{"worker-1", "worker-2", "worker-3"}, func(one string) bool { return one == first.GetOn() })
	r.cluster.LoseWorker(left[0])
	time.Sleep(spreadAgain)
	for i := range 2 {
		if _, err := r.spreads(sibling("web", i+1), gib, nil); err != nil {
			t.Fatal(err)
		}
	}
	got := r.where("web", 3)
	if got[left[0]] != 0 || got[left[1]] == 0 || got[first.GetOn()] == 0 {
		t.Errorf("the replicas are on %v, and %s is dead", got, left[0])
	}
	crowded := first.GetOn()
	if got[left[1]] == 2 {
		crowded = left[1]
	}
	for i := range 3 { // both that are there go
		if pod := sibling("web", i); r.machineOf(pod).GetOn() == crowded {
			pod.DeletionTimestamp = &metav1.Time{Time: time.Now()}
			_ = r.pods.Update(pod)
		}
	}
	if next, err := r.spreads(sibling("web", 3), gib, nil); err != nil || next.GetOn() != crowded {
		t.Errorf("the next one is on %s, %v, and not on %s, whose pods all go", next.GetOn(), err, crowded)
	}
}

// A pinned point is on every worker, so its forks are spread like any other pods.
func TestSpreadForks(t *testing.T) {
	r := newRig(t, fakecontrol.Workers("worker-1", "worker-2"), fakecontrol.PointsReadyAtOnce())
	first, err := r.spreads(sibling("web", 0), gib, nil)
	if err == nil {
		_, err = r.api.UntilPhase(t.Context(), first.GetId(), modelpb.Phase_PHASE_RUNNING)
	}
	if err != nil {
		t.Fatal(err)
	}
	point, err := r.api.Machine.Capture(t.Context(), &machinepb.CaptureRequest{Machine: first.GetId()})
	if err == nil {
		_, err = r.api.Point.Ready(t.Context(), &pointpb.ReadyRequest{Point: point.GetId()})
	}
	if err == nil {
		_, err = r.api.Point.Pin(t.Context(), &pointpb.PinRequest{Point: point.GetId()})
	}
	if err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		if _, err := r.spreads(sibling("web", i+1), 0, point); err != nil {
			t.Fatal(err)
		}
	}
	if got := r.where("web", 4); got["worker-1"] != 2 || got["worker-2"] != 2 {
		t.Errorf("the replicas are on %v", got)
	}
}
