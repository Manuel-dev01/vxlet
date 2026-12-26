package provider

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clienttesting "k8s.io/client-go/testing"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/internal/csi"
	"github.com/Manuel-dev01/vxlet/internal/forkscale"
	"github.com/Manuel-dev01/vxlet/internal/mapping"
	"github.com/Manuel-dev01/vxlet/internal/state"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	pointpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/point"
	secretpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/secret"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

const rsUID = "aaaabbbb-0000-4000-8000-000000000001"

// replica is the nth pod of a Deployment that scales by fork.
func replica(n int, change ...func(*corev1.Pod)) *corev1.Pod {
	return podOf(fmt.Sprint("web-", n), append([]func(*corev1.Pod){func(pod *corev1.Pod) {
		pod.UID = types.UID(fmt.Sprintf("%08x-0000-4000-8000-%012x", n+1, n+1))
		pod.CreationTimestamp = metav1.NewTime(time.Date(2026, 12, 23, 0, 0, n, 0, time.UTC))
		pod.Labels = map[string]string{appsv1.DefaultDeploymentUniqueLabelKey: "5d4"}
		pod.Annotations = map[string]string{forkscale.AnnotationScale: "fork"}
		pod.OwnerReferences = []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "web-5d4", UID: rsUID, Controller: proto.Bool(true)}}
	}}, change...)...)
}

// scale makes the pods' ReplicaSet and the pods, and waits until all of them are ready.
func (r *rig) scale(pods ...*corev1.Pod) {
	r.t.Helper()
	_ = r.sets.Add(&appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "web-5d4", UID: rsUID, Labels: map[string]string{appsv1.DefaultDeploymentUniqueLabelKey: "5d4"}},
		Spec:       appsv1.ReplicaSetSpec{Replicas: proto.Int32(int32(len(pods)))},
	})
	for _, pod := range pods {
		r.create(pod)
	}
	for _, pod := range pods {
		r.ready(pod)
	}
}

func (r *rig) machineOf(pod *corev1.Pod) *clusterpb.Placed {
	r.t.Helper()
	for _, machine := range r.machines() {
		if machine.GetLabels()[state.LabelPodUID] == string(pod.UID) {
			return machine
		}
	}
	r.t.Fatalf("%s has no machine", pod.Name)
	return nil
}

// forked counts the pods that came out of the memory of another. It checks that each has an identity of its
// own, variables and files from its own store, and one disk that goes with its memory.
func (r *rig) forked(pods ...*corev1.Pod) (forked int) {
	r.t.Helper()
	for _, pod := range pods {
		machine := r.machineOf(pod)
		config, _ := mapping.AgentConfig(machine)
		agent := agentv1.NewAgentClient(r.api.GuestConn(machine.GetId(), agentv1.ServiceName))
		status, err := agent.Status(r.t.Context(), &agentv1.StatusRequest{})
		if err != nil || !status.GetReidentified() || config.Pod.UID != string(pod.UID) || status.GetGeneration() != config.Generation {
			r.t.Errorf("%s: the agent has %v, %v; its configuration is that of %+v", pod.Name, status, err, config.Pod)
		}
		if got := r.status(pod).PodIP; got != addressOf(machine) {
			r.t.Errorf("%s says it has the address %s, and has %s", pod.Name, got, addressOf(machine))
		}
		name := state.StoreName(string(pod.UID))
		stores, err := r.api.Secret.ListStores(r.t.Context(), &secretpb.ListStoresRequest{Matching: &modelpb.Matching{Name: &name}})
		if err != nil || len(stores.GetStores()) != 1 {
			r.t.Fatalf("%s: stores %v, %v", pod.Name, stores, err)
		}
		for _, file := range machine.GetInside().GetEnvironment().GetFiles() {
			if file.GetSecret().GetStore() != stores.Stores[0].GetId() {
				r.t.Errorf("%s has a file of another pod's: %v", pod.Name, file)
			}
		}
		disks, err := r.api.Disk.List(r.t.Context(), &diskpb.ListRequest{Frozen: proto.Bool(false), Matching: &modelpb.Matching{Labels: map[string]string{state.LabelPodUID: string(pod.UID)}}})
		if err != nil || len(disks.GetDisks()) != 1 || disks.Disks[0].GetLabels()[state.LabelPoint] != machine.GetLabels()[state.LabelPoint] {
			r.t.Errorf("%s: disks %v, %v", pod.Name, disks.GetDisks(), err)
		}
		if forks(machine) {
			forked++
		}
	}
	return forked
}

func (r *rig) points() []*modelpb.Point {
	r.t.Helper()
	list, err := r.api.Point.List(r.t.Context(), &pointpb.ListRequest{})
	if err != nil {
		r.t.Fatal(err)
	}
	return list.GetPoints()
}

// The first replica starts from the image and the others from its memory.
func TestScaleByFork(t *testing.T) {
	r := newRig(t, fakecontrol.PointsReadyAtOnce())
	pods := []*corev1.Pod{replica(0), replica(1), replica(2), replica(3), replica(4), replica(5)}
	r.scale(pods...)
	if got := r.forked(pods...); got != 5 {
		t.Errorf("%d of 6 pods were forked, want 5", got)
	}
	source := pods[0]
	if forks(r.machineOf(source)) {
		t.Error("the oldest pod was forked")
	}

	// No pod is shown with a machine before it is the pod's: it had the source's identity until then.
	r.mu.Lock()
	first := map[types.UID]corev1.PodStatus{}
	var held bool
	for _, one := range r.told {
		held = held || strings.Contains(waitingMessage(one.Status), "waiting for")
		if _, there := first[one.UID]; !there && one.Status.ContainerStatuses[0].ContainerID != "" {
			first[one.UID] = one.Status
		}
	}
	r.mu.Unlock()
	if !held {
		t.Error("no pod said that it waits for the first replica")
	}
	for _, pod := range pods[1:] {
		if got := first[pod.UID]; got.ContainerStatuses[0].State.Running == nil {
			t.Errorf("%s was first shown with a machine as %+v", pod.Name, got)
		}
	}
	if got := r.Running(); len(got) != 6 || slices.IndexFunc(got, func(one Running) bool { return one.Forked != (one.Pod.UID != source.UID) }) >= 0 {
		t.Errorf("running %+v", got)
	}

	// The source goes. Its store stays for as long as the point names it, and the point goes on.
	if err := r.DeletePod(t.Context(), source); err != nil {
		t.Fatal(err)
	}
	r.gone(source)
	r.until("the source is gone", func() bool { m, d, _ := r.left(); return m == 5 && d == 5 })
	r.until("its worker has ended", func() bool { r.Provider.mu.Lock(); defer r.Provider.mu.Unlock(); return len(r.Provider.pods) == 5 })
	if _, _, stores := r.left(); stores != 6 {
		t.Errorf("%d stores, want that of the source too", stores)
	}
	r.restart() // and nothing of it is taken for a leftover
	more := replica(6)
	r.scale(more)
	if r.forked(more) != 1 {
		t.Error("a pod that came later was not forked")
	}
	for _, point := range r.points() {
		if _, err := r.api.Point.Remove(t.Context(), &pointpb.RemoveRequest{Point: point.GetId()}); err != nil {
			t.Fatal(err)
		}
	}
	r.until("the store of the source is gone", func() bool { r.Resync(); _, _, stores := r.left(); return stores == 6 })
}

func waitingMessage(status corev1.PodStatus) string {
	if len(status.ContainerStatuses) == 0 || status.ContainerStatuses[0].State.Waiting == nil {
		return ""
	}
	return status.ContainerStatuses[0].State.Waiting.Message
}

// An answer that is lost while a fork is made leaves nothing behind, and no pod with another's identity.
func TestForkAnswersThatAreLost(t *testing.T) {
	for _, method := range []string{"Disk.List", "Disk.Copy", "Disk.Ready", "Machine.Create", "Machine.Get", "Inside.Environment", "Inside.Services", "Point.List"} {
		for when, fail := range map[string]func(*fakecontrol.Control, string, error, int){
			"before": (*fakecontrol.Control).FailNext, "after": (*fakecontrol.Control).FailNextAfterChange,
		} {
			t.Run(method+" "+when, func(t *testing.T) {
				t.Parallel()
				r := newRig(t, fakecontrol.PointsReadyAtOnce())
				first, second := replica(0), replica(1)
				r.scale(first)
				r.until("there is a point", func() bool { return len(r.points()) == 1 })
				fail(r.cluster, method, fakecontrol.OutcomeUnknown("the leader changed"), 2)
				r.scale(second)
				if r.forked(first, second) != 1 {
					t.Error("the pod was not forked")
				}
				if m, d, s := r.left(); m != 2 || d != 2 || s != 2 {
					t.Errorf("%d machines, %d disks, %d stores", m, d, s)
				}
			})
		}
	}
}

// A controller that ends while a fork is made, and another that goes on with it.
func TestForkOverARestart(t *testing.T) {
	for _, method := range []string{"Disk.Copy", "Machine.Create", "Inside.Environment", "Inside.Services"} {
		t.Run(method, func(t *testing.T) {
			t.Parallel()
			r := newRig(t, fakecontrol.PointsReadyAtOnce())
			first, second := replica(0), replica(1)
			r.scale(first)
			r.until("there is a point", func() bool { return len(r.points()) == 1 })
			before := len(r.cluster.Calls(method))
			r.cluster.FailNextAfterChange(method, fakecontrol.OutcomeUnknown("the controller ends"), 1)
			r.create(second)
			r.until("it got there", func() bool { return len(r.cluster.Calls(method)) > before })
			r.restart()
			r.take(second, false) // as virtual-kubelet does for a pod that it does not know to run
			r.ready(second)
			if r.forked(first, second) != 1 {
				t.Error("the pod was not forked")
			}
			if m, d, s := r.left(); m != 2 || d != 2 || s != 2 {
				t.Errorf("%d machines, %d disks, %d stores", m, d, s)
			}
		})
	}
}

// A fork that cannot take up its identity is removed, and the pod starts from its image in the end.
func TestForksThatFail(t *testing.T) {
	for name, answer := range map[string]func() (*agentv1.Reidentified, error){
		"its on-fork command fails": func() (*agentv1.Reidentified, error) {
			return &agentv1.Reidentified{OnForkExit: 3, OnForkOutput: "the password is hunter2"}, nil
		},
		"it gets no identity": func() (*agentv1.Reidentified, error) { return nil, grpcstatus.Error(codes.Unavailable, "not yet") },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := newRig(t, fakecontrol.PointsReadyAtOnce())
			r.formTime = 200 * time.Millisecond
			var tries atomic.Int32
			instead := func(to *agentv1.Identity) (*agentv1.Reidentified, error) {
				if to.GetForkedFrom() == "" {
					return nil, nil
				}
				tries.Add(1)
				return answer()
			}
			r.reidentify.Store(&instead)
			first, second := replica(0), replica(1)
			r.scale(first)
			r.until("there is a point", func() bool { return len(r.points()) == 1 })
			r.scale(second)
			if r.forked(first, second) != 0 {
				t.Error("the pod was forked")
			}
			if m, d, s := r.left(); m != 2 || d != 2 || s != 2 {
				t.Errorf("%d machines, %d disks, %d stores", m, d, s)
			}
			if strings.HasPrefix(name, "its") && tries.Load() != 2 {
				t.Errorf("the on-fork command ran %d times, want once in each of two forks", tries.Load())
			}
			r.mu.Lock()
			defer r.mu.Unlock()
			for _, one := range r.told {
				if one.Status.Phase == corev1.PodFailed || strings.Contains(fmt.Sprint(one.Status), "hunter2") {
					t.Fatalf("told %+v", one.Status)
				}
			}
		})
	}
}

// What fails for another reason than the fork is not held against its point.
func TestAForkIsNotToBlame(t *testing.T) {
	r := newRig(t, fakecontrol.PointsReadyAtOnce())
	first, second := replica(0), replica(1)
	r.scale(first)
	r.until("there is a point", func() bool { return len(r.points()) == 1 })
	var left atomic.Int32
	left.Store(4)
	r.kube.PrependReactor("create", "serviceaccounts", func(clienttesting.Action) (bool, runtime.Object, error) {
		if left.Add(-1) >= 0 {
			return true, nil, errors.New("the API server is busy")
		}
		return false, nil, nil
	})
	r.scale(second)
	if r.forked(first, second) != 1 {
		t.Error("the pod was not forked")
	}
}

// A pod does not start from memory that was made with other inputs.
func TestForkInputs(t *testing.T) {
	r := newRig(t, fakecontrol.PointsReadyAtOnce())
	config := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "app", UID: "cccc0000-0000-4000-8000-000000000001", ResourceVersion: "1"}, Data: map[string]string{"MODE": "a"}}
	_ = r.configMaps.Add(config)
	from := func(pod *corev1.Pod) {
		pod.Spec.Containers[0].EnvFrom = []corev1.EnvFromSource{{ConfigMapRef: &corev1.ConfigMapEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "app"}}}}
	}
	first, second, third := replica(0, from), replica(1, from), replica(2, from)
	r.scale(first)
	r.until("there is a point", func() bool { return len(r.points()) == 1 })
	config = config.DeepCopy()
	config.ResourceVersion, config.Data["MODE"] = "2", "b"
	_ = r.configMaps.Update(config)
	r.scale(second)
	if forks(r.machineOf(second)) {
		t.Error("it was forked from memory with the old variable")
	}
	now := r.machineOf(second).GetLabels()[state.LabelInputsHash]
	r.until("there is a point of the new one", func() bool {
		return slices.ContainsFunc(r.points(), func(p *modelpb.Point) bool { return p.GetLabels()[state.LabelInputsHash] == now && p.GetReady() })
	})
	r.scale(third)
	if got := r.machineOf(third).GetLabels(); got[state.LabelForkedFrom] != second.Name || got[state.LabelInputsHash] != now {
		t.Errorf("the third is of %v", got)
	}

	// It changes once more, after it was decided that a pod is forked and before that is done.
	fourth, copies := replica(3, from), len(r.cluster.Calls("Disk.Copy"))
	r.cluster.Latency("Disk.Copy", 300*time.Millisecond)
	r.create(fourth)
	r.until("its disk is copied", func() bool { return len(r.cluster.Calls("Disk.Copy")) > copies })
	config = config.DeepCopy()
	config.ResourceVersion, config.Data["MODE"] = "3", "c"
	_ = r.configMaps.Update(config)
	r.ready(fourth)
	if got := r.machineOf(fourth).GetLabels(); got[state.LabelInputsHash] == now || got[state.LabelForkedFrom] != "" {
		t.Errorf("the fourth has the old variable: %v", got)
	}
}

// An application may have read a file once, at its start. A replica that is made after the file has changed must not
// go on from what it said before, and the first of these is the source of the others.
func TestForkInputsInFiles(t *testing.T) {
	r := newRig(t, fakecontrol.PointsReadyAtOnce())
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "db", UID: "cccc0000-0000-4000-8000-000000000002", ResourceVersion: "1"}, Data: map[string][]byte{"password": []byte("a")}}
	_ = r.secrets.Add(secret)
	reads := func(pod *corev1.Pod) {
		pod.Spec.Volumes = []corev1.Volume{{Name: "db", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "db"}}}}
		pod.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{Name: "db", MountPath: "/db"}}
	}
	first, second, third, fourth := replica(0, reads), replica(1, reads), replica(2, reads), replica(3, reads)
	r.scale(first)
	r.until("there is a point", func() bool { return len(r.points()) == 1 })
	r.scale(second)
	if got := r.machineOf(second).GetLabels()[state.LabelForkedFrom]; got != first.Name {
		t.Fatalf("before the change the second is of %q", got)
	}
	secret = secret.DeepCopy()
	secret.ResourceVersion, secret.Data["password"] = "2", []byte("b")
	_ = r.secrets.Update(secret)
	r.scale(third)
	if forks(r.machineOf(third)) {
		t.Error("it was forked from memory with the old password")
	}
	r.until("there is a point of the new one", func() bool {
		return slices.ContainsFunc(r.points(), func(p *modelpb.Point) bool { return p.GetLabels()[state.LabelPod] == third.Name && p.GetReady() })
	})
	r.scale(fourth)
	if got := r.machineOf(fourth).GetLabels()[state.LabelForkedFrom]; got != third.Name {
		t.Errorf("the fourth is of %q, want one of %s", got, third.Name)
	}
}

// readyOnce says whether a pod was ever told to be Ready.
func (r *rig) readyOnce(pod *corev1.Pod) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.ContainsFunc(r.told, func(one *corev1.Pod) bool { return one.UID == pod.UID && is(one.Status, corev1.PodReady) })
}

// The first replica is captured before a Service sends it anything, and all the same it is Ready before long.
func TestCapturedBeforeItServes(t *testing.T) {
	kept := func(r *rig, pod *corev1.Pod) {
		r.t.Helper()
		r.until("it is captured", func() bool { return len(r.points()) == 1 })
		r.until("it says so", func() bool {
			return slices.ContainsFunc(r.status(pod).Conditions, func(c corev1.PodCondition) bool {
				return c.Type == corev1.PodReady && strings.Contains(c.Message, "captured before it serves")
			})
		})
		time.Sleep(300 * time.Millisecond)
		if r.readyOnce(pod) {
			r.t.Fatal("it was Ready before its point was")
		}
	}
	for name, c := range map[string]struct {
		keep time.Duration
		test func(r *rig, first, second *corev1.Pod)
	}{
		"until its point is ready": {time.Minute, func(r *rig, first, second *corev1.Pod) {
			kept(r, first)
			r.cluster.AdvancePoint(r.points()[0].GetId())
			r.ready(first)
			r.ready(second)
			if r.forked(first, second) != 1 {
				r.t.Error("the second was not forked")
			}
		}},
		"over a restart of the controller": {time.Minute, func(r *rig, first, second *corev1.Pod) {
			kept(r, first)
			r.restart()
			r.take(second, false) // as virtual-kubelet does for a pod that it does not know to run
			kept(r, first)
			r.cluster.AdvancePoint(r.points()[0].GetId())
			r.ready(first)
			r.ready(second)
			if len(r.points()) != 1 || r.forked(first, second) != 1 {
				r.t.Errorf("points %v", r.points())
			}
		}},
		"not for longer than it may be": {time.Second, func(r *rig, first, second *corev1.Pod) {
			kept(r, first)
			r.ready(first)
			if point := r.points()[0]; point.GetReady() {
				r.t.Fatal("the point is ready, so this shows nothing")
			}
			r.cluster.AdvancePoint(r.points()[0].GetId()) // which goes on meanwhile
			r.ready(second)
			if r.forked(first, second) != 1 {
				r.t.Error("the second was not forked")
			}
		}},
		"not when it cannot be captured": {time.Minute, func(r *rig, first, _ *corev1.Pod) {
			r.ready(first)
			if len(r.points()) != 0 {
				r.t.Errorf("points %v", r.points())
			}
		}},
		"not when it serves already": {time.Minute, func(r *rig, first, _ *corev1.Pod) {
			kept(r, first)
			before := r.points()[0].GetId()
			r.cluster.AdvancePoint(before)
			r.ready(first)
			if _, err := r.api.Point.Remove(r.t.Context(), &pointpb.RemoveRequest{Point: before}); err != nil {
				r.t.Fatal(err)
			}
			r.restart()
			r.until("it is captured again", func() bool { return len(r.points()) == 1 && r.points()[0].GetId() != before })
			time.Sleep(300 * time.Millisecond)
			r.mu.Lock()
			defer r.mu.Unlock()
			var served bool
			for _, one := range r.told {
				if one.UID != first.UID {
					continue
				}
				now := is(one.Status, corev1.PodReady)
				if served && !now {
					r.t.Errorf("it was Ready, and then not: %+v", one.Status.Conditions)
				}
				served = served || now
			}
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := newRig(t)
			r.keepUnready = c.keep
			r.restart()
			if name == "not when it cannot be captured" {
				r.cluster.FailNext("Machine.Capture", grpcstatus.Error(codes.PermissionDenied, "not with this key"), 1)
			}
			first, second := replica(0), replica(1)
			r.create(first)
			if name != "not when it serves already" {
				r.create(second)
			}
			_ = r.sets.Add(&appsv1.ReplicaSet{
				ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "web-5d4", UID: rsUID, Labels: map[string]string{appsv1.DefaultDeploymentUniqueLabelKey: "5d4"}},
				Spec:       appsv1.ReplicaSetSpec{Replicas: proto.Int32(2)},
			})
			c.test(r, first, second)
		})
	}
}

// A pod that is deleted while it is captured stops once its memory is in the pool.
func TestDeletedWhileCaptured(t *testing.T) {
	r := newRig(t)
	pod := replica(0)
	r.scale(pod)
	r.until("it is captured", func() bool { return len(r.points()) == 1 })
	if err := r.DeletePod(t.Context(), pod); err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond)
	if calls := r.cluster.Calls("Machine.Stop"); len(calls) != 0 {
		t.Errorf("it was stopped before its point was ready: %v", calls)
	}
	r.cluster.AdvancePoint(r.points()[0].GetId())
	r.gone(pod)
	r.until("the pod is gone", func() bool { m, _, _ := r.left(); return m == 0 })
	if got := r.cluster.Calls("Machine.Stop")[0].Request.(*machinepb.StopRequest); got.GetForce() {
		t.Error("it was forced")
	}
	if points := r.points(); len(points) != 1 || !points[0].GetReady() {
		t.Errorf("points %v", points)
	}

	// One that takes too long is given up, so that the container has time to stop.
	late := replica(1, func(pod *corev1.Pod) { pod.Spec.TerminationGracePeriodSeconds = proto.Int64(1) })
	r = newRig(t)
	r.scale(late)
	r.until("it is captured", func() bool { return len(r.points()) == 1 })
	if err := r.DeletePod(t.Context(), late); err != nil {
		t.Fatal(err)
	}
	r.until("it is asked to stop", func() bool { return len(r.cluster.Calls("Machine.Stop")) > 0 })
	if got := r.cluster.Calls("Machine.Stop")[0].Request.(*machinepb.StopRequest); got.GetForce() {
		t.Error("it was forced")
	}
}

// A pod with a claim waits until that has a volume, and only one of vxlet's will do.
func TestClaims(t *testing.T) {
	r := newRig(t)
	pod := podOf("db", func(pod *corev1.Pod) {
		pod.Spec.Volumes = append(pod.Spec.Volumes, corev1.Volume{Name: "data", VolumeSource: corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data"}}})
		pod.Spec.Containers[0].VolumeMounts = append(pod.Spec.Containers[0].VolumeMounts, corev1.VolumeMount{Name: "data", MountPath: "/data"})
	})
	r.create(pod)
	r.until("it waits for the claim", func() bool { return strings.Contains(waitingMessage(r.status(pod)), `"data" not found`) })

	disk := func(labels map[string]string) string {
		made, err := r.api.Disk.Create(t.Context(), &diskpb.CreateRequest{Size: 64 << 20, Described: &modelpb.Described{Labels: &modelpb.Labels{Labels: labels}}})
		if err != nil {
			t.Fatal(err)
		}
		return made.GetId()
	}
	bind := func(disk string) {
		claim := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "data", UID: "dddd0000-0000-4000-8000-000000000001"},
			Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: "pv"}, Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
		}
		_ = r.volumes.Add(&corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "pv"}, Spec: corev1.PersistentVolumeSpec{
			ClaimRef:               &corev1.ObjectReference{UID: claim.UID},
			PersistentVolumeSource: corev1.PersistentVolumeSource{CSI: &corev1.CSIPersistentVolumeSource{Driver: csi.DriverName, VolumeHandle: disk}},
		}})
		_ = r.claims.Add(claim)
		r.ClaimChanged(claim)
	}
	bind(disk(map[string]string{"whose": "somebody else's"}))
	r.until("a foreign disk is refused", func() bool {
		return strings.Contains(waitingMessage(r.status(pod)), "is no volume of the vxlet cluster")
	})
	// By then the tries are more than a second apart, and the pod does not wait for the next.
	time.Sleep(1700 * time.Millisecond)
	own := disk(state.ForCluster("test", state.RoleVolume))
	bind(own)
	bound := time.Now()
	r.ready(pod)
	if took := time.Since(bound); took > 700*time.Millisecond {
		t.Errorf("the pod took %s after its claim was bound", took)
	}
	var has []string
	for _, device := range r.machineOf(pod).GetShape().GetDevices() {
		has = append(has, device.GetBlock().GetDisk())
	}
	if !slices.Contains(has, own) {
		t.Errorf("the machine has the disks %q, and not %q", has, own)
	}
	if err := r.DeletePod(t.Context(), pod); err != nil {
		t.Fatal(err)
	}
	r.gone(pod)
	r.nothingLeft()
	if _, err := r.api.Disk.Get(t.Context(), &diskpb.GetRequest{Disk: own}); err != nil {
		t.Errorf("the volume went with the pod: %v", err)
	}
}
