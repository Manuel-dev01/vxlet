package provider

import (
	"context"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/virtual-kubelet/virtual-kubelet/node/api"
	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	appsv1listers "k8s.io/client-go/listers/apps/v1"
	corev1listers "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/internal/csi"
	"github.com/Manuel-dev01/vxlet/internal/forkscale"
	"github.com/Manuel-dev01/vxlet/internal/state"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

// pointOf scales one replica and waits for its point.
func (r *rig) pointOf(change ...func(*corev1.Pod)) *corev1.Pod {
	r.t.Helper()
	first := replica(0, change...)
	r.scale(first)
	r.until("there is a point", func() bool { p := r.points(); return len(p) == 1 && p[0].GetReady() })
	return first
}

// unformed has every fork answer that it cannot take up its identity yet, for as long as on is true.
func (r *rig) unformed() *atomic.Bool {
	on := &atomic.Bool{}
	on.Store(true)
	instead := func(to *agentv1.Identity) (*agentv1.Reidentified, error) {
		if to.GetForkedFrom() == "" || !on.Load() {
			return nil, nil
		}
		return nil, grpcstatus.Error(codes.Unavailable, "not yet")
	}
	r.reidentify.Store(&instead)
	return on
}

func (r *rig) forkCreates() (disks []string) {
	for _, call := range r.cluster.Calls("Machine.Create") {
		if from := call.Request.(*machinepb.CreateRequest).GetStart().GetPoint(); from != nil {
			disks = append(disks, from.GetDisk())
		}
	}
	return disks
}

// The second fork of a pod starts on the disk that the first one ran on and wrote to, with a memory that
// expects it as it was at the capture.
func TestForkSecondForkOnAUsedDisk(t *testing.T) {
	r := newRig(t, fakecontrol.PointsReadyAtOnce())
	r.pointOf()
	var tries atomic.Int32
	instead := func(to *agentv1.Identity) (*agentv1.Reidentified, error) {
		if to.GetForkedFrom() == "" || tries.Add(1) > 1 {
			return nil, nil
		}
		return &agentv1.Reidentified{OnForkExit: 1}, nil
	}
	r.reidentify.Store(&instead)
	r.scale(replica(1))
	disks := r.forkCreates()
	if len(disks) != 2 {
		t.Fatalf("%d forks, want 2", len(disks))
	}
	if disks[0] == disks[1] {
		t.Errorf("both forks were started on the disk %s, which the first ran on", disks[0])
	}
}

// A fork that failed is removed, and the answer to that is lost.
func TestForkRemoveOfAFailedForkLosesItsAnswer(t *testing.T) {
	r := newRig(t, fakecontrol.PointsReadyAtOnce())
	r.pointOf()
	var tries atomic.Int32
	instead := func(to *agentv1.Identity) (*agentv1.Reidentified, error) {
		if to.GetForkedFrom() == "" || tries.Add(1) > 1 {
			return nil, nil
		}
		return &agentv1.Reidentified{OnForkExit: 1}, nil
	}
	r.reidentify.Store(&instead)
	r.cluster.FailNextAfterChange("Machine.Remove", fakecontrol.OutcomeUnknown("the leader changed"), 1)
	second := replica(1)
	r.create(second)
	r.until("it is ready or failed", func() bool {
		return is(r.status(second), corev1.PodReady) || r.status(second).Phase == corev1.PodFailed
	})
	if got := r.status(second); got.Phase == corev1.PodFailed {
		t.Errorf("the pod is Failed for good: %s: %s", got.Reason, got.Message)
	}
}

// A pod that is deleted while its machine is still its source.
func TestForkDeletedBeforeItHasAnIdentity(t *testing.T) {
	r := newRig(t, fakecontrol.PointsReadyAtOnce())
	hook := func(pod *corev1.Pod) {
		pod.Spec.Containers[0].Lifecycle = &corev1.Lifecycle{PreStop: hookBy("deregister")}
	}
	var ran atomic.Pointer[string]
	r.cluster.OnExec(func(_ context.Context, command fakecontrol.Command) (fakecontrol.Ran, error) {
		if command.Args[0] == "deregister" {
			ran.Store(&command.Machine)
		}
		return fakecontrol.Ran{}, nil
	})
	first := r.pointOf(hook)
	r.unformed()
	second := replica(1, hook)
	r.create(second)
	r.until("the fork runs", func() bool {
		return len(r.machines()) == 2 && r.machineOf(second).GetPhase() == modelpb.Phase_PHASE_RUNNING
	})
	fork := r.machineOf(second).GetId()
	time.Sleep(200 * time.Millisecond)
	_ = r.DeletePod(t.Context(), second)
	r.until("it is asked to stop", func() bool { return len(r.cluster.Calls("Machine.Stop")) > 0 })
	if got := ran.Load(); got != nil && *got == fork {
		t.Errorf("the preStop hook ran in the fork of %s, which was never the pod", first.Name)
	}
	if stop := r.cluster.Calls("Machine.Stop")[0].Request.(*machinepb.StopRequest); !stop.GetForce() {
		t.Errorf("the application got %d ms to shut down as its source", stop.GetGrace())
	}
}

// kubectl exec, logs and port-forward reach a fork before it is the pod.
func TestForkExecBeforeItHasAnIdentity(t *testing.T) {
	r := newRig(t, fakecontrol.PointsReadyAtOnce())
	first := r.pointOf()
	r.unformed()
	second := replica(1)
	r.create(second)
	r.until("the fork runs", func() bool {
		return len(r.machines()) == 2 && r.machineOf(second).GetPhase() == modelpb.Phase_PHASE_RUNNING
	})
	time.Sleep(100 * time.Millisecond)
	if id := r.container(second).ContainerID; id != "" {
		t.Fatalf("the status names %s", id)
	}
	id, err := r.Machine("default", second.Name)
	if err == nil {
		t.Errorf("the pod %s is reached at the machine %s", second.Name, id)
	}
	if logs, err := r.GetContainerLogs(t.Context(), "default", second.Name, "main", api.ContainerLogOpts{}); err == nil {
		_ = logs.Close()
		t.Errorf("its logs are served, from the memory of %s", first.Name)
	}
}

// The first replica never gets ready and is deleted. Nobody tells those that wait for it.
func TestForkFirstReplicaDeletedWhileOthersWait(t *testing.T) {
	r := newRig(t, fakecontrol.PointsReadyAtOnce())
	ask := r.commands("ready")
	ask.codes["ready"].Store(1)
	probe := func(p *corev1.Pod) { p.Spec.Containers[0].ReadinessProbe = probeBy("ready") }
	first, second, third := replica(0, probe), replica(1, probe), replica(2, probe)
	for _, pod := range []*corev1.Pod{first, second, third} {
		r.create(pod)
	}
	r.until("the others wait", func() bool {
		return len(r.machines()) == 1 && strings.Contains(waitingMessage(r.status(second)), "waiting for") && strings.Contains(waitingMessage(r.status(third)), "waiting for")
	})
	ask.codes["ready"].Store(0) // whoever starts now would be ready at once
	r.gone(first)
	_ = r.DeletePod(t.Context(), first)
	began := time.Now()
	r.ready(second)
	r.ready(third)
	if took := time.Since(began); took > 5*time.Second {
		t.Errorf("the others were ready %v after the first replica was gone", took)
	}
}

// ForksChanged comes while a step runs that follows one that failed.
func TestForkWakeUpThatIsLost(t *testing.T) {
	for name, failures := range map[string]int{"no step failed before": 0, "a step failed before": 1} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t) // the point stays unready until the test says so
			first := replica(0)
			r.scale(first)
			r.until("it is captured", func() bool { return len(r.points()) == 1 })
			second := replica(1)
			var came atomic.Bool
			p := r.Provider
			p.mu.Lock()
			notify := p.notify
			p.notify = func(pod *corev1.Pod) {
				notify(pod)
				if pod.UID == second.UID && strings.Contains(waitingMessage(pod.Status), "waiting for ready-point") && !came.Swap(true) {
					// It becomes ready just now, and the Scaler says so before the step is over: the step is held up
					// here for a moment, as by a slow API server or a busy host.
					r.cluster.AdvancePoint(r.points()[0].GetId())
					time.Sleep(500 * time.Millisecond)
				}
			}
			p.mu.Unlock()
			if failures > 0 {
				r.failFirstStep(second)
			}
			r.create(second)
			r.until("the point got ready", came.Load)
			for end := time.Now().Add(8 * time.Second); time.Now().Before(end) && !is(r.status(second), corev1.PodReady); {
				time.Sleep(20 * time.Millisecond)
			}
			if !is(r.status(second), corev1.PodReady) {
				t.Errorf("8 s after its point is ready the pod still says %q", waitingMessage(r.status(second)))
			}
		})
	}
}

// failFirstStep fails the look for the machine of a pod once.
func (r *rig) failFirstStep(pod *corev1.Pod) {
	var left atomic.Int32
	left.Store(1)
	r.cluster.Override("Machine.List", func(ctx context.Context, request proto.Message) (proto.Message, error) {
		asked := request.(*machinepb.ListRequest)
		if asked.GetMatching().GetLabels()[state.LabelPodUID] == string(pod.UID) {
			if left.Add(-1) >= 0 {
				return nil, fakecontrol.OutcomeUnknown("the leader changed")
			}
			r.cluster.Override("Machine.List", nil)
			return &machinepb.ListAnswer{}, nil
		}
		return nil, fakecontrol.OutcomeUnknown("the leader changed")
	})
}

// began has a Scaler think that it was started long ago, which is what makes it remove points.
func startedLongAgo(s *forkscale.Scaler) {
	field := reflect.ValueOf(s).Elem().FieldByName("began")
	*(*time.Time)(unsafe.Pointer(field.UnsafeAddr())) = time.Now().Add(-time.Hour)
}

// One vxlet for each architecture, of one vxlet cluster: see TestTwoNodes. A ConfigMap changes, and the node
// that has the pods captures a new point. The other node's Scaler never heard of the new inputs.
func TestForkTwoNodesAndTheirPoints(t *testing.T) {
	r := newRig(t, fakecontrol.PointsReadyAtOnce())
	config := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "settings", UID: "cccc0000-0000-4000-8000-000000000001", ResourceVersion: "1"}, Data: map[string]string{"MODE": "a"}}
	_ = r.configMaps.Add(config)
	from := func(pod *corev1.Pod) {
		pod.Spec.Containers[0].EnvFrom = []corev1.EnvFromSource{{ConfigMapRef: &corev1.ConfigMapEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "settings"}}}}
	}
	r.pointOf(from)
	old := r.points()[0].GetId()

	empty := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	other := forkscale.New(t.Context(), forkscale.Config{
		Virtax: r.api, Cluster: "test", Node: "virtax-arm64", Pods: corev1listers.NewPodLister(empty), ReplicaSets: appsv1listers.NewReplicaSetLister(r.sets), Changed: func(types.UID) {},
	})
	startedLongAgo(other)
	go func() { _ = other.Run(t.Context()) }()
	time.Sleep(500 * time.Millisecond)
	if len(r.points()) != 1 {
		t.Fatal("the other node removed the first point")
	}

	config = config.DeepCopy()
	config.ResourceVersion, config.Data["MODE"] = "2", "b"
	_ = r.configMaps.Update(config)
	r.scale(replica(1, from)) // cold, and captured
	r.until("the new inputs were captured", func() bool { return len(r.cluster.Calls("Machine.Capture")) >= 2 })
	time.Sleep(2 * time.Second)
	points := r.points()
	if !slices.ContainsFunc(points, func(p *modelpb.Point) bool { return p.GetId() != old }) {
		t.Errorf("the point of the new inputs was removed (%d removals, %d captures); left is only the old one",
			len(r.cluster.Calls("Point.Remove")), len(r.cluster.Calls("Machine.Capture")))
	}
}

// The claim is seen as bound before its volume is seen.
func TestForkVolumeSeenAfterItsClaim(t *testing.T) {
	r := newRig(t)
	pod := podOf("db", func(pod *corev1.Pod) {
		pod.Spec.Volumes = append(pod.Spec.Volumes, corev1.Volume{Name: "data", VolumeSource: corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data"}}})
		pod.Spec.Containers[0].VolumeMounts = append(pod.Spec.Containers[0].VolumeMounts, corev1.VolumeMount{Name: "data", MountPath: "/data"})
	})
	r.create(pod)
	time.Sleep(6500 * time.Millisecond) // 0.2 + 0.4 + … + 3.2 s: the next try is 6.4 s after this
	made, err := r.api.Disk.Create(t.Context(), &diskpb.CreateRequest{Size: 64 << 20, Described: &modelpb.Described{Labels: &modelpb.Labels{Labels: state.ForCluster("test", state.RoleVolume)}}})
	if err != nil {
		t.Fatal(err)
	}
	claim := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "data", UID: "dddd0000-0000-4000-8000-000000000001"},
		Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: "pv"}, Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	}
	_ = r.claims.Add(claim)
	r.ClaimChanged(claim)
	time.Sleep(50 * time.Millisecond)
	_ = r.volumes.Add(&corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "pv"}, Spec: corev1.PersistentVolumeSpec{
		ClaimRef:               &corev1.ObjectReference{UID: claim.UID},
		PersistentVolumeSource: corev1.PersistentVolumeSource{CSI: &corev1.CSIPersistentVolumeSource{Driver: csi.DriverName, VolumeHandle: made.GetId()}},
	}})
	began := time.Now()
	for time.Since(began) < 20*time.Second && !is(r.status(pod), corev1.PodReady) {
		time.Sleep(10 * time.Millisecond)
	}
	if took := time.Since(began); took > 2*time.Second {
		t.Errorf("the pod was ready %v after all was there for it", took.Round(100*time.Millisecond))
	}
}

// The first replica was restarted once by its liveness probe before it was ready. It is never captured.
func TestForkCapturedAfterARestart(t *testing.T) {
	r := newRig(t, fakecontrol.PointsReadyAtOnce())
	ask := r.commands("live", "ready")
	ask.codes["live"].Store(1)
	ask.codes["ready"].Store(1)
	first := replica(0, func(p *corev1.Pod) {
		p.Spec.TerminationGracePeriodSeconds = proto.Int64(1)
		p.Spec.Containers[0].LivenessProbe, p.Spec.Containers[0].ReadinessProbe = probeBy("live"), probeBy("ready")
	})
	r.create(first)
	r.happened("Normal Killing")
	ask.codes["live"].Store(0)
	ask.codes["ready"].Store(0)
	r.ready(first)
	for range 30 {
		r.Wake()
		time.Sleep(100 * time.Millisecond)
	}
	if n := len(r.points()); n == 0 {
		t.Error("ready for 3 s, looked at 30 times, and not captured")
	}
}

// A call that is not answered holds up the deletion of the pod.
func TestForkDeletedWhileACallHangs(t *testing.T) {
	r := newRig(t, fakecontrol.PointsReadyAtOnce())
	r.pointOf()
	r.formTime = 500 * time.Millisecond
	r.cluster.Override("Inside.Environment", func(ctx context.Context, _ proto.Message) (proto.Message, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	})
	second := replica(1)
	r.create(second)
	r.until("it is asked", func() bool { return len(r.cluster.Calls("Inside.Environment")) > 0 })
	second.DeletionGracePeriodSeconds = proto.Int64(0)
	_ = r.DeletePod(t.Context(), second)
	time.Sleep(8 * time.Second)
	if len(r.cluster.Calls("Machine.Stop")) == 0 {
		t.Error("8 s after a deletion with no grace, 7.5 s after the time to form was over, nothing was asked of the machine")
	}
}

// The controller is killed again and again while a Deployment grows.
func TestForkKilledAgainAndAgain(t *testing.T) {
	r := newRig(t, fakecontrol.PointsReadyAtOnce())
	r.pointOf()
	r.cluster.Latency(fakecontrol.AllMethods, 3*time.Millisecond)
	var pods []*corev1.Pod
	for n := range 8 {
		pods = append(pods, replica(n+1))
	}
	for _, pod := range pods {
		r.create(pod)
	}
	for n := range 14 {
		time.Sleep(time.Duration(7+n*6) * time.Millisecond)
		r.restart()
		for _, pod := range pods {
			r.take(pod, false)
		}
	}
	for _, pod := range pods {
		r.ready(pod)
	}
	r.forked(pods...)
	time.Sleep(300 * time.Millisecond)
	if m, d, s := r.left(); m != 9 || d != 9 || s != 9 {
		t.Errorf("%d machines, %d disks, %d stores of 9 pods", m, d, s)
	}
	for _, one := range r.told {
		if one.Status.Phase == corev1.PodFailed {
			t.Errorf("%s was told to be Failed: %+v", one.Name, one.Status.ContainerStatuses[0].State)
		}
	}
}

// How many calls a fork costs, and how long fifty take when each call takes 10 ms.
func TestForkCalls(t *testing.T) {
	const n = 50
	r := newRig(t, fakecontrol.PointsReadyAtOnce())
	r.pointOf()
	time.Sleep(300 * time.Millisecond)
	r.cluster.Latency(fakecontrol.AllMethods, 10*time.Millisecond)
	before := len(r.cluster.Calls())
	var pods []*corev1.Pod
	for i := range n {
		pods = append(pods, replica(i+1))
	}
	began := time.Now()
	r.scale(pods...)
	took := time.Since(began)
	count := map[string]int{}
	// AwaitRun is left out: it lasts as long as the pod, and nothing waits for it.
	calls := slices.DeleteFunc(slices.Clone(r.cluster.Calls()[before:]), func(call fakecontrol.Call) bool {
		return call.Method == "Inside.Call" && strings.HasSuffix(fmt.Sprint(callOf(call.Request)), "/AwaitRun")
	})
	for _, call := range calls {
		name := call.Method
		if name == "Inside.Call" {
			name += " " + fmt.Sprint(callOf(call.Request))
		}
		count[name]++
	}
	t.Logf("%d forks ready after %v with %d calls, %.1f for each", r.forked(pods...), took, len(calls), float64(len(calls))/n)
	if each := float64(len(calls)) / n; each > 13 {
		t.Errorf("a fork takes %.1f calls, and took 12.1 on 23 Dec 2026", each)
	}
	for _, name := range slices.Sorted(maps.Keys(count)) {
		t.Logf("%6d  %5.2f  %s", count[name], float64(count[name])/n, name)
	}
}

func callOf(request proto.Message) string {
	start := request.ProtoReflect().Descriptor().Fields().ByName("start")
	if start == nil {
		return ""
	}
	message := request.ProtoReflect().Get(start).Message()
	return message.Get(message.Descriptor().Fields().ByName("method")).String()
}

// The on-fork command failed, and the machine could not be stopped at once. The command must not run a second
// time in the same machine, or the pod passes for formed when that one works.
func TestForkOnForkRunsTwiceInOneMachine(t *testing.T) {
	r := newRig(t, fakecontrol.PointsReadyAtOnce())
	r.pointOf()
	var tries atomic.Int32
	instead := func(to *agentv1.Identity) (*agentv1.Reidentified, error) {
		if to.GetForkedFrom() == "" || tries.Add(1) > 1 {
			return nil, nil
		}
		return &agentv1.Reidentified{OnForkExit: 1}, nil
	}
	r.reidentify.Store(&instead)
	r.cluster.FailNext("Machine.Stop", fakecontrol.OutcomeUnknown("the leader changed"), 1)
	second := replica(1)
	r.scale(second)
	if n := len(r.forkCreates()); n == 1 {
		t.Errorf("the pod is Ready in the machine whose on-fork command failed (asked %d times in it)", tries.Load())
	}
}

// A fork has its identity, and the status that says so never reaches Kubernetes before the controller is killed.
func TestForkStatusLostThenKilled(t *testing.T) {
	r := newRig(t, fakecontrol.PointsReadyAtOnce())
	r.pointOf()
	second := replica(1)
	r.scale(second)
	machine := r.machineOf(second).GetId()
	bare := second.DeepCopy()
	_ = r.kube.Tracker().Update(corev1.SchemeGroupVersion.WithResource("pods"), bare, bare.Namespace)
	_ = r.pods.Update(bare)
	r.mu.Lock()
	r.told = nil
	r.mu.Unlock()
	r.restart()
	r.take(bare, false)
	r.ready(second)
	if r.forked(second) != 1 || r.machineOf(second).GetId() != machine {
		t.Error("the pod is in another machine")
	}
}
