package provider

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/internal/forkscale"
	"github.com/Manuel-dev01/vxlet/internal/state"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	pointpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/point"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

// kernelTakes is what a guest's kernel has of the memory for itself.
const kernelTakes = 30 << 20

// sized is what an agent says of its guest, with the memory that the test says.
func (g inGuest) sized(ctx context.Context, r *agentv1.StatsRequest) (*agentv1.PodStats, error) {
	if g.r.hangs.Load() {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	stats, err := g.Machine.Stats(ctx, r)
	if err != nil {
		return nil, err
	}
	if says := g.r.guestMemory.Load(); says != 0 {
		stats.MemoryWorkingSetBytes, stats.MemoryAvailableBytes = 100<<20, says-100<<20
	}
	return stats, nil
}

func amounts(cpu, memory string) corev1.ResourceList {
	return corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu), corev1.ResourceMemory: resource.MustParse(memory)}
}

// limited gives the main container these limits, which can be raised without a restart.
func limited(cpu, memory string) func(*corev1.Pod) {
	return func(p *corev1.Pod) {
		p.Spec.Containers[0].Resources = corev1.ResourceRequirements{Limits: amounts(cpu, memory), Requests: amounts(cpu, memory)}
		p.Spec.Containers[0].ResizePolicy = []corev1.ContainerResizePolicy{
			{ResourceName: corev1.ResourceCPU, RestartPolicy: corev1.NotRequired}, {ResourceName: corev1.ResourceMemory, RestartPolicy: corev1.NotRequired}}
	}
}

// change is kubectl patch, and virtual-kubelet's answer to it.
func (r *rig) change(pod *corev1.Pod, change func(*corev1.Pod)) {
	r.t.Helper()
	now, err := r.kube.CoreV1().Pods(pod.Namespace).Get(r.t.Context(), pod.Name, metav1.GetOptions{})
	if err != nil {
		r.t.Fatal(err)
	}
	change(now)
	now.Generation++
	if now, err = r.kube.CoreV1().Pods(pod.Namespace).Update(r.t.Context(), now, metav1.UpdateOptions{}); err != nil {
		r.t.Fatal(err)
	}
	_ = r.pods.Update(now)
	if err := r.UpdatePod(r.t.Context(), now); err != nil {
		r.t.Fatal(err)
	}
}

func conditionOf(status corev1.PodStatus, kind corev1.PodConditionType) corev1.PodCondition {
	for _, c := range status.Conditions {
		if c.Type == kind {
			return c
		}
	}
	return corev1.PodCondition{}
}

// has checks the machine's size, and what the pod's status says of the main container.
func (r *rig) has(pod *corev1.Pod, cpus uint32, memory uint64, cpu, limit string) {
	r.t.Helper()
	shape := r.machineOf(pod).GetShape()
	if shape.GetCpus() != cpus || shape.GetMemory() != memory<<20 {
		r.t.Errorf("the machine has %s, want %s", size(shape.GetCpus(), shape.GetMemory()), size(cpus, memory<<20))
	}
	want, is := amounts(cpu, limit), r.container(pod)
	if is.Resources == nil || !is.Resources.Limits.Cpu().Equal(*want.Cpu()) || !is.Resources.Limits.Memory().Equal(*want.Memory()) ||
		!is.AllocatedResources.Memory().Equal(*want.Memory()) {
		r.t.Errorf("the status has %+v and allocated %v, want %s and %s", is.Resources, is.AllocatedResources, cpu, limit)
	}
	if is.RestartCount != 0 {
		r.t.Error("the container was started again")
	}
}

func (r *rig) resizes() int { return len(r.cluster.Calls("Machine.Resize")) }

// noResize waits until the pod's status has no word of a change of its size.
func (r *rig) noResize(pod *corev1.Pod, limit string) {
	r.t.Helper()
	r.until("the resize is over", func() bool {
		status := r.status(pod)
		has := r.container(pod).Resources
		return has != nil && has.Limits.Memory().Cmp(resource.MustParse(limit)) == 0 &&
			conditionOf(status, corev1.PodResizePending).Type == "" && conditionOf(status, corev1.PodResizeInProgress).Type == ""
	})
}

func (r *rig) pending(pod *corev1.Pod, reason, message string) {
	r.t.Helper()
	r.until("the resize is "+reason, func() bool {
		c := conditionOf(r.status(pod), corev1.PodResizePending)
		return c.Status == corev1.ConditionTrue && c.Reason == reason && strings.Contains(c.Message, message)
	})
}

// pinned says that there is a point, and that its capture is over: the pin is the last step of it.
func (r *rig) pinned() bool {
	points := r.points()
	return len(points) == 1 && points[0].GetPinned() != nil
}

func TestResize(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	r.guestMemory.Store(1<<30 - kernelTakes)
	pod := podOf("web", limited("1", "1Gi"))
	r.create(pod)
	r.ready(pod)
	r.has(pod, 1, 1024, "1", "1Gi")

	r.change(pod, limited("2", "1500Mi"))
	r.until("it is under way", func() bool { return is(r.status(pod), corev1.PodResizeInProgress) })
	status := r.container(pod)
	if status.Resources.Limits.Memory().Cmp(resource.MustParse("1Gi")) != 0 || status.AllocatedResources.Memory().Cmp(resource.MustParse("1500Mi")) != 0 {
		t.Errorf("while it is under way the status has %v and allocated %v", status.Resources, status.AllocatedResources)
	}
	if !is(r.status(pod), corev1.PodReady) {
		t.Error("the pod is not ready while it grows")
	}
	time.Sleep(2 * growPoll)
	if !is(r.status(pod), corev1.PodResizeInProgress) {
		t.Error("the resize is over, and the guest does not see the memory yet")
	}
	r.guestMemory.Store(1536<<20 - kernelTakes)
	r.noResize(pod, "1500Mi")
	r.has(pod, 2, 1536, "2", "1500Mi") // in steps of 128 MiB

	// Nothing the machine would have to change for.
	r.change(pod, limited("1500m", "1510Mi"))
	r.noResize(pod, "1510Mi")
	r.has(pod, 2, 1536, "1500m", "1510Mi")
	if n := r.resizes(); n != 1 {
		t.Errorf("the machine was resized %d times", n)
	}
	if !is(r.status(pod), corev1.PodReady) {
		t.Error("the pod is not ready")
	}
}

func TestResizeThatCannotBe(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name    string
		to      func(*corev1.Pod)
		message string
	}{
		{"less memory", limited("1", "512Mi"), "cannot get smaller: it has 1 CPUs and 1024 MiB, and would need 1 CPUs and 512 MiB"},
		{"more processors with less memory", limited("2", "512Mi"), "cannot get smaller"},
		{"more than there is room for in it", limited("1", "3Gi"), "can grow to 2 CPUs and 2048 MiB"},
		{"too many processors", limited("3", "1Gi"), "can grow to 2 CPUs"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			r := newRig(t)
			pod := podOf("web", limited("1", "1Gi"))
			r.create(pod)
			r.ready(pod)
			r.change(pod, test.to)
			r.pending(pod, corev1.PodReasonInfeasible, test.message)
			r.has(pod, 1, 1024, "1", "1Gi")

			r.restart()
			r.mu.Lock()
			r.told = nil // so that only what the new controller says counts
			r.mu.Unlock()
			r.ready(pod)
			r.pending(pod, corev1.PodReasonInfeasible, test.message)
			r.has(pod, 1, 1024, "1", "1Gi")
			if n := r.resizes(); n != 0 {
				t.Errorf("the cluster was asked %d times", n)
			}

			r.change(pod, limited("1", "1Gi"))
			r.noResize(pod, "1Gi")
			r.change(pod, limited("1", "1152Mi"))
			r.noResize(pod, "1152Mi")
			r.has(pod, 1, 1152, "1", "1152Mi")
		})
	}
}

// What the cluster refuses for good is asked for once, and what it has no room for once in a while.
func TestResizeRefused(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		err    error
		reason string
	}{
		{&client.Failure{Class: client.Invalid, Message: "too much", Detail: &modelpb.OverMost{}}, corev1.PodReasonInfeasible},
		{&client.Failure{Class: client.Invalid, Message: "too much", Detail: &modelpb.NotAStep{}}, corev1.PodReasonInfeasible},
		{fakecontrol.NoRoom("w-1 has too much on it"), corev1.PodReasonDeferred},
	} {
		t.Run(test.reason, func(t *testing.T) {
			t.Parallel()
			r := newRig(t)
			pod := podOf("web", limited("1", "1Gi"))
			r.create(pod)
			r.ready(pod)
			r.cluster.FailNext("Machine.Resize", test.err, 100)
			r.change(pod, limited("2", "2Gi"))
			r.pending(pod, test.reason, "too much")
			for range 10 {
				r.Wake()
				time.Sleep(20 * time.Millisecond)
			}
			if n := r.resizes(); n != 1 {
				t.Errorf("the cluster was asked %d times", n)
			}
			r.has(pod, 1, 1024, "1", "1Gi")

			r.change(pod, limited("1", "2Gi")) // it is another request, and is made at once
			r.until("the cluster is asked again", func() bool { return r.resizes() == 2 })
			r.pending(pod, test.reason, "too much")
		})
	}
}

// The status says why the pod does not have what it asks for now, also when it asked for the same a moment ago.
func TestResizeAskedForAgain(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	pod := podOf("web", limited("1", "1Gi"))
	r.create(pod)
	r.ready(pod)
	r.cluster.FailNext("Machine.Resize", fakecontrol.NoRoom("w-1 has too much on it"), 100)
	for _, between := range []struct {
		to   func(*corev1.Pod)
		seen func()
	}{
		{limited("1", "512Mi"), func() { r.pending(pod, corev1.PodReasonInfeasible, "smaller") }},
		{limited("1", "1Gi"), func() { r.noResize(pod, "1Gi") }},
	} {
		r.change(pod, limited("1", "2Gi"))
		r.pending(pod, corev1.PodReasonDeferred, "too much")
		r.change(pod, between.to)
		between.seen()
		r.change(pod, limited("1", "2Gi"))
		r.pending(pod, corev1.PodReasonDeferred, "too much")
	}
}

// An answer that was lost, and a cluster that is busy, are both asked again.
func TestResizeAgain(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	pod := podOf("web", limited("1", "1Gi"))
	r.create(pod)
	r.ready(pod)
	r.cluster.FailNextAfterChange("Machine.Resize", fakecontrol.OutcomeUnknown("the answer was lost"), 1)
	r.change(pod, limited("1", "1280Mi"))
	r.noResize(pod, "1280Mi")
	r.has(pod, 1, 1280, "1", "1280Mi")
	if n := r.resizes(); n != 1 {
		t.Errorf("the cluster was asked %d times", n)
	}
	r.cluster.FailNext("Machine.Resize", client.FromError((&client.Failure{Class: client.Conflict, Message: "it moves", Detail: &modelpb.WrongPhase{}}).GRPCStatus().Err()), 1)
	r.change(pod, limited("1", "1536Mi"))
	r.pending(pod, corev1.PodReasonDeferred, "it moves")
	r.noResize(pod, "1536Mi")
	r.has(pod, 1, 1536, "1", "1536Mi")
}

// A controller that ended between the change and its word of it.
func TestResizeOverARestart(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	r.guestMemory.Store(1<<30 - kernelTakes)
	pod := podOf("web", limited("1", "1Gi"))
	r.create(pod)
	r.ready(pod)
	r.change(pod, limited("2", "2Gi"))
	r.until("it is under way", func() bool { return is(r.status(pod), corev1.PodResizeInProgress) })
	r.restart()
	r.until("the pod is taken up", func() bool { _, err := r.Machine("default", "web"); return err == nil })
	r.noResize(pod, "2Gi")
	r.has(pod, 2, 2048, "2", "2Gi")
	if n := r.resizes(); n != 1 {
		t.Errorf("the machine was resized %d times", n)
	}
}

// The machine grows again before the guest has seen the first part of it. It is over once the guest has both.
func TestResizeWhileItGrows(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	r.guestMemory.Store(1<<30 - kernelTakes)
	pod := podOf("web", limited("1", "1Gi"))
	r.create(pod)
	r.ready(pod)
	r.change(pod, limited("1", "1536Mi"))
	r.until("it is under way", func() bool { return is(r.status(pod), corev1.PodResizeInProgress) })
	r.change(pod, limited("1", "2Gi"))
	r.until("it grows again", func() bool { return r.resizes() == 2 })
	r.guestMemory.Store(1536<<20 - kernelTakes)
	time.Sleep(3 * growPoll)
	if !is(r.status(pod), corev1.PodResizeInProgress) {
		t.Error("the resize is over, and the guest has only the first part")
	}
	r.guestMemory.Store(2<<30 - kernelTakes)
	r.noResize(pod, "2Gi")
	r.has(pod, 1, 2048, "1", "2Gi")
}

// A machine that is being moved is left alone until it is there.
func TestResizeWhileMoved(t *testing.T) {
	t.Parallel()
	r := newRig(t, fakecontrol.Workers("worker-1", "worker-2"))
	pod := podOf("web", limited("1", "1Gi"))
	r.create(pod)
	r.ready(pod)
	r.cluster.HoldMoves(fakecontrol.MoveCopies)
	r.asks("web", "worker-2")
	r.until("it moves", func() bool { return r.machines()[0].GetMoving() == "worker-2" })
	r.change(pod, limited("1", "2Gi"))
	r.pending(pod, corev1.PodReasonDeferred, "is being moved")
	if n := r.resizes(); n != 0 {
		t.Errorf("the cluster was asked %d times", n)
	}
	r.cluster.HoldMoves(fakecontrol.MoveGoes)
	r.noResize(pod, "2Gi")
	r.has(pod, 1, 2048, "1", "2Gi")
}

func TestResizeWhileStopped(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	ask := r.commands("live")
	pod := podOf("web", limited("1", "1Gi"), func(p *corev1.Pod) { p.Spec.Containers[0].LivenessProbe = probeBy("live") })
	r.create(pod)
	r.ready(pod)
	r.cluster.FailNext("Machine.Start", fakecontrol.NoLeader(), 4) // so that it stays stopped for a while
	ask.codes["live"].Store(1)
	r.until("it is stopped", func() bool { return r.machineOf(pod).GetPhase() == modelpb.Phase_PHASE_STOPPED })
	ask.codes["live"].Store(0)
	r.change(pod, limited("1", "2Gi"))
	r.pending(pod, corev1.PodReasonDeferred, "does not run")
	r.noResize(pod, "2Gi")
	if got := r.machineOf(pod).GetShape().GetMemory(); got != 2<<30 {
		t.Errorf("the machine has %d", got)
	}
}

// A pod that sleeps gets its new size once it is awake, and is not woken for it.
func TestResizeWhileAsleep(t *testing.T) {
	n := newNap(t)
	pod := sleepy("web", limited("1", "1Gi"))
	n.deploy(pod)
	n.sleeps(pod)
	n.until("the table leads to the relay", n.leadsToRelay)
	n.change(pod, limited("1", "2Gi"))
	n.pending(pod, corev1.PodReasonDeferred, "sleeps")
	time.Sleep(2 * window)
	n.has(pod, 1, 1024, "1", "1Gi")
	if got := n.phases()[0]; got != modelpb.Phase_PHASE_HIBERNATED || n.resizes() != 0 {
		t.Errorf("the machine is %s, and the cluster was asked %d times", got, n.resizes())
	}
	if _, err := visit(n.endpoint(), "hello"); err != nil {
		t.Fatal(err)
	}
	n.noResize(pod, "2Gi")
	n.has(pod, 1, 2048, "1", "2Gi")
}

// A machine whose guest is still taking in more memory does not go to sleep.
func TestNoSleepWhileItGrows(t *testing.T) {
	t.Parallel()
	w := &worker{}
	machine := &clusterpb.Placed{Phase: modelpb.Phase_PHASE_RUNNING, Wanted: modelpb.Phase_PHASE_RUNNING}
	for _, test := range []struct {
		growing *Waiting
		may     bool
	}{{nil, true}, {&Waiting{}, false}, {&Waiting{Reason: corev1.PodReasonError}, true}} {
		w.sizing.growing = test.growing
		if got := w.settledDown(machine); got != test.may {
			t.Errorf("%+v: %v", test.growing, got)
		}
	}
}

func TestResizeWithOthers(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	s := r.plays("migrate", "proxy", "log")
	limit := func(name, memory string) func(*corev1.Pod) {
		return func(p *corev1.Pod) {
			containerNamed(p, name).Resources = corev1.ResourceRequirements{Limits: amounts("1", memory), Requests: amounts("1", memory)}
		}
	}
	pod := podOf("web", withOthers, limited("1", "1Gi"), limit("log", "512Mi"), limit("proxy", "512Mi"))
	r.create(pod)
	s.begin("migrate")
	s.end("migrate", 0, true)
	s.begin("proxy", "", "log")
	r.ready(pod)
	before := r.machineOf(pod).GetShape()
	r.change(pod, limited("1", "2Gi"))
	r.noResize(pod, "2Gi")
	r.has(pod, before.GetCpus(), before.GetMemory()>>20+1024, "1", "2Gi")
	for _, name := range []string{"proxy", "log"} {
		if one := statusOf(new(r.status(pod)), name); one.Resources == nil || one.Resources.Limits.Memory().Cmp(resource.MustParse("512Mi")) != 0 {
			t.Errorf("%s has %v", name, one.Resources)
		}
	}
	r.change(pod, limit("log", "1Gi"))
	r.pending(pod, corev1.PodReasonInfeasible, "the limits of the container log cannot change")
	if n := r.resizes(); n != 1 {
		t.Errorf("the machine was resized %d times", n)
	}
}

// A replica that has another size than its template says is nothing for others to start from.
func TestResizedReplicaIsNoSource(t *testing.T) {
	t.Parallel()
	r := newRig(t, fakecontrol.PointsReadyAtOnce())
	// The container knows its limit, so a resized replica also looks as if it had started with something else.
	knows := func(p *corev1.Pod) {
		p.Spec.Containers[0].Env = []corev1.EnvVar{{Name: "LIMIT", ValueFrom: &corev1.EnvVarSource{ResourceFieldRef: &corev1.ResourceFieldSelector{Resource: "limits.memory"}}}}
	}
	first, second := replica(0, limited("1", "1Gi"), knows), replica(1, limited("1", "1Gi"), knows)
	r.scale(first)
	r.until("there is a point", func() bool { all := r.points(); return len(all) == 1 && all[0].GetReady() })
	fits := func(after string) {
		t.Helper()
		told, err := r.Forks.Points(t.Context())
		if err != nil || len(told) != 1 || told[0].State == string(forkscale.StateInvalid) {
			t.Errorf("after %s the point is %+v, %v, and it still fits the template", after, told, err)
		}
	}
	r.change(first, limited("1", "512Mi"))
	r.pending(first, corev1.PodReasonInfeasible, "smaller")
	fits("a refusal")
	r.change(first, limited("1", "2Gi"))
	r.noResize(first, "2Gi")
	fits("a resize")
	if got := r.machineOf(first).GetLabels()[state.LabelInputsHash]; got != resizedInputs {
		t.Errorf("the machine has the inputs %q", got)
	}
	if _, err := r.api.Point.Remove(t.Context(), &pointpb.RemoveRequest{Point: r.points()[0].GetId()}); err != nil {
		t.Fatal(err)
	}
	r.restart() // so that nothing is known of the point
	r.until("the pod is taken up", func() bool { _, err := r.Machine("default", first.Name); return err == nil })
	r.create(second)
	r.ready(second)
	r.until("there is another point", func() bool { all := r.points(); return len(all) == 1 && all[0].GetReady() })
	if got := r.points()[0]; got.GetShape().GetMemory() != 1<<30 || got.GetLabels()[state.LabelPod] != second.Name {
		t.Errorf("the point has %d and is of %s", got.GetShape().GetMemory(), got.GetLabels()[state.LabelPod])
	}
	r.has(second, 1, 1024, "1", "1Gi")
}

// A replica that is resized while it is captured is captured with the size that the others are to have.
func TestResizeWhileCaptured(t *testing.T) {
	t.Parallel()
	r := newRig(t, fakecontrol.PointsReadyAtOnce())
	r.cluster.Latency("Machine.Capture", 500*time.Millisecond)
	first, second := replica(0, limited("1", "1Gi")), replica(1, limited("1", "1Gi"))
	r.scale(first)
	r.until("it is being captured", func() bool { return len(r.cluster.Calls("Machine.Capture")) == 1 })
	r.change(first, limited("1", "2Gi"))
	r.pending(first, corev1.PodReasonDeferred, "captured")
	r.noResize(first, "2Gi")
	r.has(first, 1, 2048, "1", "2Gi")
	r.scale(second)
	if r.forked(second) != 1 {
		t.Error("the second replica was not forked")
	}
	r.has(second, 1, 1024, "1", "1Gi")
	if has := r.machineOf(first).GetLabels(); has[state.LabelInputsHash] != resizedInputs || has[forkscale.LabelCaptures] != "1" {
		t.Errorf("the machine has the labels %v", has)
	}
}

// The others wait for the first replica to be captured. Once it is resized that will not be, and another goes first.
func TestResizeWhileOthersWait(t *testing.T) {
	t.Parallel()
	r := newRig(t, fakecontrol.PointsReadyAtOnce())
	var warm atomic.Bool
	r.cluster.OnExec(func(ctx context.Context, _ fakecontrol.Command) (fakecontrol.Ran, error) {
		if warm.CompareAndSwap(false, true) {
			<-ctx.Done()
		}
		return fakecontrol.Ran{}, nil
	})
	warmed := func(p *corev1.Pod) { p.Annotations[forkscale.AnnotationWarmup] = "warm" }
	first, second := replica(0, limited("1", "1Gi"), warmed), replica(1, limited("1", "1Gi"), warmed)
	r.scale(first)
	r.until("it warms up", warm.Load)
	r.create(second)
	r.until("the other waits", func() bool { return strings.Contains(waitingMessage(r.status(second)), "first replica") })
	r.change(first, limited("1", "2Gi"))
	r.noResize(first, "2Gi")
	r.ready(second)
	r.until("there is a point", r.pinned)
	if got := r.points()[0]; got.GetShape().GetMemory() != 1<<30 || got.GetLabels()[state.LabelPod] != second.Name {
		t.Errorf("the point has %d and is of %s", got.GetShape().GetMemory(), got.GetLabels()[state.LabelPod])
	}
}

// A resize that is taken back before the machine was marked for it leaves the pod one that others can start from.
func TestResizeTakenBack(t *testing.T) {
	t.Parallel()
	r := newRig(t, fakecontrol.PointsReadyAtOnce())
	r.cluster.Latency("Machine.Capture", 500*time.Millisecond)
	r.cluster.Latency("Point.Pin", 300*time.Millisecond)
	first := replica(0, limited("1", "1Gi"))
	r.scale(first)
	r.until("it is being captured", func() bool { return len(r.cluster.Calls("Machine.Capture")) == 1 })
	r.change(first, limited("1", "2Gi"))
	r.pending(first, corev1.PodReasonDeferred, "captured")
	r.change(first, limited("1", "1Gi"))
	r.noResize(first, "1Gi")
	r.until("there is a point", r.pinned)
	if _, err := r.api.Point.Remove(t.Context(), &pointpb.RemoveRequest{Point: r.points()[0].GetId()}); err != nil {
		t.Fatal(err)
	}
	r.until("there is another point", func() bool { r.Wake(); return r.pinned() })
	r.has(first, 1, 1024, "1", "1Gi")
}

func TestStatusWithoutResources(t *testing.T) {
	t.Parallel()
	with := func(limit string) corev1.PodStatus {
		one := corev1.ContainerStatus{Name: "main"}
		if limit != "" {
			one.Resources = &corev1.ResourceRequirements{Limits: amounts("1", limit)}
		}
		return corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{one}}
	}
	for _, test := range []struct {
		a, b string
		same bool
	}{{"1Gi", "1Gi", true}, {"1Gi", "1024Mi", true}, {"1Gi", "2Gi", false}, {"", "1Gi", true}, {"1Gi", "", true}} {
		if got := sameStatus(with(test.a), with(test.b)); got != test.same {
			t.Errorf("%q and %q: %v", test.a, test.b, got)
		}
	}
	for _, kind := range []corev1.PodConditionType{corev1.PodResizePending, corev1.PodResizeInProgress} {
		resizing := with("1Gi")
		resizing.Conditions = []corev1.PodCondition{{Type: kind, Status: corev1.ConditionTrue}}
		if sameStatus(resizing, with("1Gi")) {
			t.Errorf("a status that lost its %s is not noticed", kind)
		}
	}
}

func TestSizeFor(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name         string
		was, is      func(*corev1.Pod)
		cpus, memory uint64 // of the machine
		wantCPUs     uint32
		want         uint64
	}{
		{"nothing", limited("1", "1Gi"), limited("1", "1Gi"), 1, 1024, 1, 1024},
		{"more memory", limited("1", "1Gi"), limited("1", "1025Mi"), 1, 1024, 1, 1152},
		{"more of an odd size", limited("1", "300Mi"), limited("1", "600Mi"), 1, 300, 1, 684},
		{"within the last step", limited("1", "600Mi"), limited("1", "650Mi"), 1, 684, 1, 684},
		{"a little less, but no step", limited("1", "684Mi"), limited("1", "600Mi"), 1, 684, 1, 684},
		{"less", limited("1", "1Gi"), limited("1", "512Mi"), 1, 1024, 1, 512},
		{"part of a processor", limited("1", "1Gi"), limited("1100m", "1Gi"), 1, 1024, 2, 1024},
		{"a machine that got less than the limit", limited("1", "64Gi"), limited("2", "64Gi"), 1, 1024, 2, 1024},
	} {
		has := &modelpb.Shape{Cpus: uint32(test.cpus), Memory: test.memory << 20}
		cpus, memory := sizeFor(podOf("web", test.is), resourcesOf(podOf("web", test.was)), has)
		if cpus != test.wantCPUs || memory != test.want<<20 {
			t.Errorf("%s: %s, want %s", test.name, size(cpus, memory), size(test.wantCPUs, test.want<<20))
		}
	}
}

// The guest never sees the memory.
func TestGrownTooLate(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	r.guestMemory.Store(1<<30 - kernelTakes)
	pod := podOf("web", limited("1", "1Gi"))
	r.create(pod)
	r.ready(pod)
	machine := r.machineOf(pod)
	w := newWorker(r.Provider, pod)
	w.sizing = sizing{given: resourcesOf(pod), growing: &Waiting{}, had: 1<<30 - kernelTakes, more: 1 << 30, since: time.Now()}
	if after := w.grown(t.Context(), machine); after != growPoll || w.sizing.growing.Reason != "" {
		t.Errorf("at first %v and %+v", after, w.sizing.growing)
	}
	w.sizing.since = time.Now().Add(-growTime)
	if after := w.grown(t.Context(), machine); after != idle || w.sizing.growing.Reason != corev1.PodReasonError {
		t.Errorf("in the end %v and %+v", after, w.sizing.growing)
	}
	r.guestMemory.Store(2<<30 - kernelTakes - 20<<20)
	if w.grown(t.Context(), machine); w.sizing.growing != nil || w.sizing.seen == nil {
		t.Errorf("once it is there %+v", w.sizing.growing)
	}
}
