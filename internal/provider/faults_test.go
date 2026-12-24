package provider

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	corev1listers "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"

	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

func (r *rig) forced() (n int) {
	for _, c := range r.cluster.Calls("Machine.Stop") {
		if c.Request.(*machinepb.StopRequest).GetForce() {
			n++
		}
	}
	return n
}

// virtual-kubelet drops the deletion of a pod that its informer learns of from a list and not from a watch
// (DeletedFinalStateUnknown), so nobody calls DeletePod.
func TestDeletionNobodyTells(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	pod := podOf("job", func(p *corev1.Pod) { p.Spec.RestartPolicy = corev1.RestartPolicyNever })
	r.create(pod)
	r.ready(pod)
	r.cluster.EndCommand(r.machines()[0].Id, 0)
	r.until("it ended", func() bool { return r.status(pod).Phase == corev1.PodSucceeded })
	r.gone(pod)
	for range 10 {
		r.Resync()
		time.Sleep(200 * time.Millisecond)
	}
	if m, d, s := r.left(); m+d+s != 0 {
		t.Errorf("%d machines, %d disks, %d stores of a pod that is gone, after ten resyncs", m, d, s)
	}
}

func TestReadinessGate(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	pod := podOf("web", func(p *corev1.Pod) {
		p.Spec.ReadinessGates = []corev1.PodReadinessGate{{ConditionType: "example.com/lb"}}
	})
	r.create(pod)
	r.until("it runs", func() bool { return is(r.status(pod), corev1.ContainersReady) })
	now, _, _ := r.pods.GetByKey("default/web")
	seen := now.(*corev1.Pod).DeepCopy()
	seen.Status.Conditions = append(seen.Status.Conditions, corev1.PodCondition{Type: "example.com/lb", Status: corev1.ConditionTrue})
	_ = r.pods.Update(seen)
	_, _ = r.kube.CoreV1().Pods("default").UpdateStatus(t.Context(), seen, metav1.UpdateOptions{})
	_ = r.UpdatePod(t.Context(), seen)
	for range 5 {
		r.Resync()
		time.Sleep(100 * time.Millisecond)
	}
	if !is(r.status(pod), corev1.PodReady) {
		t.Error("not ready although its gate is open")
	}
}

// The node lifecycle controller writes Ready=False into the pods of a node that was silent for a while.
func TestReadyTakenAwayByAnother(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	pod := podOf("web")
	r.create(pod)
	r.ready(pod)
	now, _, _ := r.pods.GetByKey("default/web")
	seen := now.(*corev1.Pod).DeepCopy()
	for i := range seen.Status.Conditions {
		if seen.Status.Conditions[i].Type == corev1.PodReady {
			seen.Status.Conditions[i].Status = corev1.ConditionFalse
		}
	}
	_ = r.pods.Update(seen)
	_, _ = r.kube.CoreV1().Pods("default").UpdateStatus(t.Context(), seen, metav1.UpdateOptions{})
	r.Seen(seen)
	r.until("it is put right", func() bool {
		api, err := r.kube.CoreV1().Pods("default").Get(t.Context(), "web", metav1.GetOptions{})
		return err == nil && is(api.Status, corev1.PodReady)
	})
}

func TestStartWhoseAnswerIsLost(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	ask := r.commands("live")
	pod := podOf("web", func(p *corev1.Pod) {
		p.Spec.TerminationGracePeriodSeconds = proto.Int64(1)
		p.Spec.Containers[0].LivenessProbe = probeBy("live")
	})
	r.create(pod)
	r.ready(pod)
	r.cluster.FailNextAfterChange("Machine.Start", fakecontrol.OutcomeUnknown("the leader changed"), 1)
	ask.codes["live"].Store(1)
	r.happened("Normal Killing")
	ask.codes["live"].Store(0)
	r.until("it runs again", func() bool { return is(r.status(pod), corev1.PodReady) && r.container(pod).RestartCount >= 1 })
	time.Sleep(3 * time.Second)
	if starts, stops := len(r.cluster.Calls("Machine.Start")), len(r.cluster.Calls("Machine.Stop")); starts != 1 || stops != 1 {
		t.Errorf("one failed probe gave %d starts and %d stops (%d forced), restartCount %d", starts, stops, r.forced(), r.container(pod).RestartCount)
	}
}

// One vxlet for each architecture, as docs/04 has it, of one vxlet cluster.
func TestTwoNodes(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	pod := podOf("web", func(p *corev1.Pod) { p.Spec.NodeName = "virtax-amd64" })
	r.create(pod)
	r.ready(pod)

	config := r.Config
	config.Cluster.NodeName = "virtax-arm64"
	config.Pods = corev1listers.NewPodLister(cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc}))
	other := New(t.Context(), config)
	other.NotifyPods(t.Context(), func(*corev1.Pod) {})
	go func() { _ = other.Run(t.Context()) }()
	time.Sleep(time.Second)
	if pods, _ := other.GetPods(t.Context()); len(pods) != 0 {
		t.Errorf("the arm64 node took up the amd64 node's pod %s", pods[0].Name)
		// What virtual-kubelet's deleteDanglingPods does at the start with a pod that is not in the node's list.
		if _, err := config.Pods.List(labels.Everything()); err == nil {
			_ = other.DeletePod(t.Context(), pods[0])
		}
		time.Sleep(time.Second)
		if len(r.machines()) == 0 {
			t.Errorf("and removed its machine; the pod is now %s", r.status(pod).Phase)
		}
	}
}

// The other half: the pod is deleted on its own node, and the other node starts the machine again.
func TestTwoNodesFight(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	pod := podOf("web", func(p *corev1.Pod) { p.Spec.NodeName = "virtax-amd64" })
	r.create(pod)
	r.ready(pod)
	config := r.Config
	config.Cluster.NodeName = "virtax-arm64"
	config.Pods = corev1listers.NewPodLister(cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc}))
	other := New(t.Context(), config)
	other.NotifyPods(t.Context(), func(*corev1.Pod) {})
	go func() { _ = other.Run(t.Context()) }()
	time.Sleep(time.Second)
	r.gone(pod)
	_ = r.DeletePod(t.Context(), pod)
	time.Sleep(3 * time.Second)
	if starts := len(r.cluster.Calls("Machine.Start")); starts != 0 {
		t.Errorf("%d starts of the machine of a deleted pod; %d machines left", starts, len(r.machines()))
	}
}

func TestShorterGraceWhileTheHookRuns(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	pod := podOf("web", func(p *corev1.Pod) {
		p.Spec.TerminationGracePeriodSeconds = proto.Int64(600)
		p.Spec.Containers[0].Lifecycle = &corev1.Lifecycle{PreStop: &corev1.LifecycleHandler{Sleep: &corev1.SleepAction{Seconds: 500}}}
	})
	r.create(pod)
	r.ready(pod)
	_ = r.DeletePod(t.Context(), pod)
	time.Sleep(200 * time.Millisecond)
	pod.DeletionGracePeriodSeconds = proto.Int64(1)
	_ = r.DeletePod(t.Context(), pod)
	time.Sleep(5 * time.Second)
	if len(r.cluster.Calls("Machine.Stop")) == 0 {
		t.Error("deleted with a grace of 1 s, and after 5 s nobody has asked the machine to stop")
	}
}

// The API of the cluster stalls for some seconds, for every pod alike.
func TestExecProbesWhileTheAPIStalls(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	r.commands("live")
	pod := podOf("web", func(p *corev1.Pod) {
		p.Spec.Containers[0].LivenessProbe = probeBy("live")
		p.Spec.Containers[0].LivenessProbe.FailureThreshold = 3
	})
	r.create(pod)
	r.ready(pod)
	r.cluster.Latency(fakecontrol.AllMethods, 6*time.Second)
	time.Sleep(6 * time.Second)
	r.cluster.Latency(fakecontrol.AllMethods, 0)
	time.Sleep(9 * time.Second)
	if stops := len(r.cluster.Calls("Machine.Stop")); stops != 0 {
		t.Errorf("%d stops of a healthy container after a stall of the API", stops)
	}
}

// What was there to say before anybody listened is said later, also of a pod that has ended.
func TestEndedBeforeAnybodyListens(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	pod := podOf("job", func(p *corev1.Pod) { p.Spec.RestartPolicy = corev1.RestartPolicyNever })
	r.create(pod)
	r.ready(pod)
	id := r.machines()[0].Id
	r.stopNow()
	r.cluster.EndCommand(id, 0)
	late := New(t.Context(), r.Config)
	go func() { _ = late.Run(t.Context()) }()
	time.Sleep(time.Second)
	told := make(chan *corev1.Pod, 10)
	late.NotifyPods(context.Background(), func(p *corev1.Pod) { told <- p })
	select {
	case p := <-told:
		if p.Status.Phase != corev1.PodSucceeded {
			t.Errorf("told %s", p.Status.Phase)
		}
	case <-time.After(2 * time.Second):
		t.Error("the end of the pod is never told")
	}
}

func TestHookOutputInEvent(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	r.cluster.OnExec(func(context.Context, fakecontrol.Command) (fakecontrol.Ran, error) {
		return fakecontrol.Ran{Code: 1, Errors: []byte("login failed: password=hunter2")}, nil
	})
	pod := podOf("web", func(p *corev1.Pod) { p.Spec.Containers[0].Lifecycle = &corev1.Lifecycle{PostStart: hookBy("begin")} })
	r.create(pod)
	var got []string
	r.until("the hook's event", func() bool {
		select {
		case e := <-r.events.Events:
			got = append(got, e)
		default:
		}
		return slices.ContainsFunc(got, func(e string) bool { return strings.Contains(e, eventPostStart) })
	})
	if strings.Contains(strings.Join(got, "\n"), "hunter2") {
		t.Errorf("the hook's output is in an event: %q", got[len(got)-1])
	}
}

func TestDeadline(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	pod := podOf("web", func(p *corev1.Pod) { p.Spec.ActiveDeadlineSeconds = proto.Int64(4) }) // the start is told in whole seconds, so up to one less
	r.create(pod)
	r.ready(pod)
	time.Sleep(5 * time.Second)
	r.Wake()
	time.Sleep(200 * time.Millisecond)
	if r.status(pod).Phase != corev1.PodFailed {
		t.Errorf("past its activeDeadlineSeconds and %s", r.status(pod).Phase)
	}
}

// A status that virtual-kubelet could not write is told again, and as one that differs from the last.
func TestStatusThatDidNotArrive(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	pod := podOf("job", func(p *corev1.Pod) { p.Spec.RestartPolicy = corev1.RestartPolicyNever })
	r.create(pod)
	r.ready(pod)
	now, _, _ := r.pods.GetByKey("default/job")
	running := now.(*corev1.Pod).DeepCopy()
	r.cluster.EndCommand(r.machines()[0].Id, 0)
	r.until("it ended", func() bool { return r.status(pod).Phase == corev1.PodSucceeded })
	_ = r.pods.Update(running) // the write was lost
	r.mu.Lock()
	before := len(r.told)
	r.mu.Unlock()
	time.Sleep(driftTime)
	r.Wake()
	r.until("its end is told again", func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return len(r.told) > before && r.told[len(r.told)-1].ResourceVersion != r.told[before-1].ResourceVersion
	})
}

// What others wrote in the pod is in what vxlet writes.
func TestOthersKeepWhatTheyWrote(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	pod := podOf("web")
	r.create(pod)
	r.ready(pod)
	now, _, _ := r.pods.GetByKey("default/web")
	seen := now.(*corev1.Pod).DeepCopy()
	seen.Finalizers = []string{"example.com/wait"}
	seen.Status.Conditions = append(seen.Status.Conditions, corev1.PodCondition{Type: corev1.DisruptionTarget, Status: corev1.ConditionTrue})
	if err := r.kube.Tracker().Update(corev1.SchemeGroupVersion.WithResource("pods"), seen, "default"); err != nil {
		t.Fatal(err)
	}
	_ = r.pods.Update(seen)
	// Something new to tell.
	if _, err := r.api.Machine.Stop(t.Context(), &machinepb.StopRequest{Machine: r.machines()[0].Id, Force: proto.Bool(true)}); err != nil {
		t.Fatal(err)
	}
	r.until("it runs again", func() bool { return r.container(pod).RestartCount == 1 && is(r.status(pod), corev1.PodReady) })
	r.mu.Lock()
	defer r.mu.Unlock()
	if last := r.told[len(r.told)-1]; len(last.Finalizers) != 1 || !is(last.Status, corev1.DisruptionTarget) {
		t.Errorf("finalizers %v and conditions %+v", last.Finalizers, last.Status.Conditions)
	}
}

// The pod stays in Kubernetes for as long as its machine runs, or another of its name could start beside it.
func TestMayGo(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	pod := podOf("db-0")
	r.create(pod)
	r.ready(pod)
	if r.MayGo(pod.UID) {
		t.Fatal("it may go while its machine runs")
	}
	r.until("it may go", func() bool { return r.MayGo(pod.UID) })
	if left := r.machines(); len(left) != 0 {
		t.Errorf("it may go with %d machines", len(left))
	}
}
