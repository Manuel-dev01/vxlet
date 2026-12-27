package provider

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/Manuel-dev01/vxlet/internal/state"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	clusterapi "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/cluster"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

// asks puts the request for a move on a pod, as kubectl vxlet move does.
func (r *rig) asks(name, to string) {
	r.t.Helper()
	pod, err := r.kube.CoreV1().Pods("default").Get(r.t.Context(), name, metav1.GetOptions{})
	if err != nil {
		r.t.Fatal(err)
	}
	pod = pod.DeepCopy()
	metav1.SetMetaDataAnnotation(&pod.ObjectMeta, state.AnnotationMoveTo, to)
	if err := r.kube.Tracker().Update(corev1.SchemeGroupVersion.WithResource("pods"), pod, pod.Namespace); err != nil {
		r.t.Fatal(err)
	}
	_ = r.pods.Update(pod)
	r.Seen(pod)
}

// answered waits until the request is gone from the pod, and says so to those who follow the pods.
func (r *rig) answered(name string) {
	r.t.Helper()
	r.until("the request of "+name+" is taken away", func() bool {
		pod, err := r.kube.CoreV1().Pods("default").Get(r.t.Context(), name, metav1.GetOptions{})
		if err != nil || pod.Annotations[state.AnnotationMoveTo] != "" {
			return false
		}
		_ = r.pods.Update(pod)
		r.Seen(pod)
		return true
	})
}

// said collects the events about moves until one of them has the words, or until the time is over when it is to
// have none.
func (r *rig) said(words string) []string {
	r.t.Helper()
	var all []string
	limit := 10 * time.Second
	if words == "" {
		limit = 300 * time.Millisecond
	}
	for over := time.After(limit); ; {
		select {
		case event := <-r.events.Events:
			if !strings.Contains(event, " Move") {
				continue
			}
			all = append(all, event)
			if words != "" && strings.Contains(event, words) {
				return all
			}
		case <-over:
			if words != "" {
				r.t.Fatalf("no event said %q, only %q", words, all)
			}
			return all
		}
	}
}

func (r *rig) on(name string) string {
	r.t.Helper()
	id, err := r.Machine("default", name)
	if err != nil {
		r.t.Fatal(err)
	}
	for _, machine := range r.machines() {
		if machine.GetId() == id {
			return machine.GetOn()
		}
	}
	return ""
}

func TestMove(t *testing.T) {
	workers := fakecontrol.Workers("worker-1", "worker-2")
	wrongPhase := &client.Failure{Class: client.Conflict, Message: "the machine cannot do this in the phase it is in", Detail: &modelpb.WrongPhase{}}
	for _, c := range []struct {
		name   string
		to     string
		before func(*rig)
		says   string
		on     string
		calls  int // of Machine.Move
		held   bool
	}{
		{name: "it moves", to: "worker-2", says: "Normal Moved worker-1 → worker-2, held still 12 ms", on: "worker-2", calls: 1, held: true},
		{name: "it is there", to: "worker-1", says: "Normal Moved It is on worker-1", on: "worker-1"},
		{name: "there is no such worker", to: "worker-9", says: "Warning MoveFailed Not moved from worker-1 to worker-9: no such node", on: "worker-1", calls: 1},
		{name: "it is called off", to: "worker-2", before: func(r *rig) { r.cluster.CallOffMove("it writes too fast") },
			says: "Warning MoveFailed Not moved from worker-1 to worker-2: it writes too fast", on: "worker-1", calls: 1},
		{name: "it is busy", to: "worker-2", before: func(r *rig) { r.cluster.FailNext("Machine.Move", wrongPhase, 1) },
			says: "Normal Moved worker-1 → worker-2, held still 12 ms", on: "worker-2", calls: 2, held: true},
		{name: "the answer is lost", to: "worker-2", before: func(r *rig) {
			r.cluster.FailNextAfterChange("Machine.Move", fakecontrol.OutcomeUnknown("the leader changed"), 1)
		}, says: "Normal Moved worker-1 → worker-2, held still 12 ms", on: "worker-2", calls: 1, held: true},
		{name: "nobody says how it goes", to: "worker-2", before: func(r *rig) {
			r.cluster.Override("Machine.Moving", func(context.Context, proto.Message) (proto.Message, error) {
				return nil, &client.Failure{Class: client.Conflict, Message: "the machine is not moving", Detail: &modelpb.NotMoving{}}
			})
		}, says: "Normal Moved worker-1 → worker-2", on: "worker-2", calls: 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			r := newRig(t, workers)
			pod := podOf("web")
			r.create(pod)
			r.ready(pod)
			// A move of the fake takes no time, and nobody could listen to it.
			r.cluster.MovesTake(300 * time.Millisecond)
			if c.before != nil {
				c.before(r)
			}
			before := r.status(pod)
			r.mu.Lock()
			told := len(r.told)
			r.mu.Unlock()

			r.asks("web", c.to)
			all := r.said(c.says)
			if last := all[len(all)-1]; len(all) != 1 || !strings.HasSuffix(last, c.says) {
				t.Errorf("the events are %q", all)
			}
			r.answered("web")
			if on := r.on("web"); on != c.on {
				t.Errorf("it is on %s", on)
			}
			if more := r.said(""); len(more) > 0 {
				t.Errorf("then it said %q", more)
			}
			if calls := len(r.cluster.Calls("Machine.Move")); calls != c.calls {
				t.Errorf("%d calls of Machine.Move, want %d", calls, c.calls)
			}
			r.mu.Lock()
			for _, one := range r.told[told:] {
				t.Errorf("the pod's status changed from %+v to %+v", before, one.Status)
			}
			r.mu.Unlock()

			moves := r.Moves()
			if strings.Contains(c.says, "It is on") {
				if len(moves) > 0 {
					t.Errorf("it remembers %+v", moves)
				}
				return
			}
			if len(moves) != 1 || moves[0].Pod.Name != "web" || moves[0].From != "worker-1" || moves[0].To != c.to ||
				(moves[0].Failed != "") != strings.Contains(c.says, "Failed") || (moves[0].HeldStill != nil) != c.held {
				t.Errorf("it remembers %+v", moves)
			}
		})
	}
}

// A request that comes while the one before it is carried out is carried out after it, and one that is made
// twice is done twice.
func TestMoveAgain(t *testing.T) {
	r := newRig(t, fakecontrol.Workers("worker-1", "worker-2", "worker-3"))
	pod := podOf("web")
	r.create(pod)
	r.ready(pod)
	r.cluster.HoldMoves(fakecontrol.MoveCopies)
	r.asks("web", "worker-2")
	r.until("it moves", func() bool { return r.machines()[0].GetMoving() == "worker-2" })
	r.asks("web", "worker-3")
	time.Sleep(50 * time.Millisecond)
	r.cluster.HoldMoves(fakecontrol.MoveGoes)
	if all := r.said("worker-2 → worker-3"); len(all) != 2 || !strings.Contains(all[0], "worker-1 → worker-2") {
		t.Errorf("it said %q", all)
	}
	r.answered("web")
	r.asks("web", "worker-1")
	r.said("worker-3 → worker-1")
	r.answered("web")
}

// A controller that starts anew goes on with what the last one began, and does not ask for it twice.
func TestMoveAcrossRestart(t *testing.T) {
	for _, at := range []struct {
		name string
		hold fakecontrol.MoveStep
		goes bool // it is over before the next controller starts
		says string
	}{
		{"it is copied", fakecontrol.MoveCopies, false, "worker-1 → worker-2, held still 12 ms"},
		{"it arrives", fakecontrol.MoveArrives, false, "worker-1 → worker-2, held still 12 ms"},
		{"it is there", fakecontrol.MoveCopies, true, "It is on worker-2"},
	} {
		t.Run(at.name, func(t *testing.T) {
			t.Parallel()
			r := newRig(t, fakecontrol.Workers("worker-1", "worker-2"))
			pod := podOf("web")
			r.create(pod)
			r.ready(pod)
			r.cluster.HoldMoves(at.hold)
			r.asks("web", "worker-2")
			r.until("the move is where it is held up", func() bool {
				machine := r.machines()[0]
				return machine.Moving != nil && at.hold == fakecontrol.MoveCopies || machine.Arriving != nil
			})
			r.stopNow()
			if at.goes {
				r.cluster.HoldMoves(fakecontrol.MoveGoes)
				r.cluster.Idle()
			}
			before := len(r.cluster.Calls("Machine.Moving")) // none, if it was stopped at once
			r.restart()
			now, err := r.kube.CoreV1().Pods("default").Get(t.Context(), "web", metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			_ = r.CreatePod(t.Context(), now)
			if !at.goes {
				r.until("it is followed", func() bool { return len(r.cluster.Calls("Machine.Moving")) > before })
				r.cluster.HoldMoves(fakecontrol.MoveGoes)
			}
			if all := r.said(at.says); len(all) != 1 {
				t.Errorf("it said %q", all)
			}
			r.answered("web")
			if calls := len(r.cluster.Calls("Machine.Move")); calls != 1 {
				t.Errorf("%d calls of Machine.Move", calls)
			}
		})
	}
}

// A pod that is deleted while it moves is removed, and nobody hears that it did not get there.
func TestMoveOfDeletedPod(t *testing.T) {
	r := newRig(t, fakecontrol.Workers("worker-1", "worker-2"))
	pod := podOf("web")
	r.create(pod)
	r.ready(pod)
	r.cluster.HoldMoves(fakecontrol.MoveCopies)
	r.asks("web", "worker-2")
	r.until("it moves", func() bool { return r.machines()[0].Moving != nil })
	r.gone(pod)
	_ = r.DeletePod(t.Context(), pod)
	r.nothingLeft()
	if all := r.said(""); len(all) > 0 {
		t.Errorf("it said %q", all)
	}
}

// When the new worker does not say that it runs the machine, somebody has to look, and the pod is not touched.
func TestMoveThatDoesNotArrive(t *testing.T) {
	r := newRig(t, fakecontrol.Workers("worker-1", "worker-2"))
	r.arriveTime = 50 * time.Millisecond
	pod := podOf("web")
	r.create(pod)
	r.ready(pod)
	r.cluster.HoldMoves(fakecontrol.MoveArrives)
	r.cluster.Override("Machine.Moving", func(context.Context, proto.Message) (proto.Message, error) { return nil, fakecontrol.NoLeader() })
	r.asks("web", "worker-2")
	// virtax refuses to bring it back while the new worker does not answer, unless somebody has looked at that.
	if all := r.said("between two workers"); !strings.Contains(all[0], "vx machine back") || !strings.Contains(all[0], "Make sure then that worker-2 does not run the machine") ||
		!strings.Contains(all[0], "--silent") {
		t.Errorf("it said %q", all)
	}
	r.cluster.HoldMoves(fakecontrol.MoveGoes)
	if all := r.said("worker-1 → worker-2"); len(all) != 1 {
		t.Errorf("it said %q", all)
	}
}

// A machine that switches through a point runs nowhere for a moment. The pod goes on as before, unless that lasts.
func TestMoveThroughAPoint(t *testing.T) {
	for _, lasts := range []bool{false, true} {
		t.Run(fmt.Sprint("lasts ", lasts), func(t *testing.T) {
			t.Parallel()
			r := newRig(t, fakecontrol.Workers("worker-1", "worker-2"))
			if lasts {
				r.arriveTime = 100 * time.Millisecond
			}
			pod := podOf("web")
			r.create(pod)
			r.ready(pod)
			before := r.status(pod)
			r.cluster.MovesPassAPoint()
			r.cluster.HoldMoves(fakecontrol.MoveArrives)
			r.asks("web", "worker-2")
			r.until("it runs nowhere", func() bool { return r.machines()[0].GetPhase() == modelpb.Phase_PHASE_STOPPED })
			if lasts {
				r.until("the pod is not ready", func() bool { return !is(r.status(pod), corev1.PodReady) })
			} else {
				time.Sleep(200 * time.Millisecond)
			}
			r.cluster.HoldMoves(fakecontrol.MoveGoes)
			r.said("worker-1 → worker-2")
			r.answered("web")
			r.ready(pod)
			r.mu.Lock()
			defer r.mu.Unlock()
			for _, one := range r.told {
				if !lasts && one.UID == pod.UID && is(before, corev1.PodReady) && one.Status.Phase == corev1.PodRunning && one.Status.ContainerStatuses[0].State.Running == nil {
					t.Errorf("it was told not to run: %+v", one.Status)
				}
				if one.Status.ContainerStatuses != nil && one.Status.ContainerStatuses[0].RestartCount != 0 {
					t.Errorf("it was told to have been started again: %+v", one.Status.ContainerStatuses[0])
				}
			}
		})
	}
}

// A drain is not asked for by vxlet, and is told of all the same.
func TestDrain(t *testing.T) {
	r := newRig(t, fakecontrol.Workers("worker-1", "worker-2"))
	web, api := podOf("web"), podOf("api-of-it")
	for _, pod := range []*corev1.Pod{web, api} {
		r.create(pod)
		r.ready(pod)
	}
	// The fake spreads them. Both have to be on the worker that is drained.
	for _, pod := range []string{"web", "api-of-it"} {
		if r.on(pod) != "worker-2" {
			r.asks(pod, "worker-2")
			r.said("worker-1 → worker-2")
			r.answered(pod)
		}
	}
	asked := len(r.cluster.Calls("Machine.Move"))
	r.cluster.MovesTake(3 * moveLook)
	if _, err := r.api.Cluster.Drain(t.Context(), &clusterapi.DrainRequest{Node: "worker-2"}); err != nil {
		t.Fatal(err)
	}
	for range 2 { // one after the other
		r.said("worker-2 → worker-1, held still 12 ms")
	}
	if calls := len(r.cluster.Calls("Machine.Move")); calls != asked {
		t.Errorf("vxlet asked for %d moves", calls-asked)
	}
	if moves := r.Moves(); len(moves) < 2 || !slices.ContainsFunc(moves, func(m Move) bool { return m.Pod.Name == "web" && m.From == "worker-2" }) {
		t.Errorf("it remembers %+v", moves)
	}
	r.until("nobody looks at the worker any more", func() bool {
		r.Provider.mu.Lock()
		defer r.Provider.mu.Unlock()
		return len(r.draining) == 0
	})
}

// The same worker asked for again right after a move that was called off.
func TestMoveRetriedAtOnce(t *testing.T) {
	for _, after := range []time.Duration{300 * time.Millisecond, driftTime + 300*time.Millisecond} { // the second passes
		t.Run(after.String(), func(t *testing.T) { t.Parallel(); retried(t, after) })
	}
}

func retried(t *testing.T, after time.Duration) {
	r := newRig(t, fakecontrol.Workers("worker-1", "worker-2"))
	pod := podOf("web")
	r.create(pod)
	r.ready(pod)
	r.cluster.CallOffMove("it writes too fast")
	r.asks("web", "worker-2")
	r.said("it writes too fast")
	r.answered("web")
	time.Sleep(after) // the user reads it, and types it again
	r.asks("web", "worker-2")
	r.said("worker-1 → worker-2") // 10 s
}

// The event that ends a drain is missed, as when the leader changes.
func TestDrainEndMissed(t *testing.T) {
	r := newRig(t, fakecontrol.Workers("worker-1", "worker-2"))
	r.event(&clusterapi.Event{What: &clusterapi.Event_NodeMembership{NodeMembership: &clusterapi.NodeMembership{
		Node: "worker-2", To: clusterapi.NodeMembership_TO_DRAINING}}})
	time.Sleep(100 * time.Millisecond)
	r.cluster.EndEvents() // the stream begins anew, and all is looked at; the worker serves
	r.Resync()
	time.Sleep(time.Second)
	before := len(r.cluster.Calls("Machine.List"))
	time.Sleep(2 * time.Second)
	if n := len(r.cluster.Calls("Machine.List")) - before; n > 2 {
		t.Errorf("%d lists of the machines in 2 s with nothing to follow", n)
	}
}

// A drain takes the machine further as soon as it has arrived.
func TestHeldStillOfTwoMoves(t *testing.T) {
	r := newRig(t, fakecontrol.Workers("worker-1", "worker-2", "worker-3"))
	pod := podOf("web")
	r.create(pod)
	r.ready(pod)
	r.cluster.HoldMoves(fakecontrol.MoveArrives)
	r.asks("web", "worker-2")
	r.until("it arrives", func() bool { return r.machines()[0].Arriving != nil })
	for _, node := range []string{"worker-1", "worker-2"} {
		if _, err := r.api.Cluster.Drain(t.Context(), &clusterapi.DrainRequest{Node: node}); err != nil {
			t.Fatal(err)
		}
	}
	r.cluster.MovesTake(500 * time.Millisecond)
	r.cluster.HoldMoves(fakecontrol.MoveGoes)
	for _, one := range r.said("→ worker-3") {
		if strings.Contains(one, "worker-1 → worker-3, held still 12 ms") {
			t.Errorf("two moves of 12 ms each are told as %q", one)
		}
	}
}

// Until the worker has begun with a move, it goes on telling how the last one off it ended.
func TestHeldStillIsNotOfAnEarlierMove(t *testing.T) {
	r := newRig(t, fakecontrol.Workers("worker-1", "worker-2"))
	pod := podOf("web")
	r.create(pod)
	r.ready(pod)
	r.cluster.MovesTake(300 * time.Millisecond)
	for _, to := range []string{"worker-2", "worker-1"} {
		r.asks("web", to)
		r.said("→ " + to + ", held still 12 ms")
		r.answered("web")
	}
	r.cluster.HoldStill(34)
	r.cluster.HoldMoves(fakecontrol.MovePrepares)
	asked := len(r.cluster.Calls("Machine.Moving"))
	r.asks("web", "worker-2")
	r.until("it was listened to too early", func() bool { return len(r.cluster.Calls("Machine.Moving")) > asked })
	time.Sleep(50 * time.Millisecond)
	r.cluster.HoldMoves(fakecontrol.MoveGoes)
	if all := r.said("→ worker-2"); !strings.HasSuffix(all[len(all)-1], "worker-1 → worker-2, held still 34 ms") {
		t.Errorf("it said %q", all)
	}
}

// A pod ends while a move of it is asked for.
func TestMoveOfEndedPod(t *testing.T) {
	r := newRig(t, fakecontrol.Workers("worker-1", "worker-2"))
	pod := podOf("job", func(p *corev1.Pod) { p.Spec.RestartPolicy = corev1.RestartPolicyNever })
	r.create(pod)
	r.ready(pod)
	r.cluster.HoldMoves(fakecontrol.MoveCopies)
	r.asks("job", "worker-2")
	r.until("it moves", func() bool { return r.machines()[0].Moving != nil })
	r.cluster.EndCommand(r.machines()[0].GetId(), 0)
	r.until("it has ended", func() bool { return r.status(pod).Phase == corev1.PodSucceeded })
	r.cluster.HoldMoves(fakecontrol.MoveGoes)
	r.answered("job")
	r.asks("job", "worker-1")
	r.said("the pod has ended")
	r.answered("job")
}

// A request is taken off only when it is the one that was answered.
func TestAsked(t *testing.T) {
	r := newRig(t)
	pod := podOf("web")
	r.create(pod)
	r.ready(pod)
	r.asks("web", "worker-9") // that is no worker, but nobody has looked yet or it is answered
	r.answered("web")
	now := func() *corev1.Pod {
		is, err := r.kube.CoreV1().Pods("default").Get(t.Context(), "web", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return is
	}
	is := now().DeepCopy()
	metav1.SetMetaDataAnnotation(&is.ObjectMeta, state.AnnotationMoveTo, "worker-2")
	if err := r.kube.Tracker().Update(corev1.SchemeGroupVersion.WithResource("pods"), is, is.Namespace); err != nil {
		t.Fatal(err)
	}
	w := &worker{p: r.Provider, uid: pod.UID, log: r.Log}
	if !w.asked(t.Context(), pod, "worker-1") || now().Annotations[state.AnnotationMoveTo] != "worker-2" {
		t.Errorf("an answer to one request took off another: %v", now().Annotations)
	}
	other := &worker{p: r.Provider, uid: "other", log: r.Log}
	if !other.asked(t.Context(), pod, "worker-2") || now().Annotations[state.AnnotationMoveTo] != "worker-2" {
		t.Errorf("an answer to an earlier pod of the name took off the request: %v", now().Annotations)
	}
	if !w.asked(t.Context(), pod, "worker-2") || now().Annotations[state.AnnotationMoveTo] != "" {
		t.Errorf("the request is still there: %v", now().Annotations)
	}
}
