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
			r.restart()
			now, err := r.kube.CoreV1().Pods("default").Get(t.Context(), "web", metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			_ = r.CreatePod(t.Context(), now)
			if !at.goes {
				r.until("it is followed", func() bool { return len(r.cluster.Calls("Machine.Moving")) > 1 })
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
	r.said("between two workers")
	r.cluster.HoldMoves(fakecontrol.MoveGoes)
	if all := r.said("worker-1 → worker-2"); len(all) != 1 {
		t.Errorf("it said %q", all)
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
