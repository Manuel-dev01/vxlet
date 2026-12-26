package provider

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/Manuel-dev01/vxlet/internal/chaos"
	"github.com/Manuel-dev01/vxlet/internal/state"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	clusterapi "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/cluster"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

const (
	// moveTime is how long a move that is asked for may be refused because the machine is busy with something else.
	moveTime = 2 * time.Minute
	// firstLook and moveLook bound the wait between two looks at a machine that is on its way. A small one is there
	// in a tenth of a second, and then nobody says any more how long it was held still.
	firstLook, moveLook = 10 * time.Millisecond, 200 * time.Millisecond
	// stuckLook is the wait between two looks at a machine that has not arrived in time, which can stay so for long.
	stuckLook = time.Second
	// listenTime is how long to listen to how a move goes before the machine is looked at again.
	listenTime = 30 * time.Second
	// arriveTime is how long after the switch the new worker may take to say that it runs the machine, before
	// somebody is told.
	arriveTime = 10 * time.Second
	// lastMoves is how many moves are remembered.
	lastMoves = 100
)

// Move is a pod's move to another worker that is over.
type Move struct {
	Pod      types.NamespacedName
	From, To string
	// HeldStill is how long the machine stood still for it, as its old worker says, and nil when nobody heard.
	HeldStill *time.Duration
	At        time.Time
	// Failed is why the machine is still where it was, and empty when it moved.
	Failed string
}

// Moves gives the last moves, the oldest first.
func (p *Provider) Moves() []Move {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.moves)
}

// mover is a goroutine that sees one move through.
type mover struct {
	to   string        // what the pod asks for; empty when it asks for nothing
	over chan struct{} // closed when it is
	end  context.CancelCauseFunc
	// These are set by then.
	on       string    // where the machine is, as was told; empty when it is not known
	answered bool      // the request was taken out of the pod's annotations, or cannot be
	began    time.Time // when the request had been seen
}

// moving sees to the moves of the pod's machine: the one that the pod's annotation asks for, and those that
// somebody else asked for, such as a drain of its worker.
func (w *worker) moving(pod *corev1.Pod, machine *clusterpb.Placed) {
	if w.mover != nil {
		select {
		case <-w.mover.over:
			w.on = w.mover.on
			if w.mover.answered {
				w.answered, w.answeredAt, w.askedAt = w.mover.to, time.Now(), w.mover.began
			}
			w.mover = nil
		default:
			return
		}
	}
	phase, on, to := machine.GetPhase(), machine.GetOn(), pod.Annotations[state.AnnotationMoveTo]
	// Once the pod was seen without a request, one that it has is another, also when it is for the same worker.
	if to != "" && to == w.answered && !w.unasked.After(w.askedAt) {
		if left := driftTime - time.Since(w.answeredAt); left > 0 {
			to = "" // that it was taken away is still on its way here
			time.AfterFunc(left+time.Millisecond, w.wake)
		}
	}
	if runsNow := phase == modelpb.Phase_PHASE_RUNNING || phase == modelpb.Phase_PHASE_PAUSED; !runsNow && machine.Arriving == nil ||
		machine.GetWanted() == modelpb.Phase_PHASE_STOPPED {
		if _, dead := w.p.deadSince(w.on); !dead || phase != modelpb.Phase_PHASE_STOPPED {
			w.on = "" // it can start again anywhere
		}
		return
	}
	was := w.on
	w.on = on
	switch {
	case to != "", machine.Moving != nil, machine.Arriving != nil:
	case was != "" && was != on: // it was over before anybody looked
		w.moved(pod, Move{From: was, To: on})
		return
	default:
		return
	}
	m := &mover{to: to, over: make(chan struct{}), began: time.Now()}
	w.mover = m
	var ctx context.Context
	ctx, m.end = w.whileWanted(w.p.ctx, pod)
	go func() {
		defer w.wake()
		defer close(m.over)
		defer m.end(nil)
		w.move(ctx, pod, machine, m)
	}()
}

// nowhere says for how long yet a machine that runs on no worker is taken to be on its way, and its pod to be as it
// was. virtax can switch a machine over through a point, when the new worker was not ready in time. Then the machine is
// told to be stopped until it runs there, and a pod that is told so loses its Service for some requests.
//
// A machine whose worker is dead runs nowhere that is known. Its pod is told not to be ready, and is left alone until
// there is news of the worker.
func (w *worker) nowhere(machine *clusterpb.Placed) time.Duration {
	if w.severed(machine) {
		return idle
	}
	runs := func(phase modelpb.Phase) bool {
		return phase == modelpb.Phase_PHASE_RUNNING || phase == modelpb.Phase_PHASE_PAUSED
	}
	if w.mover == nil || runs(machine.GetPhase()) || !runs(machine.GetWanted()) || machine.GetEnded() != nil {
		w.between = time.Time{}
		return 0
	}
	if w.between.IsZero() {
		w.between = time.Now()
	}
	return w.p.arriveTime - time.Since(w.between)
}

// unmovable answers the request on a pod that has ended.
func (w *worker) unmovable(ctx context.Context, pod *corev1.Pod) {
	if w.mover != nil {
		w.mover.end(nil)
		<-w.mover.over
		w.mover = nil
	}
	to := pod.Annotations[state.AnnotationMoveTo]
	if to == "" {
		return
	}
	ctx, stop := w.whileWanted(ctx, pod)
	defer stop(nil)
	ctx, cancel := context.WithTimeout(ctx, agentTime)
	defer cancel()
	if now, err := w.p.Kube.CoreV1().Pods(pod.Namespace).Get(ctx, pod.Name, metav1.GetOptions{}); err == nil &&
		now.UID == w.uid && now.Annotations[state.AnnotationMoveTo] == to && w.asked(ctx, pod, to) {
		w.event(corev1.EventTypeWarning, state.ReasonMoveFailed, "%s", state.MoveFailedMessage(w.last.GetOn(), to, "the pod has ended"))
	}
}

// move sees a machine to the worker that it is asked for on, or follows it to wherever it is going.
func (w *worker) move(ctx context.Context, pod *corev1.Pod, machine *clusterpb.Placed, m *mover) {
	from, to := machine.GetOn(), m.to
	if to != "" && machine.Moving == nil && machine.Arriving == nil {
		if from != to {
			placed, err := w.askMove(ctx, machine.GetId(), to)
			if ctx.Err() != nil {
				return
			}
			if err != nil {
				w.moved(pod, Move{From: from, To: to, Failed: client.FromError(err).Error()})
				m.on, m.answered = from, w.asked(ctx, pod, to)
				return
			}
			machine = placed
		}
		if machine.GetOn() == to && machine.Moving == nil && machine.Arriving == nil {
			// Also when a controller before this one was asked and did not live to say so.
			w.moved(pod, Move{From: to, To: to})
			m.on, m.answered = to, w.asked(ctx, pod, to)
			return
		}
	}
	end, ok := w.follow(ctx, machine)
	if !ok {
		return
	}
	w.moved(pod, end)
	if m.on = end.To; end.Failed != "" {
		m.on = end.From
	}
	if end.To == to {
		m.answered = w.asked(ctx, pod, to)
	} // Else it was another move, and the one that is asked for comes next.
}

// askMove has the cluster begin a move. A machine that is busy, as while it is captured, is asked again.
func (w *worker) askMove(ctx context.Context, id, to string) (*clusterpb.Placed, error) {
	for until := time.Now().Add(moveTime); ; {
		machine, err := w.p.Virtax.Machine.Move(ctx, &machinepb.MoveRequest{Machine: id, To: &to})
		chaos.At("move.after-move-call")
		if err == nil {
			return machine, nil
		}
		// With the answer lost it may be on its way, or there, by now.
		if now, look := w.p.Virtax.Machine.Get(ctx, &machinepb.GetRequest{Machine: id}); look == nil &&
			(now.GetMoving() == to || now.GetOn() == to) {
			return now, nil
		}
		busy := client.IsClass(err, client.Unavailable) || client.Is(err, "wrong-phase") || client.Is(err, "disk-not-let-go") ||
			client.Is(err, client.CodeOutcomeUnknown)
		if !busy || time.Now().After(until) {
			return nil, err
		}
		if !sleep(ctx, time.Second) {
			return nil, ctx.Err()
		}
	}
}

// follow goes along with a move until it is over. It is not ok when ctx ended, or the machine was stopped
// or removed meanwhile.
func (w *worker) follow(ctx context.Context, machine *clusterpb.Placed) (end Move, ok bool) {
	id := machine.GetId()
	end = Move{From: machine.GetOn(), To: machine.GetMoving()}
	if arriving := machine.GetArriving(); arriving != nil {
		end.From, end.To = arriving.GetFrom(), machine.GetOn()
	}
	var switched time.Time
	for warned, wait, most := false, firstLook, moveLook; ; wait = min(2*wait, most) {
		if end.HeldStill == nil {
			if last := w.progress(ctx, id); last.HeldStill != nil && last.GetTo() == end.To {
				held := time.Duration(last.GetHeldStill()) * time.Millisecond
				end.HeldStill = &held
			}
		}
		now, err := w.p.Virtax.Machine.Get(ctx, &machinepb.GetRequest{Machine: id})
		switch {
		case ctx.Err() != nil, client.Is(err, "no-such-machine"):
			return end, false
		case err != nil: // the control node may be back at the next look
		case now.GetWanted() == modelpb.Phase_PHASE_STOPPED, now.GetWanted() == modelpb.Phase_PHASE_HIBERNATED:
			return end, false
		case now.Arriving != nil && now.GetArriving().GetFrom() != end.From, now.Moving != nil && now.GetOn() != end.From:
			// It is on its way further already, and that is another move.
			end.settle(cmp.Or(now.GetArriving().GetFrom(), now.GetOn()))
			return end, true
		case now.Arriving != nil:
			end.settle(now.GetOn())
			if switched.IsZero() {
				switched = time.Now()
			}
			if time.Since(switched) > w.p.arriveTime && !warned {
				warned, most = true, stuckLook
				w.event(corev1.EventTypeWarning, state.ReasonMoveStuck, "The machine %s is between two workers: %s does not say that it runs there. "+
					"If it does not come to it, bring it back with: vx machine back %s. virtax refuses that while %s does not answer. "+
					"Make sure then that %s does not run the machine, as by switching that server off, and add --silent", id, now.GetOn(), id, now.GetOn(), now.GetOn())
			}
		case now.Moving != nil:
			end.settle(now.GetMoving())
		default:
			if on := now.GetOn(); on != end.From {
				if now.GetPhase() == modelpb.Phase_PHASE_STOPPED && now.GetEnded() == nil && (switched.IsZero() || time.Since(switched) < w.p.arriveTime) {
					if switched.IsZero() {
						switched = time.Now()
					}
					break // it is there and does not run yet
				}
				end.settle(on) // or somebody took it further
				return end, true
			}
			end.Failed, end.HeldStill = "the machine is on "+end.From+" again", nil
			if off := now.GetCalledOff(); off != nil && off.GetDoing() == clusterpb.Doing_DOING_MOVE {
				end.Failed = off.GetWhy()
			}
			return end, true
		}
		if !sleep(ctx, wait) {
			return end, false
		}
	}
}

// settle says where the machine goes. When that is not where it was thought to go, what was heard is of another
// move, or of one of several.
func (m *Move) settle(to string) {
	if m.To != to {
		m.To, m.HeldStill = to, nil
	}
}

// progress listens to how a move goes until nothing more is said, or for some time, and gives the last of it. Until
// the worker has begun with the move it says once more how the last one off it ended, which may have gone to the same
// place. So an end counts only when something was heard before it.
func (w *worker) progress(ctx context.Context, id string) *machinepb.MoveProgress {
	ctx, cancel := context.WithTimeout(ctx, listenTime)
	defer cancel()
	last, begun := &machinepb.MoveProgress{}, false
	stream, err := w.p.Virtax.Machine.Moving(ctx, &machinepb.MovingRequest{Machine: id})
	for err == nil {
		var one *machinepb.MoveProgress
		if one, err = stream.Recv(); err == nil {
			begun = begun || one.GetStep() != machinepb.MoveProgress_STEP_DONE && one.GetStep() != machinepb.MoveProgress_STEP_FAILED
			if begun {
				last = one
			}
			w.log.Debug("the machine moves", "machine", id, "from", one.GetFrom(), "to", one.GetTo(), "step", one.GetStep(),
				"round", one.GetRound(), "remaining", one.GetRemaining())
		}
	}
	return last
}

// moved says that a move is over.
func (w *worker) moved(pod *corev1.Pod, m Move) {
	m.Pod, m.At = nameOf(pod), time.Now()
	switch {
	case m.Failed != "":
		w.log.Warn("the machine was not moved", "from", m.From, "to", m.To, "why", m.Failed)
		w.event(corev1.EventTypeWarning, state.ReasonMoveFailed, "%s", state.MoveFailedMessage(m.From, m.To, m.Failed))
	case m.From == m.To:
		w.event(corev1.EventTypeNormal, state.ReasonMoved, "%s", state.MovedMessage(m.From, m.To, ""))
		return // nothing that is worth to be remembered
	default:
		held := ""
		if m.HeldStill != nil {
			held = fmt.Sprintf("held still %d ms", m.HeldStill.Milliseconds())
		}
		w.log.Info("the machine moved", "from", m.From, "to", m.To, "held_still", m.HeldStill)
		w.event(corev1.EventTypeNormal, state.ReasonMoved, "%s", state.MovedMessage(m.From, m.To, held))
	}
	w.p.mu.Lock()
	defer w.p.mu.Unlock()
	w.p.moves = append(w.p.moves, m)
	if over := len(w.p.moves) - lastMoves; over > 0 {
		w.p.moves = slices.Delete(w.p.moves, 0, over)
	}
}

// asked takes the request for a move out of the pod's annotations, unless it asks for another one by now. It says
// whether that is done.
func (w *worker) asked(ctx context.Context, pod *corev1.Pod, to string) bool {
	const at = "/metadata/annotations/vxlet.dev~1move-to"
	patch, err := json.Marshal([]map[string]string{
		{"op": "test", "path": "/metadata/uid", "value": string(w.uid)}, {"op": "test", "path": at, "value": to}, {"op": "remove", "path": at},
	})
	if err != nil {
		return false
	}
	pods := w.p.Kube.CoreV1().Pods(pod.Namespace)
	for wait := firstRetry; ; wait = min(2*wait, lastRetry) {
		_, err := pods.Patch(ctx, pod.Name, types.JSONPatchType, patch, metav1.PatchOptions{})
		if err == nil || apierrors.IsNotFound(err) {
			return true
		}
		now, look := pods.Get(ctx, pod.Name, metav1.GetOptions{})
		if look == nil && (now.UID != w.uid || now.Annotations[state.AnnotationMoveTo] != to) {
			return true // it is another pod, or another request
		}
		w.log.Warn("the request for a move could not be taken back, and will be tried again", "error", err, "after", wait)
		if !sleep(ctx, wait) {
			return false
		}
	}
}

// drains is for the news that a worker is drained, or is not any more. No event says when a move begins, and how
// long it held a machine still can only be heard while it lasts. So meanwhile the machines on it are looked at.
func (p *Provider) drains(node string, begins bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	end := p.draining[node]
	switch {
	case begins == (end != nil):
		return
	case !begins:
		end()
		delete(p.draining, node)
		return
	}
	ctx, end := context.WithCancel(p.ctx)
	p.draining[node] = end
	go func() {
		want := state.ForCluster(p.Cluster.Name, state.RolePod)
		for woken := map[string]bool{}; sleep(ctx, moveLook); {
			list, err := p.Virtax.Machine.List(ctx, &machinepb.ListRequest{Matching: &modelpb.Matching{Labels: want}})
			if err != nil {
				continue // the control node may be back at the next look
			}
			for _, machine := range list.GetMachines() {
				id, moves := machine.GetId(), machine.GetOn() == node && machine.Moving != nil
				if moves && !woken[id] {
					p.mu.Lock()
					if w := p.machines[id]; w != nil {
						w.wake()
					}
					p.mu.Unlock()
				}
				woken[id] = moves
			}
		}
	}()
}

// drained has the drains followed that are under way, and no others: the news of one can have been missed.
func (p *Provider) drained(ctx context.Context) error {
	nodes, err := p.Virtax.Cluster.Nodes(ctx, &clusterapi.NodesRequest{})
	if err != nil {
		return fmt.Errorf("look for the workers that are drained: %w", err)
	}
	under := map[string]bool{}
	for _, member := range nodes.GetMembers() {
		if worker := member.GetNode().GetWorker(); worker != nil && member.GetMembership() == clusterpb.Membership_MEMBERSHIP_DRAINING {
			under[worker.GetName()] = true
			p.drains(worker.GetName(), true)
		}
	}
	p.mu.Lock()
	followed := slices.Collect(maps.Keys(p.draining))
	p.mu.Unlock()
	for _, node := range followed {
		if !under[node] {
			p.drains(node, false)
		}
	}
	return nil
}

func sleep(ctx context.Context, span time.Duration) bool {
	timer := time.NewTimer(span)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
