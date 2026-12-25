package fakecontrol

import (
	"cmp"
	"context"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	clusterapi "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/cluster"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// MoveStep is where a move can be held up.
type MoveStep string

// The steps of a move.
const (
	MoveGoes     MoveStep = ""         // it is not held up
	MovePrepares MoveStep = "prepares" // the worker it leaves has not begun with it
	MoveCopies   MoveStep = "copies"   // its memory is being copied
	MoveArrives  MoveStep = "arrives"  // it was switched over, and its new worker does not say yet that it runs there
)

// HeldStill is for how many milliseconds the fake says that each move held its machine still, until HoldStill
// says otherwise. It measures nothing.
const HeldStill = 12

// move is a machine's way to another worker.
type move struct {
	from, to string
	said     []*machinepb.MoveProgress
	until    time.Time // when its memory is copied
}

func (m *move) say(step machinepb.MoveProgress_Step) *machinepb.MoveProgress {
	said := &machinepb.MoveProgress{From: m.from, To: m.to, Step: step}
	m.said = append(m.said, said)
	return said
}

func (m *move) step() machinepb.MoveProgress_Step { return m.said[len(m.said)-1].Step }

func (m *move) goesOn() bool {
	return m != nil && m.step() != machinepb.MoveProgress_STEP_DONE && m.step() != machinepb.MoveProgress_STEP_FAILED
}

// HoldMoves holds up every move at a step, until it is called with another one.
func (c *Control) HoldMoves(at MoveStep) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.holdMoves = at
	c.kickAll()
}

// HoldStill has the fake say that moves hold their machine still for this many milliseconds.
func (c *Control) HoldStill(ms uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.heldStill = ms
}

// MovesPassAPoint has moves switch through a point, as virtax does when the other worker was not ready in time. The
// machine runs nowhere then until it has arrived. That its phase says so is inferred and was not seen: a pod was told
// not to run after the one such move among 150 on v0.1.18.
func (c *Control) MovesPassAPoint() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.throughPoint = true
}

// MovesTake has the memory of each machine that moves take this long to be copied.
func (c *Control) MovesTake(span time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.moveSpan = span
}

// CallOffMove has the next move called off, when its memory was copied.
func (c *Control) CallOffMove(why string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.offMoves = append(c.offMoves, why)
}

// moves does the next step of a move, and says whether there was one to do.
func (c *Control) moves(m *machine) bool {
	switch m.move.step() {
	case machinepb.MoveProgress_STEP_PREPARING:
		if c.holdMoves == MovePrepares {
			return false
		}
		said := m.move.say(machinepb.MoveProgress_STEP_COPYING_MEMORY)
		said.Round, said.Remaining = proto.Uint32(0), proto.Uint64(m.Shape.GetMemory())
		m.move.until = time.Now().Add(c.moveSpan)
		if c.moveSpan > 0 {
			time.AfterFunc(c.moveSpan, func() {
				c.mu.Lock()
				defer c.mu.Unlock()
				c.kick(m)
			})
		}
		return true
	case machinepb.MoveProgress_STEP_COPYING_MEMORY:
		if c.holdMoves == MoveCopies || time.Now().Before(m.move.until) {
			return false
		}
		if len(c.offMoves) > 0 {
			why := c.offMoves[0]
			c.offMoves = c.offMoves[1:]
			c.callOff(m, why)
			return true
		}
		m.move.say(machinepb.MoveProgress_STEP_SWITCHING_OVER)
		m.On, m.Moving, m.HeldStillAtMost, m.Arriving = m.Moving, nil, nil, &clusterpb.Arriving{From: m.move.from}
		if c.throughPoint {
			c.phaseIs(m, modelpb.Phase_PHASE_STOPPED)
		}
		return true
	case machinepb.MoveProgress_STEP_SWITCHING_OVER:
		if c.holdMoves == MoveArrives {
			return false
		}
		m.Arriving = nil
		if m.Phase != m.Wanted {
			c.phaseIs(m, m.Wanted)
		}
		m.move.say(machinepb.MoveProgress_STEP_DONE).HeldStill = proto.Uint64(cmp.Or(c.heldStill, HeldStill))
		m.remember()
		c.happen(&clusterapi.Event{What: &clusterapi.Event_MachineMoved{MachineMoved: &clusterapi.MachineMoved{Machine: m.Id, From: m.move.from, To: m.move.to}}})
		c.kickAll()
		return true
	}
	return false
}

// remember keeps the last word of a move that is over, as the worker that the machine was on does.
func (m *machine) remember() {
	if m.told == nil {
		m.told = map[string]*machinepb.MoveProgress{}
	}
	m.told[m.move.from] = m.move.said[len(m.move.said)-1]
}

// callOff ends a move that has not switched over yet. The machine stays where it is.
func (c *Control) callOff(m *machine, why string) {
	if !m.move.goesOn() {
		return
	}
	m.Moving, m.HeldStillAtMost, m.Arriving = nil, nil, nil
	m.move.say(machinepb.MoveProgress_STEP_FAILED).Why = proto.String(why)
	m.remember()
	m.CalledOff = &clusterpb.LastCalledOff{Doing: clusterpb.Doing_DOING_MOVE, Why: why, At: now()}
	c.happen(&clusterapi.Event{What: &clusterapi.Event_MachineCalledOff{MachineCalledOff: &clusterapi.MachineCalledOff{
		Machine: m.Id, Doing: clusterapi.MachineCalledOff_DOING_MOVE, Why: why,
	}}})
}

// Moving tells of a move from its beginning until it is over. The worker that the machine is on answers. While no
// move is under way there, also when the next one is agreed and not begun, it says the last word of the last move
// off it once more, and it is refused when there was none. Seen on two workers of v0.1.18.
func (s machineServer) Moving(r *machinepb.MovingRequest, to grpc.ServerStreamingServer[machinepb.MoveProgress]) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	m, err := s.machine(r.GetMachine())
	if err != nil {
		return err
	}
	if !m.move.goesOn() || s.holdMoves == MovePrepares && m.move.step() == machinepb.MoveProgress_STEP_PREPARING {
		if last := m.told[m.GetOn()]; last != nil {
			last = proto.CloneOf(last)
			last.Machine = m.Id
			return to.Send(last)
		}
		return failure(client.Conflict, "the machine is not moving", &modelpb.NotMoving{Machine: m.Id})
	}
	of := m.move
	for sent := 0; ; sent++ {
		if err := s.until(to.Context(), func() bool { return s.closed || len(of.said) > sent }); err != nil {
			return err
		}
		if len(of.said) <= sent {
			return nil
		}
		said := proto.CloneOf(of.said[sent])
		said.Machine = m.Id
		s.mu.Unlock()
		err := to.Send(said)
		s.mu.Lock()
		if err != nil {
			return err
		}
		if sent == len(of.said)-1 && !of.goesOn() {
			return nil
		}
	}
}

// Drain has the worker's machines moved off it, one after another, and lets no other on it.
func (s clusterServer) Drain(_ context.Context, r *clusterapi.DrainRequest) (*clusterpb.Member, error) {
	return s.membership(r.GetNode(), clusterpb.Membership_MEMBERSHIP_DRAINING)
}

// Undrain has the worker take machines again.
func (s clusterServer) Undrain(_ context.Context, r *clusterapi.UndrainRequest) (*clusterpb.Member, error) {
	return s.membership(r.GetNode(), clusterpb.Membership_MEMBERSHIP_SERVING)
}

func (s clusterServer) membership(name string, to clusterpb.Membership) (*clusterpb.Member, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	w := s.worker(name)
	if w == nil {
		return nil, noSuchNode(name)
	}
	s.becomes(w, to)
	s.kickAll()
	return s.member(w), nil
}

func (c *Control) becomes(w *worker, to clusterpb.Membership) {
	if w.membership == to {
		return
	}
	w.membership = to
	c.happen(&clusterapi.Event{What: &clusterapi.Event_NodeMembership{NodeMembership: &clusterapi.NodeMembership{
		Node: w.name, To: clusterapi.NodeMembership_To(to),
	}}})
}

// drain begins the next move off each worker that is drained. How many a cluster has under way at a time is
// unverified; here it is one. With c.mu held.
func (c *Control) drain() {
	for _, w := range c.workers {
		if w.membership != clusterpb.Membership_MEMBERSHIP_DRAINING {
			continue
		}
		var next *machine
		here, moving := 0, false
		for _, m := range c.machines.all() {
			if m.GetOn() != w.name && m.GetArriving().GetFrom() != w.name {
				continue
			}
			here++
			moving = moving || m.move.goesOn()
			if next == nil && m.Phase == m.Wanted {
				next = m
			}
		}
		if here == 0 {
			c.becomes(w, clusterpb.Membership_MEMBERSHIP_DRAINED)
		}
		if moving || next == nil {
			continue
		}
		if to, err := c.place(next.Needs, next.Shape, "", w.name); err == nil {
			next.Moving, next.move = &to, &move{from: w.name, to: to}
			next.move.say(machinepb.MoveProgress_STEP_PREPARING)
			c.kick(next)
		}
	}
}
