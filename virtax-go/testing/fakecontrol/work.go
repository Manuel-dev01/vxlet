package fakecontrol

import (
	"context"
	"maps"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"

	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	clusterapi "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/cluster"
	insidepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/inside"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	initpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/init"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// A call on a machine only says what is wanted of it. What a worker does about that is here: one
// goroutine for each machine that has something to do, which does one step after another.

type machine struct {
	*clusterpb.Placed

	busy      bool
	startedAt uint64 // the memory it had when it last started, from which the steps of a resize count
	hostname  string // as init set it at the last start
	from      *point // what it starts from at its first start, when that is a point
	captures  []*point
	move      *move                              // the last one
	told      map[string]*machinepb.MoveProgress // the last word of the last move off each worker
	ending    *end

	guests map[string]*guest // what its memory holds, so nil when it is stopped
	life   context.Context   // ends when calls into the machine can no longer be answered
	cut    context.CancelFunc
	lines  []*insidepb.Line

	left map[string]*modelpb.SecretRef // files that init wrote and that are not in its environment any more, by path
	// removed are files in its environment that Fs.Remove took away.
	removed []string
}

// end is how a main command ended.
type end struct {
	code   int32
	signal string
}

func (m *machine) address() string {
	for _, device := range m.Shape.GetDevices() {
		if net := device.GetNet(); net != nil {
			return net.GetAddress()
		}
	}
	return ""
}

func (m *machine) cutOff() {
	if m.cut != nil {
		m.cut()
	}
}

func (m *machine) sortedGuests() []*guest {
	var all []*guest
	for _, name := range slices.Sorted(maps.Keys(m.guests)) {
		all = append(all, m.guests[name])
	}
	return all
}

// kick sets a machine to work. With c.mu held.
func (c *Control) kick(m *machine) {
	c.touch()
	if m.busy || c.closed {
		return
	}
	m.busy = true
	c.running.Add(1)
	go func() {
		defer c.running.Done()
		c.mu.Lock()
		defer c.mu.Unlock()
		for c.step(m) {
			c.touch()
			c.drain()
		}
		m.busy = false
		c.touch()
	}()
}

// kickAll is for a change that a machine may have waited for: more room, a worker that is back, or a
// point's memory.
func (c *Control) kickAll() {
	c.drain()
	for _, m := range c.machines.all() {
		c.kick(m)
	}
}

// step does the next thing there is to do for a machine, and says whether it did any. It is called with
// c.mu held. A step that calls a guest lets go of it meanwhile, and then says that it did something, so
// that the machine is looked at again.
func (c *Control) step(m *machine) bool {
	if there, ok := c.machines.get(m.Id); c.closed || !ok || there != m {
		return false
	}
	if w := c.worker(m.GetOn()); w != nil && w.dead {
		return false
	}
	switch {
	case m.ending != nil:
		c.commandEnded(m)
		return true
	case len(m.captures) > 0:
		c.takeMemory(m)
		return true
	case m.Arriving != nil && m.Phase == modelpb.Phase_PHASE_STOPPED && m.move.goesOn():
		return c.moves(m)
	case m.Phase == m.Wanted:
		switch m.Phase {
		case modelpb.Phase_PHASE_RUNNING:
			if m.move.goesOn() {
				return c.moves(m)
			}
			return c.syncServices(m)
		case modelpb.Phase_PHASE_PAUSED:
			if m.move.goesOn() {
				return c.moves(m)
			}
		default:
			if m.On != nil { // its start was called back
				c.leave(m)
				return true
			}
		}
		return false
	case m.Wanted == modelpb.Phase_PHASE_STOPPED:
		c.stop(m)
		return true
	case m.Wanted == modelpb.Phase_PHASE_PAUSED:
		c.setPhase(m, modelpb.Phase_PHASE_PAUSED)
		return true
	case m.Wanted == modelpb.Phase_PHASE_HIBERNATED:
		c.hibernate(m)
		return true
	}
	return c.run(m)
}

func (c *Control) setPhase(m *machine, to modelpb.Phase) {
	m.Wanted, m.Waiting = to, nil
	c.phaseIs(m, to)
}

func (c *Control) phaseIs(m *machine, to modelpb.Phase) {
	from := m.Phase
	m.Phase = to
	c.happen(&clusterapi.Event{What: &clusterapi.Event_MachinePhase{MachinePhase: &clusterapi.MachinePhase{Machine: m.Id, From: from, To: to}}})
}

// leave takes a machine off its worker, whose room others may wait for.
func (c *Control) leave(m *machine) {
	m.On, m.Moving, m.Arriving, m.Waiting, m.Gently = nil, nil, nil, nil, nil
	c.kickAll()
}

// run brings a machine to PHASE_RUNNING.
func (c *Control) run(m *machine) bool {
	if m.Phase == modelpb.Phase_PHASE_PAUSED {
		c.setPhase(m, modelpb.Phase_PHASE_RUNNING)
		return true
	}
	if m.On == nil {
		// The machine was made with a worker. Started or woken, it waits for one when none has room.
		on, err := c.place(m.Needs, m.Shape, "", "")
		if err != nil {
			m.Waiting = proto.String("no worker has room for it")
			return false
		}
		m.On, m.Waiting = proto.String(on), nil
		return true
	}
	if m.from != nil && !m.from.captured {
		m.Waiting = proto.String("the point's memory is not taken yet") // the fake's own words
		return false
	}

	wakes := m.Phase == modelpb.Phase_PHASE_HIBERNATED
	guests, from := m.guests, m.from
	services := cloneServices(m.Inside.GetServices())
	life, cut := context.WithCancel(c.life)
	m.hostname = m.Name

	c.mu.Unlock()
	switch {
	case wakes:
		c.hook(sorted(guests), initpb.Hook_HOOK_AFTER_WAKE)
	default:
		guests = map[string]*guest{}
		if from != nil {
			// Its programs go on from the point with the configuration they had, so init does not
			// configure them again. Unverified. What Inside.Services changed since
			// comes after the start, as for any running machine.
			for _, name := range slices.Sorted(maps.Keys(from.memory)) {
				had := from.memory[name]
				guests[name] = c.newGuest(m.Id, &modelpb.UsesService{Service: name}, had.memory)
				guests[name].config = had.config
			}
			c.hook(sorted(guests), initpb.Hook_HOOK_AFTER_START_FROM_POINT)
			break
		}
		for _, use := range services {
			guests[use.GetService()] = c.startGuest(m.Id, use)
		}
	}
	c.mu.Lock()

	if there, ok := c.machines.get(m.Id); c.closed || !ok || there != m || m.Wanted != modelpb.Phase_PHASE_RUNNING {
		cut() // it was stopped meanwhile, and never ran
		return true
	}
	m.guests, m.from, m.life, m.cut = guests, nil, life, cut
	m.startedAt = m.Shape.GetMemory()
	m.Ended = nil
	c.setPhase(m, modelpb.Phase_PHASE_RUNNING)
	return true
}

// startGuest starts a service from nothing. Init may start the main command, and the cluster report the
// machine as running, before this is done; here the services come first. Unverified.
func (c *Control) startGuest(machine string, use *modelpb.UsesService) *guest {
	g := c.newGuest(machine, use, nil)
	c.configure(machine, g, initpb.Why_WHY_STARTED)
	return g
}

func (c *Control) stop(m *machine) {
	m.cutOff()
	m.guests, m.from = nil, nil
	c.failPoints(m, "its machine stopped before all of it was in the pool")
	c.setPhase(m, modelpb.Phase_PHASE_STOPPED)
	c.leave(m)
}

func (c *Control) hibernate(m *machine) {
	if m.Phase == modelpb.Phase_PHASE_RUNNING { // a paused machine cannot answer
		guests := m.sortedGuests()
		c.mu.Unlock()
		c.hook(guests, initpb.Hook_HOOK_BEFORE_CAPTURE)
		c.mu.Lock()
		if m.Wanted != modelpb.Phase_PHASE_HIBERNATED || c.closed {
			return
		}
	}
	m.cutOff()
	c.failPoints(m, "its machine hibernated before all of it was in the pool")
	c.setPhase(m, modelpb.Phase_PHASE_HIBERNATED)
	c.leave(m)
}

func (c *Control) commandEnded(m *machine) {
	how := m.ending
	m.ending = nil
	if m.Phase != modelpb.Phase_PHASE_RUNNING {
		return
	}
	stops := true
	switch m.Inside.GetRun().GetWhenItEnds() {
	case modelpb.WhenItEnds_WHEN_IT_ENDS_RESTART:
		stops = false
	case modelpb.WhenItEnds_WHEN_IT_ENDS_RESTART_ON_FAILURE:
		stops = how.code == 0 && how.signal == ""
	}
	if stops || c.endedOnRestart {
		m.Ended = &clusterpb.Placed_Code{Code: how.code}
		if how.signal != "" {
			m.Ended = &clusterpb.Placed_Signal{Signal: how.signal}
		}
	}
	if stops {
		c.stop(m)
	} else if c.endedOnRestart {
		c.happen(&clusterapi.Event{What: &clusterapi.Event_Changed{Changed: &clusterapi.Changed{Of: clusterapi.Changed_OF_MACHINE, Id: m.Id}}})
	}
}

// syncServices brings the services of a running machine to what Inside.Services last asked for.
func (c *Control) syncServices(m *machine) bool {
	wanted := map[string]*modelpb.UsesService{}
	for _, use := range m.Inside.GetServices() {
		wanted[use.GetService()] = use
	}
	for name := range m.guests {
		if wanted[name] == nil {
			delete(m.guests, name)
			return true
		}
	}
	for _, name := range slices.Sorted(maps.Keys(wanted)) {
		use, g := proto.CloneOf(wanted[name]), m.guests[name]
		if g != nil && g.config == configOf(use) {
			continue
		}
		c.mu.Unlock()
		if g == nil {
			g = c.startGuest(m.Id, use)
		} else {
			g.config = configOf(use) // only the machine's goroutine reads and writes it
			c.configure(m.Id, g, initpb.Why_WHY_CONFIG_CHANGED)
		}
		c.mu.Lock()
		if m.guests != nil {
			m.guests[name] = g
		}
		return true
	}
	return false
}

// takeMemory does what a worker does for the oldest capture that was asked of a machine.
func (c *Control) takeMemory(m *machine) {
	p, guests := m.captures[0], m.sortedGuests()
	phase := m.Phase
	c.mu.Unlock()
	if phase == modelpb.Phase_PHASE_RUNNING { // the docs have the hook for a running machine only
		c.hook(guests, initpb.Hook_HOOK_BEFORE_CAPTURE)
	}
	memory := map[string]held{}
	for _, g := range guests {
		had := held{config: g.config}
		if g.service != nil {
			had.memory = g.service.Memory()
		}
		memory[g.name] = had
	}
	c.mu.Lock()
	m.captures = m.captures[1:]
	p.memory, p.captured = memory, true
	// All of a hibernated machine is in the pool already.
	if p.Failed == nil && (c.readyAtOnce || phase == modelpb.Phase_PHASE_HIBERNATED) {
		c.pointReady(p)
	} else if c.readyAfter > 0 && !c.closed {
		c.running.Add(1)
		go c.readyLater(p)
	}
	c.kickAll()
}

// readyLater is AdvancePoint after a while.
func (c *Control) readyLater(p *point) {
	defer c.running.Done()
	timer := time.NewTimer(c.readyAfter)
	defer timer.Stop()
	select {
	case <-c.life.Done():
		return
	case <-timer.C:
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if there, ok := c.points.get(p.Id); ok && there == p && p.Failed == nil {
		c.pointReady(p)
	}
}

func sorted(guests map[string]*guest) []*guest { return (&machine{guests: guests}).sortedGuests() }

func cloneServices(services []*modelpb.UsesService) []*modelpb.UsesService {
	return (proto.CloneOf(&modelpb.Inside{Services: services})).GetServices()
}
