package fakecontrol

import (
	"context"
	"fmt"
	"maps"
	"strings"

	"google.golang.org/protobuf/proto"

	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	clusterapi "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/cluster"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// worker is a hypervisor host. All of them are x86-64.
type worker struct {
	name       string
	dead       bool
	membership clusterpb.Membership
	cpus       uint32
	memory     uint64
	inUse      uint64
	// overcommit is how many times its memory a worker may give to machines; no limit when 0.
	overcommit float64
}

func newWorker(name string) *worker {
	return &worker{name: name, cpus: 64, memory: 64 * gib, overcommit: 2}
}

// CapacityMemory gives every worker this much memory, and lets it give its machines at most overcommit
// times that. With overcommit 0 there is no such limit, as with overcommit = "disabled" on a cluster.
// Machines that wait for room are looked at again.
func (c *Control) CapacityMemory(bytes uint64, overcommit float64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, w := range c.workers {
		w.memory, w.overcommit = bytes, overcommit
	}
	c.kickAll()
}

// MemoryInUse says how much memory is in use on every worker, whatever the machines are. The fake
// measures nothing, so it is 0 until this is called.
func (c *Control) MemoryInUse(bytes uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, w := range c.workers {
		w.inUse = bytes
	}
	c.kickAll()
}

// LoseWorker makes a worker fail. Its machines stay on it in the phase they were last seen in, do not
// answer, and do nothing that is asked of them; see Stop for that. No machine is placed on it.
func (c *Control) LoseWorker(name string) {
	c.t.Helper()
	c.health(name, true)
}

// RestoreWorker brings a lost worker back with its machines as they were, as after a broken network. A
// server that was started again would start its machines from their disks, which the fake does not do.
func (c *Control) RestoreWorker(name string) {
	c.t.Helper()
	c.health(name, false)
}

// RebootWorker brings a lost worker back as a server that was started again does: nothing of its machines is left in
// its memory, and it starts those from their disks that are to run. That it says of them first that they are stopped
// is a guess.
func (c *Control) RebootWorker(name string) {
	c.t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.healthIs(name, false)
	for _, m := range c.machines.all() {
		if m.GetOn() == name && m.Phase == modelpb.Phase_PHASE_RUNNING {
			m.cutOff()
			m.guests = nil
			c.phaseIs(m, modelpb.Phase_PHASE_STOPPED)
		}
	}
	c.kickAll()
}

func (c *Control) health(name string, dead bool) {
	c.t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.healthIs(name, dead)
}

// healthIs is health with c.mu held.
func (c *Control) healthIs(name string, dead bool) {
	c.t.Helper()
	w := c.worker(name)
	if w == nil {
		c.t.Errorf("fakecontrol: there is no worker %q", name)
		return
	}
	if w.dead == dead {
		return
	}
	w.dead = dead
	maps.DeleteFunc(c.held, func(_, worker string) bool { return worker == name && !dead })
	to := clusterapi.NodeHealth_TO_ALIVE
	if dead {
		to = clusterapi.NodeHealth_TO_DEAD
	}
	for _, m := range c.machines.all() {
		if m.GetOn() != name || m.life == nil {
			continue
		}
		m.cutOff() // the calls that are under way get no answer
		m.life, m.cut = context.WithCancel(c.life)
	}
	c.happen(&clusterapi.Event{What: &clusterapi.Event_NodeHealth{NodeHealth: &clusterapi.NodeHealth{Node: name, To: to}}})
	c.kickAll()
}

func (c *Control) worker(name string) *worker {
	for _, w := range c.workers {
		if w.name == name {
			return w
		}
	}
	return nil
}

// given is the memory of the machines on a worker, and of those on their way to it.
func (c *Control) given(w *worker) uint64 {
	var sum uint64
	for _, m := range c.machines.all() {
		if m.GetOn() == w.name || m.GetMoving() == w.name {
			sum += m.Shape.GetMemory()
		}
	}
	return sum
}

// lacks says why a worker cannot give more memory to a machine with cpus processors, and "" when it
// can. Only "is full" is a word of the docs.
func (c *Control) lacks(w *worker, cpus uint32, more uint64) string {
	switch {
	case w.dead:
		return "is dead"
	case w.membership != clusterpb.Membership_MEMBERSHIP_SERVING:
		return "is drained"
	case w.cpus < cpus:
		return "has too few processors"
	case more > w.memory || w.inUse > w.memory-more:
		return "is full"
	case w.overcommit > 0 && float64(c.given(w)+more) > float64(w.memory)*w.overcommit:
		return "is full"
	}
	return ""
}

// place picks a worker as the docs say: of those that can take the machine, the one that has given the
// least of its memory, and the first of those that are equal. named, when not empty, is the only one
// that will do, and except the only one that will not.
func (c *Control) place(needs *modelpb.Needs, shape *modelpb.Shape, named, except string) (string, error) {
	if named != "" && c.worker(named) == nil {
		return "", noSuchNode(named)
	}
	architecture := strings.ReplaceAll(strings.ToLower(strings.TrimPrefix(needs.GetArchitecture().String(), "ARCHITECTURE_")), "_", "-")
	if needs.GetArchitecture() != modelpb.Architecture_ARCHITECTURE_X86_64 {
		return "", NoRoom(fmt.Sprintf("no worker of %s is a member", architecture))
	}
	var best *worker
	var least float64
	var why []string
	for _, w := range c.workers {
		if w.name == except || (named != "" && w.name != named) {
			continue
		}
		if lack := c.lacks(w, shape.GetCpus(), shape.GetMemory()); lack != "" {
			why = append(why, w.name+" "+lack)
			continue
		}
		if share := float64(c.given(w)) / float64(w.memory); best == nil || share < least {
			best, least = w, share
		}
	}
	if best == nil {
		return "", NoRoom(fmt.Sprintf("no worker of %s can take the machine: %s", architecture, strings.Join(why, ", ")))
	}
	return best.name, nil
}

// pinned is a pin as the fake keeps it: every worker has all of it at once, as there is no pool to
// bring it from.
func (c *Control) pinned(on []string) (*modelpb.Pinned, error) {
	for _, name := range on {
		if c.worker(name) == nil {
			return nil, noSuchNode(name)
		}
	}
	made := &modelpb.Pinned{On: on, To: on, Workers: uint32(len(on))}
	if len(on) == 0 {
		for _, w := range c.workers {
			made.On = append(made.On, w.name)
		}
		made.Workers = uint32(len(made.On))
	}
	return proto.CloneOf(made), nil
}
