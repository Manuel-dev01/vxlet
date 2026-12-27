// Ported in part from virtax v0.1.18, sdk/typescript/src/testing/control.ts.
// Copyright the virtax authors, licensed under the Apache License, Version 2.0; see
// ../../proto/LICENSE-Apache-2.0.txt. Changed: rewritten in Go. Beyond the original, it refuses a boot
// disk that is not ready, a device the point does not have, a failed point, a secret that is not there
// and a machine that no worker has room for, as the docs say control does.

package fakecontrol

import (
	"context"
	"fmt"
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	clusterapi "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/cluster"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

const (
	bootBlock  = "boot"
	memoryStep = 128 << 20
)

// machineServer has no Console or Back: vxlet does not call them.
type machineServer struct {
	machinepb.UnimplementedMachineServer
	*Control
}

func (c *Control) machine(id string) (*machine, error) {
	if m, ok := c.machines.get(id); ok {
		return m, nil
	}
	return nil, noSuchMachine(id)
}

// settled is a machine that is in one of the phases and heading nowhere else.
func (c *Control) settled(id string, in ...modelpb.Phase) (*machine, error) {
	m, err := c.machine(id)
	if err != nil {
		return nil, err
	}
	if m.Phase != m.Wanted || !slices.Contains(in, m.Phase) {
		return nil, wrongPhase(m)
	}
	return m, nil
}

func (s machineServer) Create(_ context.Context, r *machinepb.CreateRequest) (*clusterpb.Placed, error) {
	if r.GetStart().GetFrom() == nil {
		return nil, notGiven("start")
	}
	for i, device := range r.GetDevices() {
		if err := netWithin(device.GetNet(), fmt.Sprintf("devices[%d].net", i)); err != nil {
			return nil, err
		}
	}
	if err := within(r.GetDescribed()); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	m := &machine{Placed: &clusterpb.Placed{Made: now(), Wanted: modelpb.Phase_PHASE_RUNNING}}
	var boot string
	var err error
	switch from := r.GetStart().GetFrom().(type) {
	case *modelpb.Start_Point:
		boot, err = from.Point.GetDisk(), s.fromPoint(m, r, from.Point.GetPoint())
	case *modelpb.Start_Oci:
		boot, err = from.Oci.GetDisk(), s.fromDisk(m, r, from.Oci.GetDisk(), from.Oci.GetSize())
		if err == nil {
			m.Inside, err = s.inside(from.Oci)
		}
	case *modelpb.Start_Efi:
		boot, err = from.Efi.GetDisk(), s.fromDisk(m, r, from.Efi.GetDisk(), from.Efi.GetSize())
		m.Shape.Kind = modelpb.Kind_KIND_EFI
	}
	if err != nil {
		return nil, err
	}

	devices := append([]*modelpb.Device{{Kind: &modelpb.Device_Block{Block: &modelpb.BlockDevice{Name: bootBlock, Disk: boot}}}}, r.GetDevices()...)
	for _, device := range devices {
		if name := nameOf(device); find(m.Shape, name) != nil {
			return nil, failure(client.Invalid, "two devices of a machine have the same name", &modelpb.NameTwice{Name: name})
		}
		if err := s.plug(m, device); err != nil {
			return nil, err
		}
	}

	named := r.GetOn()
	if m.from != nil && !m.from.Ready {
		// Only the worker the point was captured on has it. What control says when that one is full is
		// unverified.
		if named != "" && named != m.from.on || m.from.on == "" {
			return nil, pointNotReady(m.from.Id)
		}
		named = m.from.on
	}
	on, err := s.place(m.Needs, m.Shape, named, "")
	if err != nil {
		return nil, err
	}
	m.Id, m.On = s.id("mch"), proto.String(on)
	s.machines.put(m.Id, m)
	s.happen(&clusterapi.Event{What: &clusterapi.Event_MachineCreated{MachineCreated: &clusterapi.MachineCreated{Machine: m.Id}}})
	// The answer has the addresses already. The machine is not running in
	// it, as reference_api shows.
	answer := proto.CloneOf(m.Placed)
	s.kick(m)
	return answer, nil
}

// fromDisk gives a machine its size and its names.
func (c *Control) fromDisk(m *machine, r *machinepb.CreateRequest, boot string, size *modelpb.Size) error {
	// First, so that a disk that failed is not taken for one with nothing to run.
	d, err := c.usable(boot, nil)
	if err != nil {
		return err
	}
	described, err := describe(r.GetDescribed())
	if err != nil {
		return err
	}
	m.Name, m.Labels, m.Tags = described.name, described.labels, described.tags
	// The defaults of 1 processor and 1 GiB are the clients', not the API's. Unverified.
	if size.GetCpus() == 0 {
		return notGiven("size.cpus")
	}
	if size.GetMemory() == 0 {
		return notGiven("size.memory")
	}
	most := &modelpb.Most{Cpus: size.GetCpus(), Memory: size.GetMemory()}
	if size.GetMost().GetCpus() > most.Cpus {
		most.Cpus = size.GetMost().GetCpus()
	}
	if given := size.GetMost().GetMemory(); given > most.Memory {
		most.Memory += (given - most.Memory) / memoryStep * memoryStep
	}
	m.Shape = &modelpb.Shape{Cpus: size.GetCpus(), Memory: size.GetMemory(), Most: most}
	m.Needs = &modelpb.Needs{Architecture: d.GetArchitecture()}
	return nil
}

// fromPoint gives a fork what it takes from the point: the kind, the size, what it runs, and the labels
// unless others are given. The devices have to be the point's, by name.
func (c *Control) fromPoint(m *machine, r *machinepb.CreateRequest, id string) error {
	p, err := c.point(id)
	if err != nil {
		return err
	}
	if p.Failed != nil {
		return failure(client.Conflict, "the point could not be kept, and never becomes ready", &modelpb.PointFailed{Point: id, Why: p.GetFailed()})
	}
	described, err := inherit(r.GetDescribed(), p.Point)
	if err != nil {
		return err
	}
	m.Name, m.Labels, m.Tags = described.name, described.labels, described.tags
	m.Shape = proto.CloneOf(p.Shape)
	m.Shape.Devices = nil
	m.Inside, m.Needs, m.from = proto.CloneOf(p.inside), proto.CloneOf(p.Needs), p
	// Unverified: a store that was removed since the capture. A point does not hold it.
	if err := c.environmentThere(m.Inside.GetEnvironment()); err != nil {
		return err
	}

	given := map[string]*modelpb.Device{}
	for _, device := range r.GetDevices() {
		name := nameOf(device)
		if name == bootBlock {
			continue // twice, which the caller of this finds
		}
		given[name] = device
		// The TypeScript fake lets a device through that the point does not have. The docs say that a
		// fork "matches its devices to the point's by name, and refuses anything else".
		if has := find(p.Shape, name); has == nil || (has.GetNet() == nil) != (device.GetNet() == nil) {
			return mismatch(name)
		}
	}
	for _, device := range p.Shape.GetDevices() {
		name := nameOf(device)
		if name != bootBlock && given[name] == nil {
			return mismatch(name)
		}
		if block := given[name].GetBlock(); block != nil && block.MountAt == nil {
			block.MountAt = device.GetBlock().MountAt // it is mounted there in the point's memory
		}
	}
	return nil
}

// inside is what an oci machine runs: what the request says, and what the image says for the rest.
func (c *Control) inside(from *modelpb.FromOci) (*modelpb.Inside, error) {
	d, err := c.disk(from.GetDisk())
	if err != nil {
		return nil, err
	}
	made := proto.CloneOf(from.GetInside())
	if made == nil {
		made = &modelpb.Inside{}
	}
	if made.Run == nil {
		made.Run = &modelpb.Run{}
	}
	if made.Environment == nil {
		made.Environment = &modelpb.Environment{}
	}
	run, says := made.Run, d.GetSays()
	if len(run.Command) == 0 {
		run.Command = says.GetCommand()
	}
	if len(run.Command) == 0 {
		return nil, failure(client.Invalid, "no command was given, and the boot disk was not made from an image that says what to run",
			&modelpb.NothingToRun{Disk: from.GetDisk()})
	}
	if len(run.Args) == 0 {
		// Also when a command is given, as in the TypeScript fake. Kubernetes drops the image's arguments
		// then, so vxlet has to send its own.
		run.Args = says.GetArgs()
	}
	if run.Workdir == nil && says != nil {
		run.Workdir = says.Workdir
	}
	if run.User == nil && says != nil {
		run.User = says.User
	}
	if run.StopSignal == nil && says != nil {
		run.StopSignal = says.StopSignal
	}
	if err := c.servicesThere(made.Services); err != nil {
		return nil, err
	}
	return made, c.environmentThere(made.Environment)
}

func (c *Control) servicesThere(services []*modelpb.UsesService) error {
	for _, use := range services {
		if _, ok := c.services[use.GetService()]; !ok {
			return failure(client.Missing, "the configuration has no such guest service", &clusterpb.NoSuchGuestService{Service: use.GetService()})
		}
	}
	return nil
}

func nameOf(device *modelpb.Device) string {
	if block := device.GetBlock(); block != nil {
		return block.GetName()
	}
	return device.GetNet().GetName()
}

func find(shape *modelpb.Shape, name string) *modelpb.Device {
	for _, device := range shape.GetDevices() {
		if nameOf(device) == name {
			return device
		}
	}
	return nil
}

func (m *machine) net(name string) (*modelpb.NetDevice, error) {
	if net := find(m.Shape, name).GetNet(); net != nil {
		return net, nil
	}
	return nil, noSuchDevice(name)
}

// plug adds a device to a machine that is already there or is being made. It changes nothing else.
func (c *Control) plug(m *machine, device *modelpb.Device) error {
	made := proto.CloneOf(device)
	if block := made.GetBlock(); block != nil {
		if _, err := c.usable(block.GetDisk(), m); err != nil {
			return err
		}
	} else if net := made.GetNet(); net != nil {
		if err := c.giveAddress(m, net); err != nil {
			return err
		}
		if net.Egress == nil {
			net.Egress = &modelpb.Egress{Egress: &modelpb.Egress_Everything{Everything: true}}
		}
	} else {
		return notGiven("device.kind")
	}
	m.Shape.Devices = append(m.Shape.Devices, made)
	return nil
}

// usable is a disk that a machine can have as a block. also is as for userOf.
func (c *Control) usable(id string, also *machine) (*modelpb.Disk, error) {
	d, err := c.disk(id)
	if err != nil {
		return nil, err
	}
	switch {
	case d.GetFrozen():
		return nil, diskFrozen(d.Id)
	case d.Failed != nil:
		return nil, neverReady(d.Id, d.GetFailed())
	case !d.GetReady():
		return nil, diskNotReady(d.Id)
	}
	if user := c.userOf(d.Id, also); user != nil {
		return nil, diskInUse(d.Id, user.Id)
	}
	return d, nil
}

// userOf is the machine that has a disk as a block. also is one that is being made.
func (c *Control) userOf(disk string, also *machine) *machine {
	has := func(device *modelpb.Device) bool {
		return device.GetBlock() != nil && device.GetBlock().GetDisk() == disk
	}
	if also != nil && slices.ContainsFunc(also.Shape.GetDevices(), has) {
		return also
	}
	for _, m := range c.machines.all() {
		if slices.ContainsFunc(m.Shape.GetDevices(), has) {
			return m
		}
	}
	return nil
}

func (s machineServer) Get(_ context.Context, r *machinepb.GetRequest) (*clusterpb.Placed, error) {
	return s.change(r.GetMachine(), func(*machine) error { return nil })
}

func (s machineServer) List(_ context.Context, r *machinepb.ListRequest) (*machinepb.ListAnswer, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	answer := &machinepb.ListAnswer{}
	for _, m := range s.machines.all() {
		devices := m.Shape.GetDevices()
		switch {
		case !matches(m, r.GetMatching()),
			r.On != nil && m.GetOn() != r.GetOn(),
			r.Phase != nil && m.Phase != r.GetPhase(),
			r.Kind != nil && m.Shape.GetKind() != r.GetKind(),
			r.Network != nil && !slices.ContainsFunc(devices, func(d *modelpb.Device) bool { return d.GetNet().GetNetwork() == r.GetNetwork() }),
			r.Disk != nil && !slices.ContainsFunc(devices, func(d *modelpb.Device) bool { return d.GetBlock().GetDisk() == r.GetDisk() }):
			continue
		}
		answer.Machines = append(answer.Machines, proto.CloneOf(m.Placed))
	}
	return answer, nil
}

// change makes a change to a machine that is done at once, and answers the machine after it.
func (c *Control) change(id string, do func(*machine) error) (*clusterpb.Placed, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	m, err := c.machine(id)
	if err != nil {
		return nil, err
	}
	if err := do(m); err != nil {
		return nil, err
	}
	return proto.CloneOf(m.Placed), nil
}

func (s machineServer) Update(_ context.Context, r *machinepb.UpdateRequest) (*clusterpb.Placed, error) {
	return s.change(r.GetMachine(), func(m *machine) error {
		return redescribe(r.GetDescribed(), &m.Name, &m.Labels, &m.Tags)
	})
}

func (s machineServer) Remove(_ context.Context, r *machinepb.RemoveRequest) (*machinepb.RemoveAnswer, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	m, err := s.settled(r.GetMachine(), modelpb.Phase_PHASE_STOPPED, modelpb.Phase_PHASE_HIBERNATED)
	if err != nil {
		return nil, err
	}
	answer := &machinepb.RemoveAnswer{Removed: m.Id}
	for _, device := range m.Shape.GetDevices() { // the boot block is the first
		if block := device.GetBlock(); block != nil {
			answer.Left = append(answer.Left, block.GetDisk())
		}
	}
	m.cutOff()
	s.failPoints(m, "its machine was removed before all of it was in the pool")
	s.machines.remove(m.Id)
	s.letPortsGo(m.Id)
	s.happen(&clusterapi.Event{What: &clusterapi.Event_MachineRemoved{MachineRemoved: &clusterapi.MachineRemoved{Machine: m.Id}}})
	s.kickAll()
	return answer, nil
}

// want asks for another phase. An operation that the machine is already on its way to is refused like
// any other that its phase does not allow; what control does then is unverified.
func (c *Control) want(id string, to modelpb.Phase, from ...modelpb.Phase) (*clusterpb.Wanted, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	m, err := c.settled(id, from...)
	if err != nil {
		return nil, err
	}
	if m.Moving != nil || m.Arriving != nil {
		return nil, wrongPhase(m)
	}
	m.Wanted = to
	c.kick(m)
	return &clusterpb.Wanted{Machine: m.Id, Wanted: to}, nil
}

func (s machineServer) Start(_ context.Context, r *machinepb.StartRequest) (*clusterpb.Wanted, error) {
	return s.want(r.GetMachine(), modelpb.Phase_PHASE_RUNNING, modelpb.Phase_PHASE_STOPPED)
}

func (s machineServer) Pause(_ context.Context, r *machinepb.PauseRequest) (*clusterpb.Wanted, error) {
	return s.want(r.GetMachine(), modelpb.Phase_PHASE_PAUSED, modelpb.Phase_PHASE_RUNNING)
}

func (s machineServer) Resume(_ context.Context, r *machinepb.ResumeRequest) (*clusterpb.Wanted, error) {
	return s.want(r.GetMachine(), modelpb.Phase_PHASE_RUNNING, modelpb.Phase_PHASE_PAUSED)
}

func (s machineServer) Hibernate(_ context.Context, r *machinepb.HibernateRequest) (*clusterpb.Wanted, error) {
	return s.want(r.GetMachine(), modelpb.Phase_PHASE_HIBERNATED, modelpb.Phase_PHASE_RUNNING, modelpb.Phase_PHASE_PAUSED)
}

func (s machineServer) Wake(_ context.Context, r *machinepb.WakeRequest) (*clusterpb.Wanted, error) {
	return s.want(r.GetMachine(), modelpb.Phase_PHASE_RUNNING, modelpb.Phase_PHASE_HIBERNATED)
}

// Stop is taken in any phase, and calls back a start that is under way. The command ends at once,
// whatever the grace: the fake only says it back, as gently, which is a guess at what that field is.
//
// A machine on a dead worker can be stopped and then removed at once, as was seen with virtax 0.1.22, though nobody knows
// whether it runs. That it is told to be stopped in between is a guess. The worker keeps its disks until it is back.
func (s machineServer) Stop(_ context.Context, r *machinepb.StopRequest) (*clusterpb.Wanted, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	m, err := s.machine(r.GetMachine())
	if err != nil {
		return nil, err
	}
	m.Wanted, m.Waiting, m.Gently = modelpb.Phase_PHASE_STOPPED, nil, nil
	s.callOff(m, "the machine is wanted stopped") // the fake's own words
	if !r.GetForce() {
		m.Gently = r.Grace
	}
	if w := s.worker(m.GetOn()); w != nil && w.dead && m.Phase != modelpb.Phase_PHASE_STOPPED {
		for _, device := range m.Shape.GetDevices() {
			if disk := device.GetBlock().GetDisk(); disk != "" {
				s.held[disk] = w.name
			}
		}
		s.stop(m)
	}
	answer := &clusterpb.Wanted{Machine: m.Id, Wanted: m.Wanted, Gently: m.Gently}
	s.kick(m)
	return answer, nil
}

func (s machineServer) Capture(_ context.Context, r *machinepb.CaptureRequest) (*modelpb.Point, error) {
	if err := within(r.GetDescribed()); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	m, err := s.settled(r.GetMachine(), modelpb.Phase_PHASE_RUNNING, modelpb.Phase_PHASE_PAUSED, modelpb.Phase_PHASE_HIBERNATED)
	if err != nil {
		return nil, err
	}
	if m.Moving != nil || m.Arriving != nil {
		return nil, failure(client.Conflict, "another worker has not let the disk go yet",
			&modelpb.DiskNotLetGo{Disk: find(m.Shape, bootBlock).GetBlock().GetDisk(), Worker: m.GetOn()})
	}
	described, err := inherit(r.GetDescribed(), m.Placed)
	if err != nil {
		return nil, err
	}
	p := &point{
		Point: &modelpb.Point{
			Id: s.id("pnt"), Of: m.Id, Shape: proto.CloneOf(m.Shape), Made: now(), Needs: proto.CloneOf(m.Needs),
			Name: described.name, Labels: described.labels, Tags: described.tags,
		},
		inside: proto.CloneOf(m.Inside),
		on:     m.GetOn(),
	}
	for _, device := range m.Shape.GetDevices() {
		block := device.GetBlock()
		if block == nil {
			continue
		}
		source, err := s.disk(block.GetDisk())
		if err != nil {
			return nil, err
		}
		// The frozen disk keeps the name and the labels of the disk it is of, as in the TypeScript fake.
		// So a List by label finds both, unless it asks for frozen or not. Unverified.
		frozen := proto.CloneOf(source)
		frozen.Id, frozen.Frozen, frozen.Ready, frozen.Pinned, frozen.Made = s.id("dsk"), true, false, nil, now()
		s.disks.put(frozen.Id, frozen)
		p.Disks = append(p.Disks, &modelpb.PointDisk{Name: block.GetName(), Disk: frozen.Id})
	}
	s.points.put(p.Id, p)
	s.happen(&clusterapi.Event{What: &clusterapi.Event_PointCaptured{PointCaptured: &clusterapi.PointCaptured{Point: p.Id, Of: m.Id}}})
	answer := proto.CloneOf(p.Point)
	// The worker takes the memory after this answer, so what the machine does meanwhile is in the point.
	m.captures = append(m.captures, p)
	s.kick(m)
	return answer, nil
}

func (s machineServer) Move(_ context.Context, r *machinepb.MoveRequest) (*clusterpb.Placed, error) {
	if r.HeldStillAtMost != nil && r.GetHeldStillAtMost() <= 0 {
		return nil, failure(client.Invalid, "the longest a machine may be held still is more than nothing", &machinepb.NotASpan{HeldStillAtMost: r.GetHeldStillAtMost()})
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	m, err := s.settled(r.GetMachine(), modelpb.Phase_PHASE_RUNNING, modelpb.Phase_PHASE_PAUSED)
	if err != nil {
		return nil, err
	}
	if m.Moving != nil || m.Arriving != nil {
		return nil, wrongPhase(m)
	}
	if r.GetTo() == m.GetOn() { // which "does nothing"
		return proto.CloneOf(m.Placed), nil
	}
	to, err := s.place(m.Needs, m.Shape, r.GetTo(), m.GetOn())
	if err != nil {
		return nil, err
	}
	m.Moving, m.move = proto.String(to), &move{from: m.GetOn(), to: to}
	m.move.say(machinepb.MoveProgress_STEP_PREPARING)
	if r.HeldStillAtMost != nil {
		m.HeldStillAtMost = proto.Uint64(uint64(r.GetHeldStillAtMost()))
	}
	answer := proto.CloneOf(m.Placed)
	s.kick(m)
	return answer, nil
}

func (s machineServer) Resize(_ context.Context, r *machinepb.ResizeRequest) (*clusterpb.Placed, error) {
	return s.change(r.GetMachine(), func(m *machine) error {
		if m.Phase != modelpb.Phase_PHASE_RUNNING || m.Wanted != m.Phase || m.Moving != nil || m.Arriving != nil {
			return wrongPhase(m)
		}
		cpus, memory, most := m.Shape.GetCpus(), m.Shape.GetMemory(), m.Shape.GetMost()
		if r.Cpus != nil {
			cpus = r.GetCpus()
		}
		if r.Memory != nil {
			memory = r.GetMemory()
		}
		if cpus > most.GetCpus() || memory > most.GetMemory() {
			return failure(client.Invalid, "more than the machine can be grown to", &modelpb.OverMost{Most: proto.CloneOf(most)})
		}
		// Steps count from what it started with, up and down.
		if off := (int64(memory) - int64(m.startedAt)) % memoryStep; off != 0 {
			if off < 0 {
				off += memoryStep
			}
			below := memory - uint64(off)
			return failure(client.Invalid, "a running machine's memory changes in steps of 128 MiB from what it started with",
				&modelpb.NotAStep{Below: below, Above: proto.Uint64(below + memoryStep)})
		}
		if had := m.Shape.GetMemory(); memory > had {
			w := s.worker(m.GetOn())
			if lack := s.lacks(w, cpus, memory-had); lack != "" {
				return NoRoom(w.name + " " + lack) // unverified
			}
		}
		m.Shape.Cpus, m.Shape.Memory = cpus, memory
		s.kickAll()
		return nil
	})
}

func (s machineServer) Plug(_ context.Context, r *machinepb.PlugRequest) (*clusterpb.Placed, error) {
	if err := netWithin(r.GetDevice().GetNet(), "device.net"); err != nil {
		return nil, err
	}
	return s.change(r.GetMachine(), func(m *machine) error {
		if name := nameOf(r.GetDevice()); find(m.Shape, name) != nil {
			return failure(client.Conflict, "the machine has a block or a net of this name already", &modelpb.NameInUse{Name: name})
		}
		return s.plug(m, r.GetDevice())
	})
}

func (s machineServer) Unplug(_ context.Context, r *machinepb.UnplugRequest) (*clusterpb.Placed, error) {
	return s.change(r.GetMachine(), func(m *machine) error {
		if r.GetName() == bootBlock {
			return failure(client.Conflict, "a machine cannot lose the block it starts from", &modelpb.BootBlockStays{Block: bootBlock})
		}
		gone := find(m.Shape, r.GetName())
		if gone == nil {
			return noSuchDevice(r.GetName())
		}
		m.Shape.Devices = slices.DeleteFunc(m.Shape.Devices, func(d *modelpb.Device) bool { return d == gone })
		return nil
	})
}

func (s machineServer) Egress(_ context.Context, r *machinepb.EgressRequest) (*clusterpb.Placed, error) {
	if err := egressWithin(r.GetEgress()); err != nil {
		return nil, err
	}
	return s.change(r.GetMachine(), func(m *machine) error {
		net, err := m.net(r.GetNet())
		if err == nil {
			net.Egress = r.GetEgress()
		}
		return err
	})
}

func (s machineServer) Names(_ context.Context, r *machinepb.NamesRequest) (*clusterpb.Placed, error) {
	names, err := namesWithin(r.GetNames())
	if err != nil {
		return nil, err
	}
	return s.change(r.GetMachine(), func(m *machine) error {
		net, err := m.net(r.GetNet())
		if err == nil {
			net.Names = names
		}
		return err
	})
}
