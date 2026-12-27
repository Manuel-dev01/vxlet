package fakecontrol

import (
	"context"
	"net/netip"
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	portpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/port"
	rangepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/range"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// PublicAddress is the one address of the range "ports" that a cluster has unless a test says otherwise.
const PublicAddress = "203.0.113.10"

// Ranges replaces the ranges that the cluster's configuration has. Without it there are two, as in the documentation's
// configuration for one server: "ports", which gives out 30000 to 32767 of PublicAddress, and "hosts".
func Ranges(ranges ...*clusterpb.Range) Option {
	return func(c *Control) { c.ranges = ranges }
}

func ranges() []*clusterpb.Range {
	return []*clusterpb.Range{
		{Name: "ports", Use: clusterpb.RangeUse_RANGE_USE_PORTS, Blocks: []string{PublicAddress + "/32"}, Only: []*modelpb.PortRange{{From: 30000, To: 32767}}},
		{Name: "hosts", Use: clusterpb.RangeUse_RANGE_USE_HOSTS, Blocks: []string{PublicAddress + "/32"}},
	}
}

// Knock says where a packet that comes from outside to a public port gets: the machine and the port on it. It is
// false when the packet is dropped, as the port is nobody's, leads nowhere or to a machine that does not run or whose
// worker is lost, or does not let the caller in.
func (c *Control) Knock(from string, protocol clusterpb.Protocol, to netip.AddrPort) (machine string, port uint32, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	caller, err := netip.ParseAddr(from)
	if err != nil {
		c.t.Errorf("fakecontrol: Knock: %v", err)
		return "", 0, false
	}
	p := c.holder(protocol, to.Addr().String(), uint32(to.Port()))
	if p == nil || p.To == nil || len(p.From) > 0 && !slices.ContainsFunc(p.From, func(block string) bool { return netip.MustParsePrefix(block).Contains(caller) }) {
		return "", 0, false
	}
	m, there := c.machines.get(p.To.GetMachine())
	if !there || m.Phase != modelpb.Phase_PHASE_RUNNING {
		return "", 0, false
	}
	if w := c.worker(m.GetOn()); w != nil && w.dead {
		return "", 0, false
	}
	return m.Id, p.To.GetPort(), true
}

type rangeServer struct {
	rangepb.UnimplementedRangeServer
	*Control
}

func (c *Control) portRange(name string) (*clusterpb.Range, error) {
	for _, one := range c.ranges {
		if one.GetName() == name {
			return one, nil
		}
	}
	return nil, failure(client.Missing, "no such range", &clusterpb.NoSuchRange{Range: name})
}

func (s rangeServer) Get(_ context.Context, r *rangepb.GetRequest) (*clusterpb.Range, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	one, err := s.portRange(r.GetRange())
	return proto.CloneOf(one), err
}

func (s rangeServer) List(context.Context, *rangepb.ListRequest) (*rangepb.ListAnswer, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	answer := &rangepb.ListAnswer{}
	for _, one := range s.ranges {
		answer.Ranges = append(answer.Ranges, proto.CloneOf(one))
	}
	return answer, nil
}

type portServer struct {
	portpb.UnimplementedPortServer
	*Control
}

func (c *Control) port(id string) (*clusterpb.PublicPort, error) {
	if p, ok := c.ports.get(id); ok {
		return p, nil
	}
	return nil, failure(client.Missing, "no such public port", &clusterpb.NoSuchPort{Port: id})
}

func (c *Control) holder(protocol clusterpb.Protocol, address string, number uint32) *clusterpb.PublicPort {
	for _, p := range c.ports.all() {
		if p.GetProtocol() == protocol && p.GetAddress() == address && p.GetPort() == number {
			return p
		}
	}
	return nil
}

// portTo checks where a port is to lead. Without a target it leads nowhere, as the documentation says of a port that
// is routed without one. That a port can be allocated so is unverified.
func (c *Control) portTo(to *clusterpb.Target) (*clusterpb.Target, error) {
	if to == nil {
		return nil, nil
	}
	m, ok := c.machines.get(to.GetMachine())
	if !ok {
		return nil, noSuchMachine(to.GetMachine())
	}
	if !slices.ContainsFunc(m.Shape.GetDevices(), func(d *modelpb.Device) bool { return d.GetNet() != nil && d.GetNet().GetName() == to.GetNet() }) {
		return nil, noSuchDevice(to.GetNet())
	}
	if to.GetPort() < 1 || to.GetPort() > 65535 {
		return nil, notAPort(to.GetPort())
	}
	return proto.CloneOf(to), nil
}

func notAPort(number uint32) error {
	return failure(client.Invalid, "this is not a port", &portpb.NotAPort{Port: proto.Uint32(number)})
}

// blocks checks who is let in. Nobody named is everybody.
func blocks(from *modelpb.AddressBlocks) ([]string, error) {
	for _, one := range from.GetBlocks() {
		if _, err := netip.ParsePrefix(one); err != nil {
			return nil, failure(client.Invalid, "this is not a block of addresses", &clusterpb.NotABlock{Block: one})
		}
	}
	return slices.Clone(from.GetBlocks()), nil
}

// Allocate tries the numbers and addresses in order where virtax takes one at random.
func (s portServer) Allocate(_ context.Context, r *portpb.AllocateRequest) (*clusterpb.PublicPort, error) {
	about, err := describe(r.GetDescribed())
	if err != nil {
		return nil, err
	}
	from, err := blocks(r.GetFrom())
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	in, err := s.portRange(r.GetRange())
	if err != nil {
		return nil, err
	}
	if in.GetUse() != clusterpb.RangeUse_RANGE_USE_PORTS {
		return nil, failure(client.Invalid, "the range's addresses are for hosts, and none of their ports is given out", &clusterpb.NotForPorts{Range: in.GetName()})
	}
	to, err := s.portTo(r.GetTo())
	if err != nil {
		return nil, err
	}
	var held []string
	for _, block := range in.GetBlocks() {
		prefix := netip.MustParsePrefix(block)
		for at := prefix.Masked().Addr(); prefix.Contains(at); at = at.Next() {
			held = append(held, at.String())
		}
	}
	if r.Address != nil {
		if !slices.Contains(held, r.GetAddress()) {
			return nil, failure(client.Invalid, "the address is not one of the range's", &clusterpb.NotInRange{Address: r.GetAddress()})
		}
		held = []string{r.GetAddress()}
	}
	asked := &modelpb.PortRange{From: 1, To: 65535}
	one, exact := r.GetPort().GetPortOrRange().(*modelpb.PortOrRange_Port)
	if exact {
		if one.Port < 1 || one.Port > 65535 {
			return nil, notAPort(one.Port)
		}
		asked = &modelpb.PortRange{From: one.Port, To: one.Port}
	} else if span := r.GetPort().GetPorts(); span != nil {
		if span.GetFrom() < 1 || span.GetTo() > 65535 || span.GetTo() < span.GetFrom() {
			return nil, failure(client.Invalid, "this is not a port", &portpb.NotAPort{Ports: span})
		}
		asked = span
	}
	given := func(number uint32) bool {
		return len(in.GetOnly()) == 0 || slices.ContainsFunc(in.GetOnly(), func(span *modelpb.PortRange) bool {
			return span.GetFrom() <= number && number <= span.GetTo()
		})
	}
	if exact && !given(one.Port) {
		return nil, failure(client.Invalid, "the range never gives out this port", &clusterpb.PortNotGiven{Range: in.GetName(), Port: one.Port})
	}
	for number := asked.GetFrom(); number <= asked.GetTo(); number++ {
		for _, address := range held {
			if !given(number) || s.holder(r.GetProtocol(), address, number) != nil {
				continue
			}
			p := &clusterpb.PublicPort{
				Id: s.id("prt"), Range: in.GetName(), Address: address, Port: number, Protocol: r.GetProtocol(), To: to, From: from,
				Name: about.name, Labels: about.labels, Tags: about.tags, Made: now(),
			}
			s.ports.put(p.Id, p)
			s.touch()
			return proto.CloneOf(p), nil
		}
	}
	if exact {
		return nil, failure(client.Conflict, "the port is taken", &clusterpb.PortTaken{Port: one.Port, Address: r.Address})
	}
	return nil, failure(client.Exhausted, "no port is free", &clusterpb.NoFreePort{Address: r.Address})
}

func (s portServer) Get(_ context.Context, r *portpb.GetRequest) (*clusterpb.PublicPort, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, err := s.port(r.GetPort())
	return proto.CloneOf(p), err
}

func (s portServer) List(_ context.Context, r *portpb.ListRequest) (*portpb.ListAnswer, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	answer := &portpb.ListAnswer{}
	for _, p := range s.ports.all() {
		if (r.Range == nil || p.GetRange() == r.GetRange()) && (r.Machine == nil || p.GetTo().GetMachine() == r.GetMachine()) && matches(p, r.GetMatching()) {
			answer.Ports = append(answer.Ports, proto.CloneOf(p))
		}
	}
	return answer, nil
}

// change changes a port, unless that fails.
func (s portServer) change(id string, how func(*clusterpb.PublicPort) error) (*clusterpb.PublicPort, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, err := s.port(id)
	if err == nil {
		err = how(p)
	}
	if err != nil {
		return nil, err
	}
	s.touch()
	return proto.CloneOf(p), nil
}

func (s portServer) Update(_ context.Context, r *portpb.UpdateRequest) (*clusterpb.PublicPort, error) {
	return s.change(r.GetPort(), func(p *clusterpb.PublicPort) error { return redescribe(r.GetDescribed(), &p.Name, &p.Labels, &p.Tags) })
}

func (s portServer) Point(_ context.Context, r *portpb.PointRequest) (*clusterpb.PublicPort, error) {
	return s.change(r.GetPort(), func(p *clusterpb.PublicPort) error {
		to, err := s.portTo(r.GetTo())
		if err == nil {
			p.To = to
		}
		return err
	})
}

func (s portServer) Allow(_ context.Context, r *portpb.AllowRequest) (*clusterpb.PublicPort, error) {
	return s.change(r.GetPort(), func(p *clusterpb.PublicPort) error {
		from, err := blocks(r.GetFrom())
		if err == nil {
			p.From = from
		}
		return err
	})
}

func (s portServer) Release(_ context.Context, r *portpb.ReleaseRequest) (*portpb.ReleaseAnswer, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, err := s.port(r.GetPort())
	if err != nil {
		return nil, err
	}
	s.ports.remove(p.Id)
	s.touch()
	return &portpb.ReleaseAnswer{Released: p.Id}, nil
}

// letPortsGo has the ports to a machine that is removed lead nowhere.
func (c *Control) letPortsGo(machine string) {
	for _, p := range c.ports.all() {
		if p.GetTo().GetMachine() == machine {
			p.To = nil
		}
	}
}
