package fakecontrol

import (
	"context"
	"encoding/binary"
	"net/netip"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	clusterapi "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/cluster"
	networkpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/network"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// The block that machines get addresses from, as a cluster has it by default, and the gateway in it.
var (
	addresses = netip.MustParsePrefix("10.64.0.0/10")
	gateway   = netip.MustParseAddr("10.64.0.1")
)

type networkServer struct {
	networkpb.UnimplementedNetworkServer
	*Control
}

func (c *Control) network(id string) (*modelpb.Network, error) {
	if n, ok := c.networks.get(id); ok {
		return n, nil
	}
	return nil, noSuchNetwork(id)
}

func (s networkServer) Create(_ context.Context, r *networkpb.CreateRequest) (*modelpb.Network, error) {
	if r.Extern != nil {
		return nil, status.Error(codes.Unimplemented, "the fake has no fabric to connect a network to")
	}
	from, err := describe(r.GetDescribed())
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	n := &modelpb.Network{Name: from.name, Labels: from.labels, Tags: from.tags, Made: now()}
	if r.Range != nil {
		block, err := netip.ParsePrefix(r.GetRange())
		if err != nil || !block.Addr().Is4() || block.Bits() < addresses.Bits() || !addresses.Contains(block.Addr()) || block.Contains(gateway) {
			return nil, failure(client.Invalid, "the range is not within the addresses the cluster gives machines, or holds the gateway's address",
				&modelpb.NotInAddresses{Range: r.GetRange(), Addresses: addresses.String()})
		}
		taken := &modelpb.RangeTaken{Range: r.GetRange()}
		for _, other := range s.networks.all() {
			if other.Range != nil && rangeOf(other).Overlaps(block) {
				taken.Network = proto.String(other.Id)
			}
		}
		for address := range s.taken(nil) {
			if block.Contains(address) {
				taken.Address = proto.String(address.String())
			}
		}
		if taken.Network != nil || taken.Address != nil {
			return nil, failure(client.Conflict, "the range shares addresses with another network's range, or holds an address a net already has", taken)
		}
		n.Range = proto.String(block.Masked().String())
	}
	n.Id = s.id("net")
	s.networks.put(n.Id, n)
	s.happen(&clusterapi.Event{What: &clusterapi.Event_NetworkCreated{NetworkCreated: &clusterapi.NetworkCreated{Network: n.Id}}})
	return proto.CloneOf(n), nil
}

func (s networkServer) Get(_ context.Context, r *networkpb.GetRequest) (*modelpb.Network, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n, err := s.network(r.GetNetwork())
	return proto.CloneOf(n), err
}

func (s networkServer) List(_ context.Context, r *networkpb.ListRequest) (*networkpb.ListAnswer, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	answer := &networkpb.ListAnswer{}
	for _, n := range s.networks.all() {
		if matches(n, r.GetMatching()) {
			answer.Networks = append(answer.Networks, proto.CloneOf(n))
		}
	}
	return answer, nil
}

func (s networkServer) Update(_ context.Context, r *networkpb.UpdateRequest) (*modelpb.Network, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n, err := s.network(r.GetNetwork())
	if err != nil {
		return nil, err
	}
	if err := redescribe(r.GetDescribed(), &n.Name, &n.Labels, &n.Tags); err != nil {
		return nil, err
	}
	if r.Extern != nil {
		return nil, failure(client.Conflict, "the network is not connected to anything outside the cluster", &modelpb.NotConnected{Network: n.Id})
	}
	return proto.CloneOf(n), nil
}

func (s networkServer) Remove(_ context.Context, r *networkpb.RemoveRequest) (*networkpb.RemoveAnswer, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n, err := s.network(r.GetNetwork())
	if err != nil {
		return nil, err
	}
	for _, m := range s.machines.all() {
		for _, device := range m.Shape.GetDevices() {
			if device.GetNet() != nil && device.GetNet().GetNetwork() == n.Id {
				return nil, failure(client.Conflict, "machines still have nets on the network", &modelpb.NetworkInUse{Network: n.Id})
			}
		}
	}
	s.networks.remove(n.Id)
	s.happen(&clusterapi.Event{What: &clusterapi.Event_NetworkRemoved{NetworkRemoved: &clusterapi.NetworkRemoved{Network: n.Id}}})
	return &networkpb.RemoveAnswer{Removed: n.Id}, nil
}

// rangeOf is the block a network's nets get their addresses from.
func rangeOf(n *modelpb.Network) netip.Prefix {
	if n.Range == nil {
		return addresses
	}
	return netip.MustParsePrefix(n.GetRange()) // checked when it was made
}

// taken holds the addresses of all nets, those of a machine that is being made included.
func (c *Control) taken(also *machine) map[netip.Addr]bool {
	all := c.machines.all()
	if also != nil {
		all = append(all, also)
	}
	taken := map[netip.Addr]bool{}
	for _, m := range all {
		for _, device := range m.Shape.GetDevices() {
			if address, err := netip.ParseAddr(device.GetNet().GetAddress()); err == nil {
				taken[address] = true
			}
		}
	}
	return taken
}

// giveAddress checks the address a net asks for, or gives it one. Addresses are not used again until the
// block is through, so a stale one shows.
func (c *Control) giveAddress(m *machine, net *modelpb.NetDevice) error {
	n, err := c.network(net.GetNetwork())
	if err != nil {
		return err
	}
	block, taken := rangeOf(n), c.taken(m)
	first := number(block.Masked().Addr()) + 2 // the block's first two addresses and its last are not for machines
	last := first - 2 + uint32(1)<<(32-block.Bits()) - 2
	if net.Address != nil {
		address, err := netip.ParseAddr(net.GetAddress())
		if err != nil || !address.Is4() || number(address) < first || number(address) > last {
			return failure(client.Invalid, "the address is not one of the network's range", &modelpb.NotOfTheNetwork{Address: net.GetAddress(), Range: block.String()})
		}
		if taken[address] {
			return addressTaken(net.GetAddress())
		}
		return nil
	}
	free := func(address netip.Addr) bool {
		if taken[address] {
			return false
		}
		for _, other := range c.networks.all() {
			if n.Range == nil && other.Range != nil && rangeOf(other).Contains(address) {
				return false
			}
		}
		return true
	}
	at := max(c.addresses[n.GetRange()], first-1)
	for range last - first + 1 {
		if at++; at > last {
			at = first
		}
		if address := addressOf(at); free(address) {
			c.addresses[n.GetRange()] = at
			net.Address = proto.String(address.String())
			return nil
		}
	}
	return failure(client.Exhausted, "no address of the machines' block is free", &clusterpb.NoAddressFree{})
}

func number(address netip.Addr) uint32 {
	bytes := address.As4()
	return binary.BigEndian.Uint32(bytes[:])
}

func addressOf(number uint32) netip.Addr {
	var bytes [4]byte
	binary.BigEndian.PutUint32(bytes[:], number)
	return netip.AddrFrom4(bytes)
}
