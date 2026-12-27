package fakecontrol

import (
	"net/netip"
	"testing"

	"google.golang.org/protobuf/proto"

	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	portpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/port"
	rangepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/range"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

func exactly(number uint32) *modelpb.PortOrRange {
	return &modelpb.PortOrRange{PortOrRange: &modelpb.PortOrRange_Port{Port: number}}
}

func TestPorts(t *testing.T) {
	c := start(t)
	m, other := c.run(), c.run()
	to := func(machine string) *clusterpb.Target {
		return &clusterpb.Target{Machine: machine, Net: "eth0", Port: 8080}
	}
	allocate := func(number uint32, change func(*portpb.AllocateRequest)) (*clusterpb.PublicPort, error) {
		r := &portpb.AllocateRequest{Range: "ports", Port: exactly(number), To: to(m.Id), Described: named("web", "app", "web")}
		if change != nil {
			change(r)
		}
		return c.api.Port.Allocate(c.ctx, r)
	}
	web := must(allocate(30080, nil))(t)
	if web.Address != PublicAddress || web.Port != 30080 || web.To.GetMachine() != m.Id {
		t.Errorf("got %v", web)
	}
	for name, one := range map[string]struct {
		number uint32
		change func(*portpb.AllocateRequest)
		code   string
	}{
		"taken":                    {30080, nil, "port-taken"},
		"outside of what is given": {80, nil, "port-not-given"},
		"no port":                  {70000, nil, "not-a-port"},
		"no such range":            {30081, func(r *portpb.AllocateRequest) { r.Range = "public" }, "no-such-range"},
		"a range for hosts":        {30081, func(r *portpb.AllocateRequest) { r.Range = "hosts" }, "not-for-ports"},
		"an address of another":    {30081, func(r *portpb.AllocateRequest) { r.Address = proto.String("203.0.113.11") }, "not-in-range"},
		"no such machine":          {30081, func(r *portpb.AllocateRequest) { r.To.Machine = "mch_0" }, "no-such-machine"},
		"no such net":              {30081, func(r *portpb.AllocateRequest) { r.To.Net = "eth7" }, "no-such-device"},
		"a target that is no port": {30081, func(r *portpb.AllocateRequest) { r.To.Port = 0 }, "not-a-port"},
		"no block": {30081, func(r *portpb.AllocateRequest) {
			r.From = &modelpb.AddressBlocks{Blocks: []string{"everyone"}}
		}, "not-a-block"},
		"the other protocol": {30080, func(r *portpb.AllocateRequest) { r.Protocol = clusterpb.Protocol_PROTOCOL_UDP }, ""},
	} {
		_, err := allocate(one.number, one.change)
		t.Run(name, func(t *testing.T) { refused(t, err, one.code) })
	}

	at := netip.MustParseAddrPort(PublicAddress + ":30080")
	reaches := func(from, want string) {
		t.Helper()
		if machine, _, _ := c.Knock(from, clusterpb.Protocol_PROTOCOL_TCP, at); machine != want {
			t.Errorf("%s gets to %q, want %q", from, machine, want)
		}
	}
	reaches("192.0.2.1", m.Id)
	must(c.api.Port.Allow(c.ctx, &portpb.AllowRequest{Port: web.Id, From: &modelpb.AddressBlocks{Blocks: []string{"198.51.100.0/24"}}}))(t)
	reaches("192.0.2.1", "")
	reaches("198.51.100.9", m.Id)
	must(c.api.Port.Point(c.ctx, &portpb.PointRequest{Port: web.Id, To: to(other.Id)}))(t)
	reaches("198.51.100.9", other.Id)
	if list := must(c.api.Port.List(c.ctx, &portpb.ListRequest{Machine: &other.Id, Matching: &modelpb.Matching{Labels: pairs("app", "web")}}))(t).Ports; len(list) != 1 || list[0].Id != web.Id {
		t.Errorf("the ports to %s are %v", other.Id, list)
	}
	must(c.api.Machine.Stop(c.ctx, &machinepb.StopRequest{Machine: other.Id, Force: proto.Bool(true)}))(t)
	c.Idle()
	reaches("198.51.100.9", "")
	must(c.api.Machine.Remove(c.ctx, &machinepb.RemoveRequest{Machine: other.Id}))(t)
	if now := must(c.api.Port.Get(c.ctx, &portpb.GetRequest{Port: web.Id}))(t); now.To != nil {
		t.Errorf("it leads to a machine that is gone: %v", now.To)
	}
	must(c.api.Port.Release(c.ctx, &portpb.ReleaseRequest{Port: web.Id}))(t)
	_, err := c.api.Port.Get(c.ctx, &portpb.GetRequest{Port: web.Id})
	refused(t, err, "no-such-port")
	must(allocate(30080, nil))(t)
	if all := must(c.api.Range.List(c.ctx, &rangepb.ListRequest{}))(t).Ranges; len(all) != 2 || all[0].Name != "ports" {
		t.Errorf("the ranges are %v", all)
	}
}
