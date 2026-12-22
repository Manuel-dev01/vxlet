package fakecontrol

import (
	"slices"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	insidepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/inside"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	networkpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/network"
	pointpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/point"
	secretpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/secret"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

func TestSecretValues(t *testing.T) {
	c := start(t)
	store := c.store("b", "1", "a", "2")
	ref := &modelpb.SecretRef{Store: store, Name: "b"}
	m := c.run(inside(func(in *modelpb.Inside) {
		in.Environment = &modelpb.Environment{Files: []*modelpb.SecretFile{{Path: "/b", Secret: ref}}}
	}))
	if s := must(c.api.Secret.GetStore(c.ctx, &secretpb.GetStoreRequest{Store: store}))(t); !slices.Equal(s.Secrets, []string{"a", "b"}) {
		t.Errorf("the store has %v", s.Secrets)
	}
	must(c.api.Secret.Set(c.ctx, &secretpb.SetRequest{Secret: ref, Value: []byte("new")}))(t)
	if value, ok := c.SecretValue(store, "b"); !ok || string(value) != "new" {
		t.Errorf("the value is %q (%v), want the new one", value, ok)
	}
	if seen := must(c.api.Secret.Get(c.ctx, &secretpb.GetRequest{Secret: ref}))(t); !slices.Equal(seen.UsedBy, []string{m.Id}) {
		t.Errorf("it is used by %v, want %s", seen.UsedBy, m.Id)
	}
	must(c.api.Secret.SetAll(c.ctx, &secretpb.SetAllRequest{Store: store, Secrets: map[string][]byte{"b": nil, "c": nil}}))(t)
	if all := must(c.api.Secret.List(c.ctx, &secretpb.ListRequest{Store: store}))(t).Secrets; len(all) != 2 || all[0].Name != "b" || all[1].Name != "c" {
		t.Errorf("the secrets are %v, want b and c", all)
	}
	_, err := c.api.Secret.Get(c.ctx, &secretpb.GetRequest{Secret: &modelpb.SecretRef{Store: store, Name: "a"}})
	refused(t, err, "no-such-secret")
	_, err = c.api.Secret.Set(c.ctx, &secretpb.SetRequest{Secret: &modelpb.SecretRef{Store: "sto_0", Name: "a"}})
	refused(t, err, "no-such-store")
	if all := must(c.api.Secret.ListStores(c.ctx, &secretpb.ListStoresRequest{Matching: &modelpb.Matching{Name: proto.String("store")}}))(t).Stores; len(all) != 1 {
		t.Errorf("got %d stores by name, want 1", len(all))
	}
}

func TestDisks(t *testing.T) {
	c := start(t)
	id := c.disk()
	grow := func(disk string, size uint64) error {
		_, err := c.api.Disk.Grow(c.ctx, &diskpb.GrowRequest{Disk: disk, Size: size})
		return err
	}
	refused(t, grow(id, gib), "not-smaller")
	refused(t, grow(id, 20*gib), "")
	if d := must(c.api.Disk.Get(c.ctx, &diskpb.GetRequest{Disk: id}))(t); d.Size != 20*gib {
		t.Errorf("the size is %d", d.Size)
	}
	p := c.capture(c.run().Id)
	refused(t, grow(p.Disks[0].Disk, 20*gib), "disk-frozen")

	list := func(r *diskpb.ListRequest) []string {
		var ids []string
		for _, d := range must(c.api.Disk.List(c.ctx, r))(t).Disks {
			ids = append(ids, d.Id)
		}
		return ids
	}
	if got := list(&diskpb.ListRequest{Frozen: proto.Bool(true)}); !slices.Equal(got, []string{p.Disks[0].Disk}) {
		t.Errorf("frozen are %v", got)
	}
	if got := list(&diskpb.ListRequest{Frozen: proto.Bool(false), Unused: proto.Bool(true)}); !slices.Equal(got, []string{id}) {
		t.Errorf("unused are %v, want %s", got, id)
	}

	pin := func(on ...string) error {
		_, err := c.api.Disk.Pin(c.ctx, &diskpb.PinRequest{Disk: id, On: on})
		return err
	}
	refused(t, pin("worker-9"), "no-such-node")
	refused(t, pin(""), "not-given")
	refused(t, pin(), "")
	if d := must(c.api.Disk.Unpin(c.ctx, &diskpb.UnpinRequest{Disk: id}))(t); d.Pinned != nil {
		t.Errorf("it is still pinned: %v", d.Pinned)
	}
}

func TestPoints(t *testing.T) {
	c := start(t)
	first, second := c.run().Id, c.run().Id
	p := c.capture(first)
	c.capture(second)
	if got := must(c.api.Point.List(c.ctx, &pointpb.ListRequest{Of: &first}))(t).Points; len(got) != 1 || got[0].Id != p.Id {
		t.Errorf("the points of the first machine are %v", got)
	}
	pin := func() error {
		_, err := c.api.Point.Pin(c.ctx, &pointpb.PinRequest{Point: p.Id})
		return err
	}
	refused(t, pin(), "not-ready")
	c.AdvancePoint(p.Id)
	refused(t, pin(), "")
	_, err := c.api.Point.Get(c.ctx, &pointpb.GetRequest{Point: "pnt_0"})
	refused(t, err, "no-such-point")
}

// All of a hibernated machine is in the pool, so its point needs no waiting.
func TestAPointOfAHibernatedMachine(t *testing.T) {
	c := start(t)
	id := c.run().Id
	c.hibernate(id)
	p := c.capture(id)
	must(c.api.PointReady(c.ctx, p.Id))(t)
	c.stop(id)
	_, err := c.api.Machine.Capture(c.ctx, &machinepb.CaptureRequest{Machine: id})
	refused(t, err, "wrong-phase")
}

func TestEgressAndNames(t *testing.T) {
	c := start(t)
	id := c.run().Id
	rules := func(all ...*modelpb.Rule) *modelpb.Egress {
		return &modelpb.Egress{Egress: &modelpb.Egress_Rules{Rules: &modelpb.Rules{Rules: all}}}
	}
	to := func(where string) *modelpb.Rule { return &modelpb.Rule{To: where} }
	egress := func(net string, e *modelpb.Egress) error {
		_, err := c.api.Machine.Egress(c.ctx, &machinepb.EgressRequest{Machine: id, Net: net, Egress: e})
		return err
	}
	refused(t, egress("eth0", rules(to("10.0.0.0/8"), to("1.1.1.1"))), "")
	refused(t, egress("eth1", rules(to("1.1.1.1"))), "no-such-device")
	refused(t, egress("eth0", rules(to("nowhere"))), "rule-not-read")
	refused(t, egress("eth0", rules(slices.Repeat([]*modelpb.Rule{to("1.1.1.1")}, 33)...)), "over-limit")

	names := func(all ...string) error {
		_, err := c.api.Machine.Names(c.ctx, &machinepb.NamesRequest{Machine: id, Net: "eth0", Names: all})
		return err
	}
	refused(t, names("Web.Example."), "")
	if got := c.get(id).Shape.Devices[1].GetNet(); !slices.Equal(got.Names, []string{"web.example"}) || len(got.Egress.GetRules().GetRules()) != 2 {
		t.Errorf("the net is %v", got)
	}
	refused(t, names("a b"), "not-a-name")
	refused(t, names("a", ""), "not-given")
}

func TestNetworkCalls(t *testing.T) {
	c := start(t)
	if n := must(c.api.Network.Get(c.ctx, &networkpb.GetRequest{Network: c.net}))(t); n.Name != "pods" {
		t.Errorf("got %v", n)
	}
	_, err := c.api.Network.Get(c.ctx, &networkpb.GetRequest{Network: "net_0"})
	refused(t, err, "no-such-network")
	must(c.api.Network.Update(c.ctx, &networkpb.UpdateRequest{Network: c.net, Described: named("other")}))(t)
	if all := must(c.api.Network.List(c.ctx, &networkpb.ListRequest{Matching: &modelpb.Matching{Name: proto.String("other")}}))(t).Networks; len(all) != 1 {
		t.Errorf("got %d networks by the new name, want 1", len(all))
	}
}

func TestNothingRunsInsideAnEfiMachine(t *testing.T) {
	c := start(t)
	disk := must(c.api.Disk.FromUrl(c.ctx, &diskpb.FromUrlRequest{Url: "https://example.com/a.img"}))(t).Id
	id := c.run(func(r *machinepb.CreateRequest) {
		r.Start = &modelpb.Start{From: &modelpb.Start_Efi{Efi: &modelpb.FromEfi{Disk: disk, Size: &modelpb.Size{Cpus: 1, Memory: gib}}}}
	}).Id
	_, err := c.api.Exec(c.ctx, id, []string{"true"}, client.ExecOptions{})
	refused(t, err, "no-init-inside")
	refused(t, c.services(id), "no-init-inside")
	_, err = c.api.Inside.Environment(c.ctx, &insidepb.EnvironmentRequest{Machine: id})
	refused(t, err, "no-init-inside")
}
