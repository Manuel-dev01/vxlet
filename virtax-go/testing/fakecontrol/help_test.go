package fakecontrol

import (
	"context"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	clusterapi "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/cluster"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	insidepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/inside"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	networkpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/network"
	pointpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/point"
	secretpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/secret"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

const (
	running    = modelpb.Phase_PHASE_RUNNING
	stopped    = modelpb.Phase_PHASE_STOPPED
	paused     = modelpb.Phase_PHASE_PAUSED
	hibernated = modelpb.Phase_PHASE_HIBERNATED
)

// cluster is a fake with a client, a network and short ways to say common things.
type cluster struct {
	*Control
	t   *testing.T
	api *client.Client
	ctx context.Context
	net string
}

func start(t *testing.T, opts ...Option) *cluster {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	c := &cluster{Control: New(t, opts...), t: t, ctx: ctx}
	c.api = c.Dial()
	c.net = must(c.api.Network.Create(ctx, &networkpb.CreateRequest{Described: named("pods")}))(t).Id
	return c
}

// must gives an answer, and ends the test when there is an error instead.
func must[T any](answer T, err error) func(*testing.T) T {
	return func(t *testing.T) T {
		t.Helper()
		if err != nil {
			t.Fatalf("unexpected failure: %v", err)
		}
		return answer
	}
}

// refused checks a failure's code. With code "" there must be none.
func refused(t *testing.T, err error, code string) {
	t.Helper()
	switch {
	case code == "" && err != nil:
		t.Fatalf("got %v, want no failure", err)
	case code != "" && !client.Is(err, code):
		t.Fatalf("got %v, want the code %q", err, code)
	}
}

func named(name string, labels ...string) *modelpb.Described {
	d := &modelpb.Described{Name: proto.String(name)}
	if len(labels) > 0 {
		d.Labels = &modelpb.Labels{Labels: pairs(labels...)}
	}
	return d
}

func pairs(texts ...string) map[string]string {
	made := map[string]string{}
	for i := 0; i < len(texts); i += 2 {
		made[texts[i]] = texts[i+1]
	}
	return made
}

func (c *cluster) disk() string {
	c.t.Helper()
	return must(c.api.Disk.FromImage(c.ctx, &diskpb.FromImageRequest{Image: "docker.io/library/nginx:1", Described: named("root")}))(c.t).Id
}

func eth0(network string) *modelpb.Device {
	return &modelpb.Device{Kind: &modelpb.Device_Net{Net: &modelpb.NetDevice{Name: "eth0", Network: network}}}
}

func block(name, disk string) *modelpb.Device {
	return &modelpb.Device{Kind: &modelpb.Device_Block{Block: &modelpb.BlockDevice{Name: name, Disk: disk}}}
}

type change = func(*machinepb.CreateRequest)

// request is for a machine of 1 GiB with a new boot disk and one net.
func (c *cluster) request(changes ...change) *machinepb.CreateRequest {
	c.t.Helper()
	r := &machinepb.CreateRequest{
		Described: named("pod", "app", "web"),
		Devices:   []*modelpb.Device{eth0(c.net)},
		Start: &modelpb.Start{From: &modelpb.Start_Oci{Oci: &modelpb.FromOci{
			Disk: c.disk(), Size: &modelpb.Size{Cpus: 1, Memory: gib}, Inside: &modelpb.Inside{},
		}}},
	}
	for _, do := range changes {
		do(r)
	}
	return r
}

func inside(do func(*modelpb.Inside)) change {
	return func(r *machinepb.CreateRequest) { do(r.GetStart().GetOci().Inside) }
}

func uses(name, config string) change {
	return inside(func(in *modelpb.Inside) {
		in.Services = append(in.Services, &modelpb.UsesService{Service: name, Config: proto.String(config)})
	})
}

func size(memory uint64) change {
	return func(r *machinepb.CreateRequest) { r.GetStart().GetOci().Size.Memory = memory }
}

func (c *cluster) create(changes ...change) (*clusterpb.Placed, error) {
	c.t.Helper()
	return c.api.Machine.Create(c.ctx, c.request(changes...))
}

// run makes a machine and waits until it runs.
func (c *cluster) run(changes ...change) *clusterpb.Placed {
	c.t.Helper()
	placed := must(c.create(changes...))(c.t)
	c.Idle()
	return c.is(placed.Id, running)
}

func (c *cluster) get(id string) *clusterpb.Placed {
	c.t.Helper()
	return must(c.api.Machine.Get(c.ctx, &machinepb.GetRequest{Machine: id}))(c.t)
}

func (c *cluster) is(id string, phase modelpb.Phase) *clusterpb.Placed {
	c.t.Helper()
	placed := c.get(id)
	if placed.Phase != phase {
		c.t.Fatalf("the machine is in %v, want %v", placed.Phase, phase)
	}
	return placed
}

func (c *cluster) stop(id string) {
	c.t.Helper()
	must(c.api.Machine.Stop(c.ctx, &machinepb.StopRequest{Machine: id}))(c.t)
	c.Idle()
	c.is(id, stopped)
}

func (c *cluster) hibernate(id string) {
	c.t.Helper()
	must(c.api.Machine.Hibernate(c.ctx, &machinepb.HibernateRequest{Machine: id}))(c.t)
	c.Idle()
	c.is(id, hibernated)
}

func (c *cluster) capture(id string) *modelpb.Point {
	c.t.Helper()
	return must(c.api.Machine.Capture(c.ctx, &machinepb.CaptureRequest{Machine: id}))(c.t)
}

func (c *cluster) point(id string) *modelpb.Point {
	c.t.Helper()
	return must(c.api.Point.Get(c.ctx, &pointpb.GetRequest{Point: id}))(c.t)
}

func (c *cluster) copy(disk string) (*modelpb.Disk, error) {
	return c.api.Disk.Copy(c.ctx, &diskpb.CopyRequest{Disk: disk})
}

// fork asks for a machine from a point, with a copy of its boot disk.
func (c *cluster) fork(p *modelpb.Point, devices ...*modelpb.Device) (*clusterpb.Placed, error) {
	c.t.Helper()
	boot := must(c.copy(p.Disks[0].Disk))(c.t).Id
	return c.forkOn(p, boot, devices...)
}

func (c *cluster) forkOn(p *modelpb.Point, boot string, devices ...*modelpb.Device) (*clusterpb.Placed, error) {
	return c.api.Machine.Create(c.ctx, &machinepb.CreateRequest{
		Described: named("fork"),
		Devices:   devices,
		Start:     &modelpb.Start{From: &modelpb.Start_Point{Point: &modelpb.FromPoint{Point: p.Id, Disk: boot}}},
	})
}

func (c *cluster) machines(by *modelpb.Matching) []*clusterpb.Placed {
	c.t.Helper()
	return must(c.api.Machine.List(c.ctx, &machinepb.ListRequest{Matching: by}))(c.t).Machines
}

func (c *cluster) store(secrets ...string) string {
	c.t.Helper()
	values := map[string][]byte{}
	for name, value := range pairs(secrets...) {
		values[name] = []byte(value)
	}
	return must(c.api.Secret.CreateStore(c.ctx, &secretpb.CreateStoreRequest{Described: named("store"), Secrets: values}))(c.t).Id
}

// history reads the ring after a position.
func (c *cluster) history(after uint64, changes ...func(*clusterapi.EventsRequest)) []*clusterapi.Event {
	c.t.Helper()
	r := &clusterapi.EventsRequest{After: proto.Uint64(after), Follow: proto.Bool(false)}
	for _, do := range changes {
		do(r)
	}
	stream := must(c.api.Cluster.Events(c.ctx, r))(c.t)
	var all []*clusterapi.Event
	for {
		event, err := stream.Recv()
		if err != nil {
			return all
		}
		all = append(all, event)
	}
}

func (c *cluster) services(id string, all ...*modelpb.UsesService) error {
	_, err := c.api.Inside.Services(c.ctx, &insidepb.ServicesRequest{Machine: id, Services: all})
	return err
}
