package fakecontrol

import (
	"context"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	clusterapi "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/cluster"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	zonepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/zone"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

func TestFailNext(t *testing.T) {
	unknown := OutcomeUnknown("the node stopped")
	tests := []struct {
		name string
		fail func(*cluster)
		code string
		made int // after one call that failed
	}{
		{"before the change", func(c *cluster) { c.FailNext("Machine.Create", unknown, 1) }, client.CodeOutcomeUnknown, 0},
		{"after the change", func(c *cluster) { c.FailNextAfterChange("Machine.Create", unknown, 1) }, client.CodeOutcomeUnknown, 1},
		{"by its full name", func(c *cluster) { c.FailNext(machinepb.Machine_Create_FullMethodName, NoLeader(), 1) }, client.CodeNoLeader, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := start(t)
			tt.fail(c)
			_, err := c.create()
			refused(t, err, tt.code)
			if may := tt.code == client.CodeOutcomeUnknown; client.MayHaveHappened(err) != may {
				t.Errorf("MayHaveHappened is %v, want %v", !may, may)
			}
			if got := len(c.machines(nil)); got != tt.made {
				t.Errorf("%d machines were made, want %d", got, tt.made)
			}
			_, err = c.create()
			refused(t, err, "") // that was the last one to fail
		})
	}
}

func TestARefusedCallKeepsTheFaultForLater(t *testing.T) {
	c := start(t)
	c.FailNextAfterChange("Machine.Create", OutcomeUnknown(""), 1)
	_, err := c.create(func(r *machinepb.CreateRequest) { r.Start = nil })
	refused(t, err, "not-given")
	_, err = c.create()
	refused(t, err, client.CodeOutcomeUnknown)
}

func TestFailNextOnEveryMethod(t *testing.T) {
	c := start(t)
	r := c.request()
	c.FailNext(AllMethods, NoLeader(), 3)
	for range 3 {
		_, err := c.api.Machine.Create(c.ctx, r)
		refused(t, err, client.CodeNoLeader)
		_, err = c.api.Disk.List(c.ctx, &diskpb.ListRequest{})
		refused(t, err, client.CodeNoLeader)
	}
	must(c.api.Machine.Create(c.ctx, r))(t)
	must(c.api.Disk.List(c.ctx, &diskpb.ListRequest{}))(t)
}

// A client made as in production repeats a call that changed nothing.
func TestEndpoint(t *testing.T) {
	c := start(t)
	r := c.request()
	api := must(client.Connect(client.Config{Endpoint: c.Endpoint()}))(t)
	t.Cleanup(func() { _ = api.Close() })
	c.FailNext("Machine.Create", NoLeader(), 1)
	must(api.Machine.Create(c.ctx, r))(t)
	if calls, made := len(c.Calls("Machine.Create")), len(c.machines(nil)); calls != 2 || made != 1 {
		t.Errorf("%d calls made %d machines, want 2 and 1", calls, made)
	}
}

func TestOverride(t *testing.T) {
	c := start(t)
	zones := func() error {
		_, err := c.api.Zone.List(c.ctx, &zonepb.ListRequest{})
		return err
	}
	refused(t, zones(), client.CodeNotInAPI) // the fake does not serve it
	c.Override("Zone.List", func(context.Context, proto.Message) (proto.Message, error) { return &zonepb.ListAnswer{}, nil })
	refused(t, zones(), "")
	c.Override("Zone.List", nil)
	refused(t, zones(), client.CodeNotInAPI)

	c.Override("Machine.Get", func(_ context.Context, req proto.Message) (proto.Message, error) {
		return nil, noSuchMachine(req.(*machinepb.GetRequest).Machine)
	})
	_, err := c.api.Machine.Get(c.ctx, &machinepb.GetRequest{Machine: "x"})
	refused(t, err, "no-such-machine")

	c.Override("Cluster.Events", func(context.Context, proto.Message) (proto.Message, error) { return &clusterapi.Event{At: 7}, nil })
	if all := c.history(0); len(all) != 1 || all[0].At != 7 {
		t.Errorf("got the events %v, want the one of the override", all)
	}
}

func TestLatency(t *testing.T) {
	c := start(t)
	r := c.request()
	c.Latency("Machine.Create", time.Hour)
	short, giveUp := context.WithCancel(c.ctx)
	defer giveUp()
	ended := make(chan error, 1)
	go func() {
		_, err := c.api.Machine.Create(short, r)
		ended <- err
	}()
	for len(c.Calls("Machine.Create")) == 0 { // it has to be held up before it is given up
		time.Sleep(time.Millisecond)
	}
	giveUp()
	refused(t, <-ended, client.CodeCancelled)
	c.Latency("Machine.Create", 0)
	if n := len(c.machines(nil)); n != 0 {
		t.Errorf("a call that was given up made %d machines", n)
	}
	must(c.api.Machine.Create(c.ctx, r))(t)
}

func TestNotGiven(t *testing.T) {
	c := start(t)
	_, err := c.api.Machine.Get(c.ctx, &machinepb.GetRequest{})
	refused(t, err, "not-given")
	_, err = c.api.Machine.Get(c.ctx, &machinepb.GetRequest{Machine: "mch_0"})
	refused(t, err, "no-such-machine")
}

func TestCallsKeepTheRequestAsItCame(t *testing.T) {
	c := start(t)
	c.run()
	calls := c.Calls("Machine.Create")
	if len(calls) != 1 {
		t.Fatalf("got %d calls, want 1", len(calls))
	}
	if net := calls[0].Request.(*machinepb.CreateRequest).Devices[0].GetNet(); net.Address != nil {
		t.Errorf("the request has the address %s, which the fake gave", net.GetAddress())
	}
}

func TestAFailedImage(t *testing.T) {
	c := start(t)
	c.ImageFails("gone", "no such image")
	c.Image("app", &modelpb.ImageSays{Command: []string{"/app"}})
	d := must(c.api.Disk.FromImage(c.ctx, &diskpb.FromImageRequest{Image: "gone"}))(t)
	if d.Ready || d.Failed != nil {
		t.Errorf("the answer is %v, want a disk that is still being made", d)
	}
	_, err := c.api.DiskReady(c.ctx, d.Id)
	refused(t, err, client.CodeNeverReady)
	d = must(c.api.Disk.FromImage(c.ctx, &diskpb.FromImageRequest{Image: "app"}))(t)
	if d = must(c.api.DiskReady(c.ctx, d.Id))(t); d.Says.Command[0] != "/app" {
		t.Errorf("the image says %v", d.Says)
	}
}
