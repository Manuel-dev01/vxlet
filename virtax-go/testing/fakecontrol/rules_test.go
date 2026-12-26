package fakecontrol

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	clusterapi "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/cluster"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	insidepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/inside"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	networkpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/network"
	pointpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/point"
	secretpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/secret"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

func TestAMachineRunsAfterTheAnswer(t *testing.T) {
	c := start(t)
	placed := must(c.create())(t)
	if placed.Phase != stopped || placed.Wanted != running || placed.GetOn() != "worker-1" {
		t.Errorf("the answer is %v, want a stopped machine on its way to run on worker-1", placed)
	}
	got := must(c.api.UntilPhase(c.ctx, placed.Id, running))(t)
	if got.Name != "pod" || got.Shape.Devices[0].GetBlock().GetName() != "boot" || got.Shape.Devices[1].GetNet().GetAddress() != "10.64.0.2" {
		t.Errorf("got %v, want its name, the boot block first, and an address", got)
	}
	if run := got.Inside.GetRun(); !slices.Equal(run.Command, []string{"/usr/bin/nginx"}) {
		t.Errorf("it runs %v, want what the image says", run.Command)
	}
}

func TestCreateRefuses(t *testing.T) {
	tests := []struct {
		name   string
		change func(c *cluster, r *machinepb.CreateRequest)
		code   string
	}{
		{"nothing wrong", func(*cluster, *machinepb.CreateRequest) {}, ""},
		{"no start", func(_ *cluster, r *machinepb.CreateRequest) { r.Start = nil }, "not-given"},
		{"no size", func(_ *cluster, r *machinepb.CreateRequest) { r.GetStart().GetOci().Size = nil }, "not-given"},
		{"no such boot disk", func(_ *cluster, r *machinepb.CreateRequest) { r.GetStart().GetOci().Disk = "dsk_0" }, "no-such-disk"},
		{"no such network", func(_ *cluster, r *machinepb.CreateRequest) { r.Devices[0].GetNet().Network = "net_0" }, "no-such-network"},
		{"a disk another machine has", func(c *cluster, r *machinepb.CreateRequest) {
			r.GetStart().GetOci().Disk = c.run().Shape.Devices[0].GetBlock().Disk
		}, "disk-in-use"},
		{"the same disk twice", func(_ *cluster, r *machinepb.CreateRequest) {
			r.Devices = append(r.Devices, block("data", r.GetStart().GetOci().Disk))
		}, "disk-in-use"},
		{"the same name twice", func(c *cluster, r *machinepb.CreateRequest) { r.Devices = append(r.Devices, eth0(c.net)) }, "name-twice"},
		{"a disk that failed", func(c *cluster, r *machinepb.CreateRequest) {
			c.ImageFails("gone", "no such image")
			r.GetStart().GetOci().Disk = must(c.api.Disk.FromImage(c.ctx, &diskpb.FromImageRequest{Image: "gone"}))(c.t).Id
		}, "never-ready"},
		{"nothing to run", func(c *cluster, r *machinepb.CreateRequest) {
			r.GetStart().GetOci().Disk = must(c.api.Disk.Create(c.ctx, &diskpb.CreateRequest{Size: gib}))(c.t).Id
		}, "nothing-to-run"},
		{"an address outside the network", func(_ *cluster, r *machinepb.CreateRequest) {
			r.Devices[0].GetNet().Address = proto.String("192.168.0.9")
		}, "not-of-the-network"},
		{"an address in use", func(c *cluster, r *machinepb.CreateRequest) {
			r.Devices[0].GetNet().Address = c.run().Shape.Devices[1].GetNet().Address
		}, "address-taken"},
		{"a guest service that is not configured", func(_ *cluster, r *machinepb.CreateRequest) { uses("other", "{}")(r) }, "no-such-guest-service"},
		{"no such store", func(_ *cluster, r *machinepb.CreateRequest) {
			r.GetStart().GetOci().Inside.Environment = &modelpb.Environment{EnvFrom: []string{"sto_0"}}
		}, "no-such-store"},
		{"no such worker", func(_ *cluster, r *machinepb.CreateRequest) { r.On = proto.String("worker-9") }, "no-such-node"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := start(t)
			r := c.request()
			tt.change(c, r)
			before := len(c.machines(nil))
			_, err := c.api.Machine.Create(c.ctx, r)
			refused(t, err, tt.code)
			if made := len(c.machines(nil)) - before; made != 0 && err != nil {
				t.Errorf("a refused create left %d machines", made)
			}
		})
	}
}

func TestADiskCopyWaitsForThePoint(t *testing.T) {
	c := start(t)
	p := c.capture(c.run().Id)
	frozen := p.Disks[0].Disk

	_, err := c.copy(frozen)
	refused(t, err, "not-ready")
	if !strings.Contains(err.Error(), "it is still being made") {
		t.Errorf("got %q, want control's words", err)
	}
	c.AdvancePoint(p.Id)
	if !c.point(p.Id).Ready {
		t.Error("the point is not ready after AdvancePoint")
	}
	if d := must(c.copy(frozen))(t); !d.Ready || d.Frozen {
		t.Errorf("got %v, want a copy that can be used at once", d)
	}
	// The frozen disk itself is for copying alone.
	_, err = c.create(func(r *machinepb.CreateRequest) { r.GetStart().GetOci().Disk = frozen })
	refused(t, err, "disk-frozen")
}

func TestPointsReadyAfter(t *testing.T) {
	c := start(t, PointsReadyAfter(50*time.Millisecond))
	p, removed := c.capture(c.run().Id), c.capture(c.run().Id)
	must(c.api.Point.Remove(c.ctx, &pointpb.RemoveRequest{Point: removed.Id}))(t)
	if c.point(p.Id).Ready {
		t.Error("the point is ready before its time")
	}
	if now := must(c.api.PointReady(c.ctx, p.Id))(t); !now.Ready {
		t.Errorf("got %v, want a point that is ready", now)
	}
}

func TestAPointFailsWithItsMachine(t *testing.T) {
	remove := func(c *cluster, id string) {
		must(c.api.Machine.Remove(c.ctx, &machinepb.RemoveRequest{Machine: id}))(c.t)
	}
	tests := []struct {
		name  string
		ready bool
		end   func(c *cluster, id string)
		fails bool
	}{
		{"stopped too early", false, (*cluster).stop, true},
		{"hibernated too early", false, (*cluster).hibernate, true},
		{"removed too early", false, func(c *cluster, id string) { c.stop(id); remove(c, id) }, true},
		{"its command ended too early", false, func(c *cluster, id string) { c.EndCommand(id, 0) }, true},
		{"paused", false, func(c *cluster, id string) {
			must(c.api.Machine.Pause(c.ctx, &machinepb.PauseRequest{Machine: id}))(c.t)
			c.Idle()
		}, false},
		{"stopped once it was ready", true, (*cluster).stop, false},
		{"removed once it was ready", true, func(c *cluster, id string) { c.stop(id); remove(c, id) }, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := start(t)
			id := c.run().Id
			p := c.capture(id)
			if tt.ready {
				c.AdvancePoint(p.Id)
			}
			tt.end(c, id)

			p = c.point(p.Id)
			if failed := p.Failed != nil; failed != tt.fails {
				t.Fatalf("failed is %v (%q), want %v", failed, p.GetFailed(), tt.fails)
			}
			told := slices.ContainsFunc(c.history(0), func(e *clusterapi.Event) bool { return e.GetPointFailed().GetPoint() == p.Id })
			if told != tt.fails {
				t.Errorf("the event of the failure came: %v, want %v", told, tt.fails)
			}
			if tt.fails {
				_, err := c.api.PointReady(c.ctx, p.Id)
				refused(t, err, client.CodePointFailed)
				_, err = c.copy(p.Disks[0].Disk)
				refused(t, err, client.CodeNeverReady)
				_, err = c.forkOn(p, c.disk(), eth0(c.net))
				refused(t, err, client.CodePointFailed)
			}
		})
	}
}

func TestAForkMatchesThePointsDevices(t *testing.T) {
	data := func(c *cluster) string {
		return must(c.api.Disk.Create(c.ctx, &diskpb.CreateRequest{Size: gib}))(c.t).Id
	}
	tests := []struct {
		name    string
		devices func(c *cluster) []*modelpb.Device
		code    string
	}{
		{"the same", func(c *cluster) []*modelpb.Device { return []*modelpb.Device{eth0(c.net), block("data", data(c))} }, ""},
		{"in another order", func(c *cluster) []*modelpb.Device { return []*modelpb.Device{block("data", data(c)), eth0(c.net)} }, ""},
		{"one missing", func(c *cluster) []*modelpb.Device { return []*modelpb.Device{eth0(c.net)} }, "devices-do-not-line-up"},
		{"one renamed", func(c *cluster) []*modelpb.Device { return []*modelpb.Device{eth0(c.net), block("other", data(c))} }, "devices-do-not-line-up"},
		{"one more", func(c *cluster) []*modelpb.Device {
			return []*modelpb.Device{eth0(c.net), block("data", data(c)), block("more", data(c))}
		}, "devices-do-not-line-up"},
		{"a block for a net", func(c *cluster) []*modelpb.Device {
			return []*modelpb.Device{block("eth0", data(c)), block("data", data(c))}
		}, "devices-do-not-line-up"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := start(t)
			source := c.run(func(r *machinepb.CreateRequest) { r.Devices = append(r.Devices, block("data", data(c))) })
			p := c.capture(source.Id)
			c.AdvancePoint(p.Id)
			_, err := c.fork(p, tt.devices(c)...)
			refused(t, err, tt.code)
		})
	}
}

func TestWhatAForkIs(t *testing.T) {
	c := start(t)
	c.OnExec(func(_ context.Context, command Command) (Ran, error) {
		return Ran{Output: []byte(command.Hostname)}, nil
	})
	source := c.run()
	p := c.capture(source.Id)
	c.AdvancePoint(p.Id)
	fork := must(c.fork(p, eth0(c.net)))(t)
	c.Idle()
	fork = c.is(fork.Id, running)

	if had, has := source.Shape.Devices[1].GetNet().Address, fork.Shape.Devices[1].GetNet().Address; *had == *has || *has == "" {
		t.Errorf("the fork has the address %s, and its source %s", *has, *had)
	}
	if fork.Name != "fork" {
		t.Errorf("the fork's name is %q, want its own", fork.Name)
	}
	if fork.Labels["app"] != "web" {
		t.Errorf("the fork's labels are %v, want the point's", fork.Labels)
	}
	if fork.Shape.Memory != source.Shape.Memory || fork.Inside.GetRun().GetCommand()[0] != "/usr/bin/nginx" {
		t.Errorf("the fork is %v, want the size and the command of its source", fork)
	}
	for id, want := range map[string]string{source.Id: "pod", fork.Id: "fork"} {
		if got := must(c.api.Exec(c.ctx, id, []string{"hostname"}, client.ExecOptions{}))(t); string(got.Output) != want {
			t.Errorf("the hostname is %q, want %q", got.Output, want)
		}
	}

	other := must(c.api.Machine.Create(c.ctx, &machinepb.CreateRequest{
		Described: named("other", "app", "db"),
		Devices:   []*modelpb.Device{eth0(c.net)},
		Start:     &modelpb.Start{From: &modelpb.Start_Point{Point: &modelpb.FromPoint{Point: p.Id, Disk: must(c.copy(p.Disks[0].Disk))(t).Id}}},
	}))(t)
	if other.Labels["app"] != "db" {
		t.Errorf("the labels are %v, want those given", other.Labels)
	}
}

func TestAForkFromAPointThatIsNotReady(t *testing.T) {
	c := start(t, Workers("a", "b"))
	source := c.run(func(r *machinepb.CreateRequest) { r.On = proto.String("a") })
	p := c.capture(source.Id)
	ask := func(on *string) error {
		_, err := c.api.Machine.Create(c.ctx, &machinepb.CreateRequest{
			On: on, Devices: []*modelpb.Device{eth0(c.net)},
			Start: &modelpb.Start{From: &modelpb.Start_Point{Point: &modelpb.FromPoint{Point: p.Id, Disk: c.disk()}}},
		})
		return err
	}
	refused(t, ask(proto.String("b")), "not-ready")
	refused(t, ask(nil), "")
	c.AdvancePoint(p.Id)
	refused(t, ask(proto.String("b")), "")
}

func TestLimits(t *testing.T) {
	many := func(n int) *modelpb.Described {
		d := named("n", "a", "b")
		for i := range n - 1 {
			d.Labels.Labels[fmt.Sprint(i)] = ""
		}
		return d
	}
	tests := []struct {
		name string
		d    *modelpb.Described
		over bool
		what modelpb.OverLimit_What
	}{
		{"64 labels", many(64), false, 0},
		{"65 labels", many(65), true, modelpb.OverLimit_WHAT_LABELS},
		{"a key of 63", named("n", strings.Repeat("k", 63), ""), false, 0},
		{"a key of 64", named("n", strings.Repeat("k", 64), ""), true, modelpb.OverLimit_WHAT_KEY},
		{"a value of 255", named("n", "k", strings.Repeat("v", 255)), false, 0},
		{"a value of 256", named("n", "k", strings.Repeat("v", 256)), true, modelpb.OverLimit_WHAT_VALUE},
		{"a value of 255 letters of two bytes", named("n", "k", strings.Repeat("é", 255)), false, 0},
		{"a name of 129", named(strings.Repeat("n", 129)), true, modelpb.OverLimit_WHAT_NAME},
	}
	c := start(t)
	machine, disk := c.run().Id, c.disk()
	point := c.capture(machine).Id
	store := c.store()
	calls := map[string]func(*modelpb.Described) error{
		"Machine.Create": func(d *modelpb.Described) error {
			_, err := c.create(func(r *machinepb.CreateRequest) { r.Described = d })
			return err
		},
		"Machine.Update": func(d *modelpb.Described) error {
			_, err := c.api.Machine.Update(c.ctx, &machinepb.UpdateRequest{Machine: machine, Described: d})
			return err
		},
		"Machine.Capture": func(d *modelpb.Described) error {
			_, err := c.api.Machine.Capture(c.ctx, &machinepb.CaptureRequest{Machine: machine, Described: d})
			return err
		},
		"Disk.Create": func(d *modelpb.Described) error {
			_, err := c.api.Disk.Create(c.ctx, &diskpb.CreateRequest{Size: gib, Described: d})
			return err
		},
		"Disk.Copy": func(d *modelpb.Described) error {
			_, err := c.api.Disk.Copy(c.ctx, &diskpb.CopyRequest{Disk: disk, Described: d})
			return err
		},
		"Point.Update": func(d *modelpb.Described) error {
			_, err := c.api.Point.Update(c.ctx, &pointpb.UpdateRequest{Point: point, Described: d})
			return err
		},
		"Network.Create": func(d *modelpb.Described) error {
			_, err := c.api.Network.Create(c.ctx, &networkpb.CreateRequest{Described: d})
			return err
		},
		"Secret.UpdateStore": func(d *modelpb.Described) error {
			_, err := c.api.Secret.UpdateStore(c.ctx, &secretpb.UpdateStoreRequest{Store: store, Described: d})
			return err
		},
	}
	for method, call := range calls {
		for _, tt := range tests {
			t.Run(method+"/"+tt.name, func(t *testing.T) {
				err := call(tt.d)
				if !tt.over {
					refused(t, err, "")
					return
				}
				refused(t, err, "over-limit")
				var failure *client.Failure
				if !errors.As(client.FromError(err), &failure) || failure.Detail.(*modelpb.OverLimit).What != tt.what {
					t.Errorf("got %v, want %v", err, tt.what)
				}
			})
		}
	}
}

func TestNamesAreNotUnique(t *testing.T) {
	c := start(t)
	first, second := c.run().Id, c.run().Id
	third := c.run(func(r *machinepb.CreateRequest) { r.Described = named("pod", "app", "db", "tier", "x") }).Id
	fourth := c.run(func(r *machinepb.CreateRequest) { r.Described = named("lone", "app", "web") }).Id
	tests := []struct {
		name string
		by   *modelpb.Matching
		want []string
	}{
		{"everything", nil, []string{first, second, third, fourth}},
		{"by name", &modelpb.Matching{Name: proto.String("pod")}, []string{first, second, third}},
		{"by a label", &modelpb.Matching{Labels: pairs("app", "web")}, []string{first, second, fourth}},
		{"by two labels", &modelpb.Matching{Labels: pairs("app", "db", "tier", "x")}, []string{third}},
		{"by both", &modelpb.Matching{Name: proto.String("lone"), Labels: pairs("app", "web")}, []string{fourth}},
		{"by a label with another value", &modelpb.Matching{Labels: pairs("tier", "y")}, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got []string
			for _, m := range c.machines(tt.by) {
				got = append(got, m.Id)
			}
			if !slices.Equal(got, tt.want) {
				t.Errorf("got %v, want %v", got, tt.want)
			}
		})
	}
}

func TestRemoveLeavesTheDisks(t *testing.T) {
	c := start(t)
	data := must(c.api.Disk.Create(c.ctx, &diskpb.CreateRequest{Size: gib}))(t).Id
	m := c.run(func(r *machinepb.CreateRequest) { r.Devices = append(r.Devices, block("data", data)) })
	boot := m.Shape.Devices[0].GetBlock().Disk
	remove := func() (*machinepb.RemoveAnswer, error) {
		return c.api.Machine.Remove(c.ctx, &machinepb.RemoveRequest{Machine: m.Id})
	}
	removeDisk := func(id string) error {
		_, err := c.api.Disk.Remove(c.ctx, &diskpb.RemoveRequest{Disk: id})
		return err
	}
	_, err := remove()
	refused(t, err, "wrong-phase")
	refused(t, removeDisk(boot), "disk-in-use")
	c.stop(m.Id)
	refused(t, removeDisk(boot), "disk-in-use") // a stopped machine still has it

	if answer := must(remove())(t); answer.Removed != m.Id || !slices.Equal(answer.Left, []string{boot, data}) {
		t.Errorf("got %v, want both disks left", answer)
	}
	_, err = remove()
	refused(t, err, "no-such-machine")
	refused(t, removeDisk(boot), "")
	refused(t, removeDisk(boot), "no-such-disk")
	refused(t, removeDisk(data), "")
}

func TestAPointHoldsItsDisks(t *testing.T) {
	c := start(t)
	p := c.capture(c.run().Id)
	frozen := p.Disks[0].Disk
	_, err := c.api.Disk.Remove(c.ctx, &diskpb.RemoveRequest{Disk: frozen})
	refused(t, err, "disk-held-by-point")
	must(c.api.Point.Remove(c.ctx, &pointpb.RemoveRequest{Point: p.Id}))(t)
	_, err = c.api.Disk.Get(c.ctx, &diskpb.GetRequest{Disk: frozen})
	refused(t, err, "no-such-disk")
}

func TestSecretsInUse(t *testing.T) {
	ref := func(store, name string) *modelpb.SecretRef { return &modelpb.SecretRef{Store: store, Name: name} }
	tests := []struct {
		name          string
		environment   func(store string) *modelpb.Environment
		secret, store string // the codes of removing each
	}{
		{"not used", func(string) *modelpb.Environment { return nil }, "", ""},
		{"by a variable", func(s string) *modelpb.Environment {
			return &modelpb.Environment{Env: map[string]*modelpb.EnvValue{"KEY": {EnvValue: &modelpb.EnvValue_Secret{Secret: ref(s, "key")}}}}
		}, "secret-in-use", "store-in-use"},
		{"by a file", func(s string) *modelpb.Environment {
			return &modelpb.Environment{Files: []*modelpb.SecretFile{{Path: "/key", Secret: ref(s, "key")}}}
		}, "secret-in-use", "store-in-use"},
		{"by the whole store", func(s string) *modelpb.Environment { return &modelpb.Environment{EnvFrom: []string{s}} }, "", "store-in-use"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := start(t)
			store := c.store("key", "v", "other", "w")
			m := c.run(inside(func(in *modelpb.Inside) { in.Environment = tt.environment(store) }))
			remove := func(name string) error {
				_, err := c.api.Secret.Remove(c.ctx, &secretpb.RemoveRequest{Secret: ref(store, name)})
				return err
			}
			removeStore := func() error {
				_, err := c.api.Secret.RemoveStore(c.ctx, &secretpb.RemoveStoreRequest{Store: store})
				return err
			}
			setAll := func() error {
				_, err := c.api.Secret.SetAll(c.ctx, &secretpb.SetAllRequest{Store: store, Secrets: map[string][]byte{"new": nil}})
				return err
			}
			refused(t, remove("other"), "")
			refused(t, removeStore(), tt.store)
			if tt.store == "" {
				return
			}
			refused(t, setAll(), tt.secret)
			if tt.secret != "" {
				refused(t, remove("key"), tt.secret)
			}
			// A stopped machine still refers to them, and one that is gone does not.
			c.stop(m.Id)
			refused(t, removeStore(), tt.store)
			must(c.api.Machine.Remove(c.ctx, &machinepb.RemoveRequest{Machine: m.Id}))(t)
			refused(t, removeStore(), "")
			refused(t, removeStore(), "no-such-store")
		})
	}
}

func TestRoomForMemory(t *testing.T) {
	tests := []struct {
		name       string
		workers    []string
		memory     uint64
		overcommit float64
		inUse      uint64
		size       uint64
		fit        int
	}{
		{"twice its memory", []string{"a"}, 4 * gib, 2, 0, gib, 8},
		{"no overcommit", []string{"a"}, 4 * gib, 1, 0, gib, 4},
		{"two workers", []string{"a", "b"}, 2 * gib, 1, 0, gib, 4},
		{"larger than a worker", []string{"a"}, 4 * gib, 2, 0, 5 * gib, 0},
		{"memory in use", []string{"a"}, 4 * gib, 2, 3*gib + 1, gib, 0},
		{"no cap", []string{"a"}, 4 * gib, 0, 0, 4 * gib, 10}, // as many as are asked for
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := start(t, Workers(tt.workers...))
			c.CapacityMemory(tt.memory, tt.overcommit)
			c.MemoryInUse(tt.inUse)
			fit := 0
			for range 10 {
				_, err := c.create(size(tt.size))
				if err != nil {
					refused(t, err, "no-room")
					if !client.IsClass(err, client.Exhausted) {
						t.Errorf("got the class of %v, want exhausted", err)
					}
					break
				}
				fit++
			}
			if fit != tt.fit || len(c.machines(nil)) != fit {
				t.Errorf("%d machines fit and %d are there, want %d", fit, len(c.machines(nil)), tt.fit)
			}
		})
	}
}

func TestWhereMachinesGo(t *testing.T) {
	c := start(t, Workers("a", "b"))
	var on []string
	for _, memory := range []uint64{2 * gib, gib, gib / 2, gib} {
		on = append(on, c.run(size(memory)).GetOn())
	}
	if want := []string{"a", "b", "b", "b"}; !slices.Equal(on, want) {
		t.Errorf("they went to %v, want %v: the worker that gave the least", on, want)
	}
}

func TestAStartWaitsForRoom(t *testing.T) {
	c := start(t)
	c.CapacityMemory(2*gib, 1)
	first := c.run(size(2 * gib)).Id
	c.stop(first)
	second := c.run(size(2 * gib)).Id

	must(c.api.Machine.Start(c.ctx, &machinepb.StartRequest{Machine: first}))(t)
	c.Idle()
	if waits := c.is(first, stopped); waits.Wanted != running || waits.GetWaiting() == "" || waits.On != nil {
		t.Errorf("got %v, want a machine that waits for room", waits)
	}
	c.stop(second)
	c.Idle()
	if runs := c.is(first, running); runs.Waiting != nil {
		t.Errorf("it runs, and still waits for %q", runs.GetWaiting())
	}
}

func TestPhases(t *testing.T) {
	ops := map[string]struct {
		call func(c *cluster, id string) error
		from []modelpb.Phase
		to   modelpb.Phase
	}{
		"start": {func(c *cluster, id string) error {
			_, err := c.api.Machine.Start(c.ctx, &machinepb.StartRequest{Machine: id})
			return err
		}, []modelpb.Phase{stopped}, running},
		"stop": {func(c *cluster, id string) error {
			_, err := c.api.Machine.Stop(c.ctx, &machinepb.StopRequest{Machine: id})
			return err
		}, []modelpb.Phase{running, paused, hibernated, stopped}, stopped},
		"pause": {func(c *cluster, id string) error {
			_, err := c.api.Machine.Pause(c.ctx, &machinepb.PauseRequest{Machine: id})
			return err
		}, []modelpb.Phase{running}, paused},
		"resume": {func(c *cluster, id string) error {
			_, err := c.api.Machine.Resume(c.ctx, &machinepb.ResumeRequest{Machine: id})
			return err
		}, []modelpb.Phase{paused}, running},
		"hibernate": {func(c *cluster, id string) error {
			_, err := c.api.Machine.Hibernate(c.ctx, &machinepb.HibernateRequest{Machine: id})
			return err
		}, []modelpb.Phase{running, paused}, hibernated},
		"wake": {func(c *cluster, id string) error {
			_, err := c.api.Machine.Wake(c.ctx, &machinepb.WakeRequest{Machine: id})
			return err
		}, []modelpb.Phase{hibernated}, running},
	}
	reach := map[modelpb.Phase][]string{running: nil, stopped: {"stop"}, paused: {"pause"}, hibernated: {"hibernate"}}
	for name, op := range ops {
		for phase, first := range reach {
			t.Run(name+" from "+phase.String(), func(t *testing.T) {
				c := start(t)
				id := c.run().Id
				for _, before := range first {
					refused(t, ops[before].call(c, id), "")
				}
				c.Idle()
				c.is(id, phase)
				err := op.call(c, id)
				c.Idle()
				if !slices.Contains(op.from, phase) {
					refused(t, err, "wrong-phase")
					c.is(id, phase)
					return
				}
				refused(t, err, "")
				if m := c.is(id, op.to); (m.On == nil) != (op.to == stopped || op.to == hibernated) {
					t.Errorf("in %v it is on %q", m.Phase, m.GetOn())
				}
			})
		}
	}
}

func TestResize(t *testing.T) {
	c := start(t)
	c.CapacityMemory(8*gib, 1)
	id := c.run(func(r *machinepb.CreateRequest) {
		r.GetStart().GetOci().Size.Most = &modelpb.MostGiven{Cpus: proto.Uint32(4), Memory: proto.Uint64(16 * gib)}
	}).Id
	tests := []struct {
		name   string
		cpus   *uint32
		memory *uint64
		code   string
	}{
		{"both", proto.Uint32(4), proto.Uint64(2 * gib), ""},
		{"too many processors", proto.Uint32(5), nil, "over-most"},
		{"too much memory", nil, proto.Uint64(17 * gib), "over-most"},
		{"not a step", nil, proto.Uint64(2*gib + 1), "not-a-step"},
		{"more than the worker has", nil, proto.Uint64(9 * gib), "no-room"},
		{"back", proto.Uint32(1), proto.Uint64(gib), ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := c.api.Machine.Resize(c.ctx, &machinepb.ResizeRequest{Machine: id, Cpus: tt.cpus, Memory: tt.memory})
			refused(t, err, tt.code)
		})
	}
	c.stop(id)
	_, err := c.api.Machine.Resize(c.ctx, &machinepb.ResizeRequest{Machine: id, Cpus: proto.Uint32(2)})
	refused(t, err, "wrong-phase")
}

func TestPlugAndUnplug(t *testing.T) {
	c := start(t)
	id, data := c.run().Id, must(c.api.Disk.Create(c.ctx, &diskpb.CreateRequest{Size: gib}))(t).Id
	plug := func(d *modelpb.Device) error {
		_, err := c.api.Machine.Plug(c.ctx, &machinepb.PlugRequest{Machine: id, Device: d})
		return err
	}
	unplug := func(name string) error {
		_, err := c.api.Machine.Unplug(c.ctx, &machinepb.UnplugRequest{Machine: id, Name: name})
		return err
	}
	refused(t, plug(block("eth0", data)), "name-in-use")
	refused(t, plug(block("data", data)), "")
	refused(t, plug(block("more", data)), "disk-in-use")
	refused(t, unplug("boot"), "boot-block-stays")
	refused(t, unplug("none"), "no-such-device")
	refused(t, unplug("data"), "")
	if n := len(c.get(id).Shape.Devices); n != 2 {
		t.Errorf("%d devices are left, want 2", n)
	}
}

func TestMove(t *testing.T) {
	c := start(t, Workers("a", "b"))
	id := c.run().Id
	move := func(to *string) error {
		_, err := c.api.Machine.Move(c.ctx, &machinepb.MoveRequest{Machine: id, To: to})
		return err
	}
	refused(t, move(proto.String("c")), "no-such-node")
	refused(t, move(proto.String("a")), "") // it is there
	refused(t, move(nil), "")
	c.Idle()
	if on := c.is(id, running).GetOn(); on != "b" {
		t.Errorf("it is on %q, want b", on)
	}
	c.stop(id)
	refused(t, move(nil), "wrong-phase")
}

// The progress of a move is told from its beginning, whenever somebody asks while it is under way.
func TestMoving(t *testing.T) {
	c := start(t, Workers("a", "b"))
	id := c.run().Id
	follow := func() ([]*machinepb.MoveProgress, error) {
		stream, err := c.api.Machine.Moving(c.ctx, &machinepb.MovingRequest{Machine: id})
		if err != nil {
			return nil, err
		}
		var all []*machinepb.MoveProgress
		for {
			one, err := stream.Recv()
			if err == io.EOF {
				return all, nil
			}
			if err != nil {
				return all, err
			}
			all = append(all, one)
			if one.Step == machinepb.MoveProgress_STEP_COPYING_MEMORY {
				c.HoldMoves(MoveArrives)
			}
			if one.Step == machinepb.MoveProgress_STEP_SWITCHING_OVER {
				if now := c.is(id, running); now.GetOn() != "b" || now.GetArriving().GetFrom() != "a" || now.Moving != nil {
					t.Errorf("on %q, arriving %v, moving %v", now.GetOn(), now.GetArriving(), now.Moving)
				}
				_, err := c.api.Machine.Move(c.ctx, &machinepb.MoveRequest{Machine: id})
				refused(t, err, "wrong-phase")
				c.HoldMoves(MoveGoes)
			}
		}
	}
	_, err := follow()
	refused(t, err, "not-moving")

	c.HoldMoves(MoveCopies)
	must(c.api.Machine.Move(c.ctx, &machinepb.MoveRequest{Machine: id}))(t)
	all, err := follow()
	if last := len(all) - 1; err != nil || last != 3 || all[last].Step != machinepb.MoveProgress_STEP_DONE || all[last].GetHeldStill() != HeldStill {
		t.Errorf("told %v, %v", all, err)
	}

	c.CallOffMove("too busy")
	c.HoldMoves(MoveCopies)
	must(c.api.Machine.Move(c.ctx, &machinepb.MoveRequest{Machine: id, To: proto.String("a")}))(t)
	c.HoldMoves(MoveGoes)
	c.Idle()
	if now := c.is(id, running); now.GetOn() != "b" || now.GetCalledOff().GetWhy() != "too busy" || now.Moving != nil {
		t.Errorf("on %q, called off %v", now.GetOn(), now.GetCalledOff())
	}
}

func TestNetworks(t *testing.T) {
	c := start(t)
	create := func(block string) (*modelpb.Network, error) {
		return c.api.Network.Create(c.ctx, &networkpb.CreateRequest{Range: proto.String(block)})
	}
	n := must(create("10.65.0.0/30"))(t)
	for _, tt := range []struct{ block, code string }{
		{"10.65.0.0/24", "range-taken"},
		{"10.64.0.0/24", "not-in-addresses"}, // it holds the gateway
		{"192.168.0.0/24", "not-in-addresses"},
		{"nonsense", "not-in-addresses"},
	} {
		t.Run(tt.block, func(t *testing.T) {
			_, err := create(tt.block)
			refused(t, err, tt.code)
		})
	}
	// Of four addresses, one is for a machine.
	on := func(r *machinepb.CreateRequest) { r.Devices = []*modelpb.Device{eth0(n.Id)} }
	m := c.run(on)
	if got := m.Shape.Devices[1].GetNet().GetAddress(); got != "10.65.0.2" {
		t.Errorf("the address is %s, want 10.65.0.2", got)
	}
	_, err := c.create(on)
	refused(t, err, "no-address-free")

	remove := func() error {
		_, err := c.api.Network.Remove(c.ctx, &networkpb.RemoveRequest{Network: n.Id})
		return err
	}
	refused(t, remove(), "network-in-use")
	c.stop(m.Id)
	must(c.api.Machine.Remove(c.ctx, &machinepb.RemoveRequest{Machine: m.Id}))(t)
	refused(t, remove(), "")
}

func TestEndCommand(t *testing.T) {
	tests := []struct {
		name  string
		when  modelpb.WhenItEnds
		opts  []Option
		code  int32
		phase modelpb.Phase
		ended bool
	}{
		{"stop", modelpb.WhenItEnds_WHEN_IT_ENDS_STOP, nil, 3, stopped, true},
		{"restart", modelpb.WhenItEnds_WHEN_IT_ENDS_RESTART, nil, 3, running, false},
		{"restart, and say so", modelpb.WhenItEnds_WHEN_IT_ENDS_RESTART, []Option{EndedOnRestart()}, 3, running, true},
		{"restart on failure, failed", modelpb.WhenItEnds_WHEN_IT_ENDS_RESTART_ON_FAILURE, nil, 3, running, false},
		{"restart on failure, done", modelpb.WhenItEnds_WHEN_IT_ENDS_RESTART_ON_FAILURE, nil, 0, stopped, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := start(t, tt.opts...)
			id := c.run(inside(func(in *modelpb.Inside) { in.Run = &modelpb.Run{WhenItEnds: tt.when.Enum()} })).Id
			c.EndCommand(id, tt.code)
			m := c.is(id, tt.phase)
			if (m.Ended != nil) != tt.ended || m.GetCode() != 0 && m.GetCode() != tt.code {
				t.Errorf("ended is %v, want it set: %v, with %d", m.Ended, tt.ended, tt.code)
			}
		})
	}
	t.Run("a signal", func(t *testing.T) {
		c := start(t)
		id := c.run().Id
		c.KillCommand(id, "KILL")
		if m := c.is(id, stopped); m.GetSignal() != "KILL" {
			t.Errorf("ended is %v, want the signal", m.Ended)
		}
		must(c.api.Machine.Start(c.ctx, &machinepb.StartRequest{Machine: id}))(t)
		c.Idle()
		if m := c.is(id, running); m.Ended != nil {
			t.Errorf("it runs again, and ended is still %v", m.Ended)
		}
	})
}

func TestLoseWorker(t *testing.T) {
	c := start(t, Workers("a", "b"))
	id := c.run().Id
	follow := must(c.api.Inside.Logs(c.ctx, &insidepb.LogsRequest{Machine: id, Follow: proto.Bool(true)}))(t)
	must(follow.Header())(t)
	c.LoseWorker("a")
	if _, err := follow.Recv(); err == nil {
		t.Error("the logs of a lost machine go on")
	}
	if m := c.is(id, running); m.GetOn() != "a" {
		t.Errorf("it is on %q, want it where it was", m.GetOn())
	}
	_, err := c.api.Exec(c.ctx, id, []string{"true"}, client.ExecOptions{})
	refused(t, err, "unreachable")
	must(c.api.Machine.Stop(c.ctx, &machinepb.StopRequest{Machine: id}))(t)
	c.Idle()
	boot := c.is(id, stopped).GetShape().GetDevices()[0].GetBlock().GetDisk()
	must(c.api.Machine.Remove(c.ctx, &machinepb.RemoveRequest{Machine: id}))(t)
	_, err = c.api.Disk.Remove(c.ctx, &diskpb.RemoveRequest{Disk: boot})
	refused(t, err, "disk-not-let-go")
	if on := c.run().GetOn(); on != "b" {
		t.Errorf("a new machine went to %q, want the worker that is left", on)
	}
	c.RestoreWorker("a")
	must(c.api.Disk.Remove(c.ctx, &diskpb.RemoveRequest{Disk: boot}))(t)
}

func TestRebootWorker(t *testing.T) {
	c := start(t, Workers("a"))
	id := c.run().Id
	c.LoseWorker("a")
	c.RebootWorker("a")
	c.Idle()
	if m := c.is(id, running); m.GetOn() != "a" {
		t.Errorf("it is on %q, want it where it was", m.GetOn())
	}
	if _, err := c.api.Exec(c.ctx, id, []string{"true"}, client.ExecOptions{}); err != nil {
		t.Errorf("the machine that was started again does not answer: %v", err)
	}
	stops := 0
	events := must(c.api.Cluster.Events(c.ctx, &clusterapi.EventsRequest{After: proto.Uint64(0), Follow: proto.Bool(false), Machine: &id}))(t)
	for event, err := events.Recv(); err == nil; event, err = events.Recv() {
		if event.GetMachinePhase().GetTo() == stopped && event.GetMachinePhase().GetFrom() == running {
			stops++
		}
	}
	if stops != 1 {
		t.Errorf("it stopped %d times, want once", stops)
	}
}

func TestExec(t *testing.T) {
	c := start(t)
	store := c.store("TOKEN", "t", "B", "store")
	id := c.run(inside(func(in *modelpb.Inside) {
		in.Environment = &modelpb.Environment{
			EnvFrom: []string{store},
			Env: map[string]*modelpb.EnvValue{
				"B": {EnvValue: &modelpb.EnvValue_Value{Value: "own"}},
				"C": {EnvValue: &modelpb.EnvValue_Secret{Secret: &modelpb.SecretRef{Store: store, Name: "TOKEN"}}},
			},
		}
	})).Id
	if r := must(c.api.Exec(c.ctx, id, []string{"true"}, client.ExecOptions{}))(t); r.Code != 0 || len(r.Output) != 0 {
		t.Errorf("a command nobody described gave %v, want nothing", r)
	}
	var got Command
	c.OnExec(func(ctx context.Context, command Command) (Ran, error) {
		got = command
		switch command.Args[0] {
		case "hang":
			<-ctx.Done()
			return Ran{}, ctx.Err()
		case "refuse":
			return Ran{}, NoLeader()
		}
		return Ran{Output: command.Input, Errors: []byte("oh"), Code: 3}, nil
	})
	r := must(c.api.Exec(c.ctx, id, []string{"cat", "-"}, client.ExecOptions{Input: []byte("in"), Env: pairs("D", "exec"), Cwd: "/x", User: "me"}))(t)
	if string(r.Output) != "in" || string(r.Errors) != "oh" || r.Code != 3 {
		t.Errorf("got %+v, want what the test said", r)
	}
	if got.Machine != id || got.Cwd != "/x" || got.User != "me" || !slices.Equal(got.Args, []string{"cat", "-"}) {
		t.Errorf("the command was %+v", got)
	}
	for name, want := range pairs("TOKEN", "t", "B", "own", "C", "t", "D", "exec", "PATH", "/usr/local/bin:/usr/bin:/bin") {
		if got.Env[name] != want {
			t.Errorf("%s is %q, want %q", name, got.Env[name], want)
		}
	}
	_, err := c.api.Exec(c.ctx, id, []string{"refuse"}, client.ExecOptions{})
	refused(t, err, client.CodeNoLeader)

	// A machine that stops takes its commands along.
	ended := make(chan error, 1)
	go func() {
		_, err := c.api.Exec(c.ctx, id, []string{"hang"}, client.ExecOptions{})
		ended <- err
	}()
	stream := must(c.api.Inside.Logs(c.ctx, &insidepb.LogsRequest{Machine: id, Follow: proto.Bool(true)}))(t)
	must(stream.Header())(t)
	c.stop(id)
	if err := <-ended; !client.Is(err, "unreachable") && !client.Is(err, "wrong-phase") {
		t.Errorf("got %v, want a failure of the machine", err)
	}
	_, err = c.api.Exec(c.ctx, id, []string{"true"}, client.ExecOptions{})
	refused(t, err, "wrong-phase")
	_, err = c.api.Exec(c.ctx, "mch_0", []string{"true"}, client.ExecOptions{})
	refused(t, err, "no-such-machine")
}

func TestLogs(t *testing.T) {
	c := start(t)
	id := c.run().Id
	for _, line := range []string{"one", "two", "three"} {
		c.Log(id, insidepb.Line_STREAM_OUTPUT, line)
	}
	stream := must(c.api.Inside.Logs(c.ctx, &insidepb.LogsRequest{Machine: id, Tail: proto.Uint32(2), Follow: proto.Bool(true)}))(t)
	next := func(want string) {
		t.Helper()
		if line := must(stream.Recv())(t); line.Line != want {
			t.Errorf("got %q, want %q", line.Line, want)
		}
	}
	next("two")
	next("three")
	c.Log(id, insidepb.Line_STREAM_OUTPUT, "four")
	next("four")
	c.stop(id)
	if _, err := stream.Recv(); err == nil {
		t.Error("the logs go on after the machine stopped")
	}
}

func TestEnvironmentReplacesAll(t *testing.T) {
	c := start(t)
	store := c.store("key", "v")
	id := c.run(inside(func(in *modelpb.Inside) { in.Environment = &modelpb.Environment{EnvFrom: []string{store}} })).Id
	set := func(e *modelpb.Environment) error {
		_, err := c.api.Inside.Environment(c.ctx, &insidepb.EnvironmentRequest{Machine: id, Environment: e})
		return err
	}
	refused(t, set(&modelpb.Environment{EnvFrom: []string{"sto_0"}}), "no-such-store")
	refused(t, set(&modelpb.Environment{}), "")
	must(c.api.Secret.RemoveStore(c.ctx, &secretpb.RemoveStoreRequest{Store: store}))(t) // no longer used
}
