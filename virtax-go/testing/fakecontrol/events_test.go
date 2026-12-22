package fakecontrol

import (
	"context"
	"slices"
	"sync"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	clusterapi "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/cluster"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

func positions(events []*clusterapi.Event) []uint64 {
	var at []uint64
	for _, event := range events {
		at = append(at, event.At)
	}
	return at
}

func TestTheRingHasAnEnd(t *testing.T) {
	c := start(t)
	c.EventsRing(4)
	for range 5 {
		c.disk() // two events each, after the one of the network
	}
	tests := []struct {
		name  string
		after uint64
		want  []uint64
	}{
		{"in the ring", 9, []uint64{10, 11}},
		{"just before the ring", 7, []uint64{8, 9, 10, 11}},
		{"older than the ring", 2, []uint64{8, 9, 10, 11}}, // 3 to 7 are missing, without a word
		{"the newest", 11, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := positions(c.history(tt.after)); !slices.Equal(got, tt.want) {
				t.Errorf("got %v, want %v", got, tt.want)
			}
		})
	}
}

func TestWhatEventsAreAbout(t *testing.T) {
	c := start(t, Workers("a", "b"))
	id := c.run().Id
	c.run()
	p := c.capture(id)
	c.AdvancePoint(p.Id)
	c.LoseWorker("b")

	about := c.history(0, func(r *clusterapi.EventsRequest) { r.Machine = &id })
	if len(about) != 4 || about[0].GetMachineCreated() == nil || about[1].GetMachinePhase().GetTo() != running ||
		about[2].GetPointCaptured() == nil || about[3].GetPointReady() == nil {
		t.Errorf("got %v, want the machine's own events and those of its point", about)
	}
	node := c.history(0, func(r *clusterapi.EventsRequest) { r.Node = proto.String("b") })
	if len(node) != 1 || node[0].GetNodeHealth().GetTo() != clusterapi.NodeHealth_TO_DEAD {
		t.Errorf("got %v, want the loss of the worker", node)
	}
}

func TestEventsFromNow(t *testing.T) {
	c := start(t)
	c.disk()
	stream := must(c.api.Cluster.Events(c.ctx, &clusterapi.EventsRequest{}))(t)
	must(stream.Header())(t)
	d := c.disk()
	if event := must(stream.Recv())(t); event.GetDiskCreated().GetDisk() != d {
		t.Errorf("the first event is %v, want the creation of %s", event, d)
	}
}

// A follower that was away for longer than the ring lasts is not told what it missed, and has to look.
func TestAFollowerThatMissedEvents(t *testing.T) {
	c := start(t)
	ctx, stop := context.WithCancel(c.ctx)
	var mu sync.Mutex
	var synced int
	var seen []uint64
	news := make(chan struct{}, 200)
	done := make(chan error, 1)
	go func() {
		done <- c.api.Follow(ctx, client.Handler{
			Resync: func(context.Context) { mu.Lock(); synced++; mu.Unlock(); news <- struct{}{} },
			Event: func(_ context.Context, e *clusterapi.Event) {
				mu.Lock()
				seen = append(seen, e.At)
				mu.Unlock()
				news <- struct{}{}
			},
		})
	}()
	until := func(what string, is func() bool) {
		t.Helper()
		for {
			mu.Lock()
			ok := is()
			mu.Unlock()
			if ok {
				return
			}
			select {
			case <-news:
			case <-c.ctx.Done():
				t.Fatalf("gave up waiting for %s", what)
			}
		}
	}
	until("the first look", func() bool { return synced == 1 })
	c.disk()
	until("the first events", func() bool { return len(seen) > 0 && seen[len(seen)-1] == 3 })

	c.EventsRing(10)
	c.FailNext("Cluster.Events", NoLeader(), 1) // so that it is away
	c.EndEvents()
	for range 25 {
		c.disk()
	}
	until("the newest event", func() bool { return seen[len(seen)-1] == 53 })
	stop()
	<-done
	if synced < 2 {
		t.Errorf("it looked %d times, want again after the gap", synced)
	}
	if len(c.Calls("Cluster.Events")) < 3 {
		t.Error("the stream was not opened again")
	}
}

func TestTotalsAndVersion(t *testing.T) {
	c := start(t, Workers("a", "b"))
	c.CapacityMemory(8*gib, 2)
	c.MemoryInUse(gib)
	c.run()
	got := must(c.api.Cluster.Totals(c.ctx, &clusterapi.TotalsRequest{}))(t)
	if got.Workers != 2 || got.Machines != 1 || got.Memory != 16*gib || got.MemoryUsed != 2*gib ||
		got.ByArchitecture[0].Architecture != modelpb.Architecture_ARCHITECTURE_X86_64 {
		t.Errorf("got %v", got)
	}
	if v := must(c.api.Cluster.Version(c.ctx, &clusterapi.VersionRequest{}))(t); v.Build == "" {
		t.Error("the version has no build")
	}
}

// Many callers at once: every change is made once and told once.
func TestManyAtOnce(t *testing.T) {
	s := &agents{}
	c := start(t, s.service(), Workers("a", "b", "c"), PointsReadyAtOnce())
	source := c.run(uses("agent", "one"))
	p := c.capture(source.Id)
	c.Idle()
	var all sync.WaitGroup
	for range 20 {
		boot := must(c.copy(p.Disks[0].Disk))(t).Id
		all.Go(func() {
			placed, err := c.forkOn(p, boot, eth0(c.net))
			if err == nil {
				_, err = c.api.UntilPhase(c.ctx, placed.Id, running)
			}
			if err == nil {
				_, err = c.api.Disk.List(c.ctx, &diskpb.ListRequest{})
			}
			if err != nil {
				t.Error(err)
			}
		})
	}
	all.Wait()
	taken := map[string]bool{}
	for _, m := range c.machines(nil) {
		taken[m.Shape.Devices[1].GetNet().GetAddress()] = true
	}
	if len(taken) != 21 {
		t.Errorf("21 machines have %d addresses", len(taken))
	}
}
