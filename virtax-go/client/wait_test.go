package client

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	clusterapi "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/cluster"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	pointpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/point"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

const (
	stopped    = modelpb.Phase_PHASE_STOPPED
	running    = modelpb.Phase_PHASE_RUNNING
	hibernated = modelpb.Phase_PHASE_HIBERNATED
)

func TestDiskReady(t *testing.T) {
	missing := detailed(t, codes.NotFound, "no such disk", &modelpb.NoSuchDisk{Disk: "dsk_1"})
	for _, test := range []struct {
		name  string
		disk  *modelpb.Disk
		err   error
		code  string
		class Class
	}{
		{name: "ready", disk: &modelpb.Disk{Id: "dsk_1", Ready: true}},
		{name: "failed", disk: &modelpb.Disk{Id: "dsk_1", Failed: proto.String("no such image")}, code: CodeNeverReady, class: Conflict},
		{name: "neither", disk: &modelpb.Disk{Id: "dsk_1"}, code: "not-ready", class: Conflict},
		{name: "missing", err: missing, code: "no-such-disk", class: Missing},
	} {
		t.Run(test.name, func(t *testing.T) {
			w := serve(t, func(s *grpc.Server) {
				diskpb.RegisterDiskServer(s, &disks{ready: func(_ context.Context, r *diskpb.ReadyRequest) (*modelpb.Disk, error) {
					if r.GetDisk() != "dsk_1" {
						t.Errorf("asked for %q", r.GetDisk())
					}
					return test.disk, test.err
				}})
			})
			disk, err := w.client(t, Config{}).DiskReady(within(t, 5*time.Second), "dsk_1")
			if test.code == "" {
				if err != nil || !disk.GetReady() {
					t.Fatalf("got %v, %v", disk, err)
				}
				return
			}
			f := wantCode(t, err, test.code, test.class)
			if test.code == CodeNeverReady {
				why, ok := f.Detail.(*modelpb.NeverReady)
				if !ok || why.GetWhy() != "no such image" || !strings.Contains(f.Error(), "no such image") || disk == nil {
					t.Errorf("the reason was lost: %v, detail %v, disk %v", f, f.Detail, disk)
				}
			}
		})
	}
}

func TestPointReady(t *testing.T) {
	answer := &modelpb.Point{Id: "pnt_1", Failed: proto.String("the pool is full")}
	w := serve(t, func(s *grpc.Server) {
		pointpb.RegisterPointServer(s, &points{ready: func(context.Context, *pointpb.ReadyRequest) (*modelpb.Point, error) {
			return answer, nil
		}})
	})
	c := w.client(t, Config{})
	_, err := c.PointReady(within(t, 5*time.Second), "pnt_1")
	f := wantCode(t, err, CodePointFailed, Conflict)
	if why, ok := f.Detail.(*modelpb.PointFailed); !ok || why.GetWhy() != "the pool is full" {
		t.Errorf("the detail is %v", f.Detail)
	}
	answer = &modelpb.Point{Id: "pnt_1", Ready: true}
	if point, err := c.PointReady(within(t, 5*time.Second), "pnt_1"); err != nil || !point.GetReady() {
		t.Errorf("got %v, %v", point, err)
	}
}

func seen(phase, wanted modelpb.Phase) *clusterpb.Placed {
	return &clusterpb.Placed{Id: "mch_1", Phase: phase, Wanted: wanted}
}

func TestUntilPhase(t *testing.T) {
	calledOff := func(doing clusterpb.Doing) *clusterpb.Placed {
		p := seen(stopped, stopped)
		p.CalledOff = &clusterpb.LastCalledOff{Doing: doing, Why: "no room was left"}
		return p
	}
	missing := detailed(t, codes.NotFound, "", &modelpb.NoSuchMachine{Machine: "mch_1"})
	unproven := detailed(t, codes.PermissionDenied, "", &modelpb.NoSuchMachine{})
	busy := detailed(t, codes.Unavailable, "", &clusterpb.OutcomeUnknown{}) // not repeated by the interceptor

	for _, test := range []struct {
		name  string
		until modelpb.Phase
		looks []any  // what Get answers in turn; the last one stays
		news  int    // events the stream has to tell, one for each look after the first
		poll  bool   // whether looking without an event is on
		code  string // "" for success
		class Class
		why   bool // the failure carries called_off
	}{
		{name: "there already", until: running, looks: []any{seen(running, running)}},
		{name: "after events", until: running, looks: []any{seen(stopped, running), seen(stopped, running), seen(stopped, running), seen(running, running)}, news: 4},
		{name: "after a lost stream, by looking", until: running, looks: []any{seen(stopped, running), seen(stopped, running), seen(stopped, running), seen(stopped, running), seen(running, running)}, poll: true},
		{name: "reached though wanted elsewhere since", until: running, looks: []any{seen(running, stopped)}},
		{name: "a start called off", until: running, looks: []any{seen(stopped, running), calledOff(clusterpb.Doing_DOING_START)}, news: 1, code: CodeCalledOff, class: Conflict, why: true},
		{name: "a hibernation called off", until: hibernated, looks: []any{calledOff(clusterpb.Doing_DOING_HIBERNATION)}, code: CodeCalledOff, class: Conflict, why: true},
		{name: "overtaken, with an old story", until: running, looks: []any{calledOff(clusterpb.Doing_DOING_MOVE)}, code: CodeOvertaken, class: Conflict, why: true},
		{name: "overtaken", until: running, looks: []any{seen(stopped, running), seen(stopped, stopped)}, news: 1, code: CodeOvertaken, class: Conflict},
		{name: "removed", until: stopped, looks: []any{seen(running, stopped), missing}, news: 1, code: "no-such-machine", class: Missing},
		{name: "not allowed", until: stopped, looks: []any{unproven}, code: "no-such-machine", class: Forbidden},
		{name: "a look that fails for now", until: running, looks: []any{busy, seen(running, running)}, poll: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			var looks atomic.Int32
			looked := make(chan struct{}, 100)
			w := serve(t, func(s *grpc.Server) {
				machinepb.RegisterMachineServer(s, &machines{get: func(context.Context, *machinepb.GetRequest) (*clusterpb.Placed, error) {
					n := min(int(looks.Add(1)), len(test.looks))
					looked <- struct{}{}
					if err, ok := test.looks[n-1].(error); ok {
						return nil, err
					}
					return test.looks[n-1].(*clusterpb.Placed), nil
				}})
				clusterapi.RegisterClusterServer(s, &clusters{events: func(r *clusterapi.EventsRequest, stream clusterapi.Cluster_EventsServer) error {
					if r.GetMachine() != "mch_1" || !r.GetFollow() {
						t.Errorf("the events asked for are %v", r)
					}
					for i := range test.news {
						select { // each event comes after a look, so that it is the event that brings the next
						case <-looked:
						case <-stream.Context().Done():
							return nil
						}
						if err := stream.Send(&clusterapi.Event{At: uint64(i + 1)}); err != nil {
							return err
						}
					}
					if test.poll {
						return detailed(t, codes.InvalidArgument, "", &modelpb.NoSuchDevice{}) // gone for good
					}
					<-stream.Context().Done()
					return nil
				}})
			})
			c := w.client(t, Config{}, func(times *timing) {
				if !test.poll {
					times.poll = time.Hour
				}
			})
			placed, err := c.UntilPhase(within(t, 5*time.Second), "mch_1", test.until)
			noFollowers(t)
			if test.code == "" {
				if err != nil || placed.GetPhase() != test.until {
					t.Fatalf("got %v, %v", placed, err)
				}
				return
			}
			f := wantCode(t, err, test.code, test.class)
			off, ok := f.Detail.(*clusterpb.LastCalledOff)
			if ok != test.why || (ok && off.GetWhy() != "no room was left") {
				t.Errorf("the detail is %v", f.Detail)
			}
			if test.class == Conflict && placed == nil {
				t.Error("the machine as last seen is missing")
			}
		})
	}
}

// The stream is there before the first look: otherwise a phase that is reached between the two would
// be missed until the slow poll.
func TestUntilPhaseFollowsFirst(t *testing.T) {
	var follows atomic.Bool
	w := serve(t, func(s *grpc.Server) {
		machinepb.RegisterMachineServer(s, &machines{get: func(context.Context, *machinepb.GetRequest) (*clusterpb.Placed, error) {
			if follows.Load() {
				return seen(running, running), nil
			}
			return seen(stopped, running), nil // the stream was opened, and the server has not read it yet
		}})
		clusterapi.RegisterClusterServer(s, &clusters{events: func(_ *clusterapi.EventsRequest, stream clusterapi.Cluster_EventsServer) error {
			follows.Store(true)
			if err := stream.SendHeader(nil); err != nil {
				return err
			}
			<-stream.Context().Done()
			return nil
		}})
	})
	// Neither an event nor the poll can help here: only the look after the server's headers.
	c := w.client(t, Config{}, func(times *timing) { times.poll, times.settle = time.Hour, time.Hour })
	if _, err := c.UntilPhase(within(t, 5*time.Second), "mch_1", running); err != nil {
		t.Fatal(err)
	}
}

func TestUntilPhaseEndsWithTheContext(t *testing.T) {
	waiting := seen(stopped, running)
	waiting.Waiting = proto.String("its files are not there yet")
	w := serve(t, func(s *grpc.Server) {
		machinepb.RegisterMachineServer(s, &machines{get: func(context.Context, *machinepb.GetRequest) (*clusterpb.Placed, error) {
			return waiting, nil
		}})
		clusterapi.RegisterClusterServer(s, &clusters{events: func(_ *clusterapi.EventsRequest, stream clusterapi.Cluster_EventsServer) error {
			<-stream.Context().Done()
			return nil
		}})
	})
	c := w.client(t, Config{})
	placed, err := c.UntilPhase(within(t, 100*time.Millisecond), "mch_1", running)
	f := wantCode(t, err, CodeTimedOut, Unavailable)
	if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(f.Error(), "its files are not there yet") || placed.GetId() != "mch_1" {
		t.Errorf("got %v and the machine %v", f, placed)
	}
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(20*time.Millisecond, cancel)
	_, err = c.UntilPhase(ctx, "mch_1", running)
	wantCode(t, err, CodeCancelled, Unavailable)
	noFollowers(t)
}
