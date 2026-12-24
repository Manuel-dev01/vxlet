package client

import (
	"context"
	"errors"
	"io"
	"slices"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"

	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	clusterapi "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/cluster"
	insidepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/inside"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// calls keeps what Observe is told.
type calls struct {
	mu  sync.Mutex
	all []Call
}

func (c *calls) observe(one Call) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.all = append(c.all, one)
}

// next waits for the calls told of since the last time, which are to be n, and gives what came of each.
func (c *calls) next(t *testing.T, n int) (outcomes []string) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
		c.mu.Lock()
		all := c.all
		if len(all) >= n {
			c.all = nil
		}
		c.mu.Unlock()
		if len(all) < n && time.Now().Before(end) {
			continue
		}
		for _, one := range all {
			outcome := one.Method + " " + one.Guest + " ok"
			if one.Err != nil {
				f, ok := errors.AsType[*Failure](one.Err)
				if !ok {
					t.Fatalf("%s: a %T", one.Method, one.Err)
				}
				outcome = one.Method + " " + one.Guest + " " + f.Code
			}
			if one.Took < 0 || one.Method == machinepb.Machine_Get_FullMethodName && one.Took < 20*time.Millisecond {
				t.Errorf("%s took %v", one.Method, one.Took)
			}
			outcomes = append(outcomes, outcome)
		}
		return outcomes
	}
}

func TestObserve(t *testing.T) {
	tries := 0
	events := func(_ *clusterapi.EventsRequest, stream clusterapi.Cluster_EventsServer) error {
		return stream.Send(&clusterapi.Event{At: 1})
	}
	call := func(stream insidepb.Inside_CallServer) error {
		for {
			if _, err := stream.Recv(); err == io.EOF {
				return stream.Send(&insidepb.Chunk{})
			} else if err != nil {
				return err
			}
		}
	}
	wire := serve(t, func(s *grpc.Server) {
		machinepb.RegisterMachineServer(s, &machines{get: func(_ context.Context, r *machinepb.GetRequest) (*clusterpb.Placed, error) {
			tries++
			time.Sleep(25 * time.Millisecond)
			switch {
			case r.GetMachine() == "gone":
				return nil, detailed(t, codes.NotFound, "there is no such machine", &modelpb.NoSuchMachine{})
			case tries == 1:
				return nil, detailed(t, codes.Unavailable, "no leader", &clusterpb.NoLeader{})
			}
			return &clusterpb.Placed{}, nil
		}})
		clusterapi.RegisterClusterServer(s, &clusters{events: func(r *clusterapi.EventsRequest, stream clusterapi.Cluster_EventsServer) error {
			return events(r, stream)
		}})
		insidepb.RegisterInsideServer(s, &insides{call: func(stream insidepb.Inside_CallServer) error { return call(stream) }})
	})
	var told calls
	c := wire.client(t, Config{Observe: told.observe})
	ctx := within(t, 10*time.Second)
	want := func(what string, outcomes ...string) {
		t.Helper()
		got := told.next(t, len(outcomes))
		slices.Sort(got)
		slices.Sort(outcomes)
		if !slices.Equal(got, outcomes) {
			t.Errorf("%s: told of %q, want %q", what, got, outcomes)
		}
	}
	const get, follow, inside = machinepb.Machine_Get_FullMethodName, clusterapi.Cluster_Events_FullMethodName, insidepb.Inside_Call_FullMethodName

	if _, err := c.Machine.Get(ctx, &machinepb.GetRequest{Machine: "m"}); err != nil || tries != 2 {
		t.Fatalf("%v after %d tries", err, tries)
	}
	want("a call that was repeated is one", get+"  ok")
	_, _ = c.Machine.Get(ctx, &machinepb.GetRequest{Machine: "gone"})
	want("a call that fails", get+"  no-such-machine")

	stream, err := c.Cluster.Events(ctx, &clusterapi.EventsRequest{})
	for err == nil {
		_, err = stream.Recv()
	}
	want("a stream that ends", follow+"  ok")

	events = func(_ *clusterapi.EventsRequest, stream clusterapi.Cluster_EventsServer) error {
		<-stream.Context().Done()
		return nil
	}
	left, leave := context.WithCancel(ctx)
	if _, err := c.Cluster.Events(left, &clusterapi.EventsRequest{}); err != nil {
		t.Fatal(err)
	}
	if got := told.next(t, 0); len(got) != 0 {
		t.Errorf("told of a stream that goes on: %q", got)
	}
	leave()
	want("a stream that its caller leaves", follow+"  cancelled")

	guest := c.GuestConn("m", "vxlet-agent")
	if err := guest.Invoke(ctx, "/a.Agent/Status", &modelpb.Labels{}, &modelpb.Labels{}); err != nil {
		t.Fatal(err)
	}
	want("a call of a guest service", inside+"  ok", "/a.Agent/Status vxlet-agent ok")
	call = func(insidepb.Inside_CallServer) error {
		return detailed(t, codes.NotFound, "there is no such machine", &modelpb.NoSuchMachine{})
	}
	_ = guest.Invoke(ctx, "/a.Agent/Status", &modelpb.Labels{}, &modelpb.Labels{})
	want("one that fails", inside+"  no-such-machine", "/a.Agent/Status vxlet-agent no-such-machine")
}
