package client

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	insidepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/inside"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

func TestWhatIsRepeated(t *testing.T) {
	noLeader := detailed(t, codes.Unavailable, "", &clusterpb.NoLeader{})
	noLeaderInWords := status.Error(codes.Unavailable, "no control node is leading right now")
	unknown := detailed(t, codes.Unavailable, "", &clusterpb.OutcomeUnknown{})
	unreachable := detailed(t, codes.Unavailable, "", &insidepb.Unreachable{})
	missing := detailed(t, codes.NotFound, "", &modelpb.NoSuchMachine{})
	// A server's own words that look like a dial that failed. The request did arrive.
	lookalike := status.Error(codes.Unavailable, `connection error: desc = "transport: Error while dialing: x"`)
	lost := errors.New("cut")

	for _, test := range []struct {
		name   string
		change bool
		refuse int32   // dials that fail before one succeeds
		meets  []error // what the first calls meet; the ones after them succeed
		calls  int32   // that reach the server
		code   string  // "" for success
	}{
		{name: "a change during an election", change: true, meets: []error{noLeader, noLeader, noLeaderInWords}, calls: 4},
		{name: "a read during an election", meets: []error{noLeader}, calls: 2},
		{name: "a change never sent", change: true, refuse: 2, calls: 1},
		{name: "a read never sent", refuse: 2, calls: 1},
		{name: "a read whose connection was lost", meets: []error{lost, lost}, calls: 3},
		{name: "a change whose connection was lost", change: true, meets: []error{lost}, calls: 1, code: CodeConnectionLost},
		{name: "a change with an unknown outcome", change: true, meets: []error{unknown}, calls: 1, code: CodeOutcomeUnknown},
		{name: "a read with an unknown outcome", meets: []error{unknown}, calls: 1, code: CodeOutcomeUnknown},
		{name: "a change that only looks unsent", change: true, meets: []error{lookalike}, calls: 1, code: CodeConnectionLost},
		{name: "a machine that does not answer", meets: []error{unreachable}, calls: 1, code: "unreachable"},
		{name: "a machine that is not there", meets: []error{missing}, calls: 1, code: "no-such-machine"},
	} {
		t.Run(test.name, func(t *testing.T) {
			var w *wire
			var calls atomic.Int32
			answer := func(ctx context.Context) (*clusterpb.Placed, error) {
				n := int(calls.Add(1))
				if n > len(test.meets) {
					return &clusterpb.Placed{Id: "mch_1"}, nil
				}
				if test.meets[n-1] == lost {
					w.cut()
					<-ctx.Done()
					return nil, ctx.Err()
				}
				return nil, test.meets[n-1]
			}
			w = serve(t, func(s *grpc.Server) {
				machinepb.RegisterMachineServer(s, &machines{
					get:    func(ctx context.Context, _ *machinepb.GetRequest) (*clusterpb.Placed, error) { return answer(ctx) },
					create: func(ctx context.Context, _ *machinepb.CreateRequest) (*clusterpb.Placed, error) { return answer(ctx) },
				})
			})
			w.refuse.Store(test.refuse)
			c := w.client(t, Config{RetryFor: 5 * time.Second})
			ctx := within(t, 8*time.Second)

			var placed *clusterpb.Placed
			var err error
			if test.change {
				placed, err = c.Machine.Create(ctx, &machinepb.CreateRequest{})
			} else {
				placed, err = c.Machine.Get(ctx, &machinepb.GetRequest{Machine: "mch_1"})
			}
			if test.code != "" {
				class := Unavailable
				if test.code == "no-such-machine" {
					class = Missing
				}
				wantCode(t, err, test.code, class)
			} else if err != nil || placed.GetId() != "mch_1" {
				t.Errorf("got %v and the error %v", placed, err)
			}
			if got := calls.Load(); got != test.calls {
				t.Errorf("the server was called %d times, want %d", got, test.calls)
			}
		})
	}
}

func TestRepeatingEnds(t *testing.T) {
	noLeader := detailed(t, codes.Unavailable, "no control node is leading right now", &clusterpb.NoLeader{})
	for _, test := range []struct {
		name     string
		retryFor time.Duration
		deadline time.Duration
		delay    time.Duration
		once     bool
		byCtx    bool
	}{
		{name: "after the window", retryFor: 30 * time.Millisecond, deadline: 5 * time.Second, delay: time.Millisecond},
		{name: "at once when turned off", retryFor: -1, deadline: 5 * time.Second, delay: time.Millisecond, once: true},
		{name: "with the context", retryFor: time.Hour, deadline: 50 * time.Millisecond, delay: time.Minute, once: true, byCtx: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			var calls atomic.Int32
			w := serve(t, func(s *grpc.Server) {
				machinepb.RegisterMachineServer(s, &machines{create: func(context.Context, *machinepb.CreateRequest) (*clusterpb.Placed, error) {
					calls.Add(1)
					return nil, noLeader
				}})
			})
			c := w.client(t, Config{RetryFor: test.retryFor}, func(times *timing) {
				times.delay = func(int) time.Duration { return test.delay }
			})
			_, err := c.Machine.Create(within(t, test.deadline), &machinepb.CreateRequest{})
			wantCode(t, err, CodeNoLeader, Unavailable)
			if got := errors.Is(err, context.DeadlineExceeded); got != test.byCtx {
				t.Errorf("errors.Is(context.DeadlineExceeded) is %v", got)
			}
			if got := calls.Load(); (got == 1) != test.once {
				t.Errorf("the server was called %d times", got)
			}
		})
	}
}

func TestStreamOpeningIsRepeated(t *testing.T) {
	var calls atomic.Int32
	w := serve(t, func(s *grpc.Server) {
		insidepb.RegisterInsideServer(s, &insides{exec: func(stream insidepb.Inside_ExecServer) error {
			calls.Add(1)
			return stream.Send(&insidepb.Written{Written: &insidepb.Written_Exited{Exited: &insidepb.Exited{Exited: &insidepb.Exited_Code{}}}})
		}})
	})
	w.refuse.Store(2)
	c := w.client(t, Config{RetryFor: 5 * time.Second})
	if _, err := c.Exec(within(t, 8*time.Second), "mch_1", []string{"true"}, ExecOptions{}); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 1 || w.dials.Load() != 3 {
		t.Errorf("%d calls and %d dials, want 1 and 3", calls.Load(), w.dials.Load())
	}
}

func TestBackoff(t *testing.T) {
	for try, most := range []time.Duration{100, 200, 400, 800, 1600, 2000, 2000} {
		most *= time.Millisecond
		for range 50 {
			if got := backoff(try); got < most/2 || got >= most {
				t.Fatalf("backoff(%d) = %v, want from %v to %v", try, got, most/2, most)
			}
		}
	}
	if got := backoff(1 << 20); got < time.Second || got >= 2*time.Second {
		t.Errorf("backoff of a late try is %v", got)
	}
}
