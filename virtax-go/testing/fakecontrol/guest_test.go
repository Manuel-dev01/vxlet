package fakecontrol

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	initpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/init"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// agent is a guest service that remembers what it was told, and nothing else.
type agent struct {
	initpb.UnimplementedGuestServer
	host Host
	seen func(a *agent, what string)
	slow func(initpb.Hook) bool

	mu   sync.Mutex
	told []string
}

func (a *agent) Register(to grpc.ServiceRegistrar) {
	initpb.RegisterGuestServer(to, a)
	to.RegisterService(&grpc.ServiceDesc{ServiceName: "test.Large", Methods: []grpc.MethodDesc{{
		MethodName: "Get",
		Handler: func(any, context.Context, func(any) error, grpc.UnaryServerInterceptor) (any, error) {
			return &initpb.ConfigureRequest{Config: strings.Repeat("x", 3*answerPiece)}, nil
		},
	}}}, a)
}

func (a *agent) Memory() any {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.Clone(a.told)
}

func (a *agent) note(what string) {
	a.mu.Lock()
	a.told = append(a.told, what)
	a.mu.Unlock()
	if a.seen != nil {
		a.seen(a, what)
	}
}

func (a *agent) Configure(_ context.Context, r *initpb.ConfigureRequest) (*initpb.ConfigureAnswer, error) {
	if r.Config == "refuse" {
		return nil, status.Error(codes.FailedPrecondition, "said the guest")
	}
	a.note(fmt.Sprintf("%s %s", strings.TrimPrefix(r.Why.String(), "WHY_"), r.Config))
	if r.Machine != a.host.Machine() {
		a.note("the machine is " + r.Machine)
	}
	return &initpb.ConfigureAnswer{Configured: true}, nil
}

func (a *agent) Hook(ctx context.Context, r *initpb.HookRequest) (*initpb.HookAnswer, error) {
	if a.slow != nil && a.slow(r.Moment) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	a.note(strings.TrimPrefix(r.Moment.String(), "HOOK_"))
	return &initpb.HookAnswer{Done: true}, nil
}

// agents keeps the newest agent of each machine.
type agents struct {
	mu   sync.Mutex
	all  map[string]*agent
	seen func(a *agent, what string)
	slow func(initpb.Hook) bool
}

func (s *agents) service() Option {
	return GuestService("agent", func(host Host, memory any) Guest {
		a := &agent{host: host, seen: s.seen, slow: s.slow}
		if memory != nil {
			a.told = slices.Clone(memory.([]string))
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.all == nil {
			s.all = map[string]*agent{}
		}
		s.all[host.Machine()] = a
		return a
	})
}

func (s *agents) told(t *testing.T, machine string, want ...string) {
	t.Helper()
	s.mu.Lock()
	a := s.all[machine]
	s.mu.Unlock()
	if a == nil {
		t.Fatalf("the machine %s has no agent", machine)
	}
	if got := a.Memory().([]string); !slices.Equal(got, want) {
		t.Errorf("the agent was told %q, want %q", got, want)
	}
}

func TestTheLifeOfAGuestService(t *testing.T) {
	s := &agents{}
	c := start(t, s.service())
	id := c.run(uses("agent", "one")).Id
	s.told(t, id, "STARTED one")

	refused(t, c.services(id, &modelpb.UsesService{Service: "agent", Config: proto.String("two")}), "")
	c.Idle()
	s.told(t, id, "STARTED one", "CONFIG_CHANGED two")
	refused(t, c.services(id, &modelpb.UsesService{Service: "agent", Config: proto.String("two")}), "")
	c.Idle()
	s.told(t, id, "STARTED one", "CONFIG_CHANGED two") // nothing changed
	refused(t, c.services(id, &modelpb.UsesService{Service: "other"}), "no-such-guest-service")

	c.hibernate(id)
	must(c.api.Machine.Wake(c.ctx, &machinepb.WakeRequest{Machine: id}))(t)
	c.Idle()
	c.is(id, running)
	s.told(t, id, "STARTED one", "CONFIG_CHANGED two", "BEFORE_CAPTURE", "AFTER_WAKE")

	c.stop(id)
	must(c.api.Machine.Start(c.ctx, &machinepb.StartRequest{Machine: id}))(t)
	c.Idle()
	s.told(t, id, "STARTED two") // it starts from nothing, with the newest configuration
}

func TestAForksGuestGoesOnFromTheCapture(t *testing.T) {
	var c *cluster
	var mu sync.Mutex
	var phase modelpb.Phase
	var address string
	s := &agents{seen: func(a *agent, what string) {
		if what != "AFTER_START_FROM_POINT" {
			return
		}
		mu.Lock()
		defer mu.Unlock()
		phase, address = c.get(a.host.Machine()).Phase, a.host.Address()
	}}
	c = start(t, s.service())
	source := c.run(uses("agent", "one"))
	p := c.capture(source.Id)
	c.AdvancePoint(p.Id)
	refused(t, c.services(source.Id, &modelpb.UsesService{Service: "agent", Config: proto.String("two")}), "")
	c.Idle()

	fork := must(c.fork(p, eth0(c.net)))(t)
	// As vxlet does: the fork's own configuration follows at once, whether it runs already or not.
	refused(t, c.services(fork.Id, &modelpb.UsesService{Service: "agent", Config: proto.String("mine")}), "")
	c.Idle()
	c.is(fork.Id, running)

	s.told(t, source.Id, "STARTED one", "BEFORE_CAPTURE", "CONFIG_CHANGED two")
	s.told(t, fork.Id, "STARTED one", "BEFORE_CAPTURE", "AFTER_START_FROM_POINT", "CONFIG_CHANGED mine")
	mu.Lock()
	defer mu.Unlock()
	if phase == running {
		t.Error("the fork was reported as running before its hook was answered")
	}
	if had := source.Shape.Devices[1].GetNet().GetAddress(); address == "" || address == had || address != fork.Shape.Devices[1].GetNet().GetAddress() {
		t.Errorf("at the hook its address was %q, want the fork's own and not the source's %q", address, had)
	}
}

func TestASlowHookHoldsNothingUp(t *testing.T) {
	for _, hook := range []initpb.Hook{initpb.Hook_HOOK_BEFORE_CAPTURE, initpb.Hook_HOOK_AFTER_START_FROM_POINT, initpb.Hook_HOOK_AFTER_WAKE} {
		t.Run(hook.String(), func(t *testing.T) {
			s := &agents{slow: func(moment initpb.Hook) bool { return moment == hook }}
			soon := func(c *Control) { c.hookEach, c.hookAll = 5*time.Millisecond, 10*time.Millisecond }
			c := start(t, s.service(), soon)
			id := c.run(uses("agent", "one")).Id
			p := c.capture(id)
			c.AdvancePoint(p.Id)
			fork := must(c.fork(p, eth0(c.net)))(t)
			c.hibernate(id)
			must(c.api.Machine.Wake(c.ctx, &machinepb.WakeRequest{Machine: id}))(t)
			c.Idle()
			c.is(id, running)
			c.is(fork.Id, running)
		})
	}
}

func TestInsideCall(t *testing.T) {
	s := &agents{}
	c := start(t, s.service(), GuestService("mute", nil))
	id := c.run(uses("agent", "one"), uses("mute", "")).Id
	guest := func(machine, service string) initpb.GuestClient {
		return initpb.NewGuestClient(c.api.GuestConn(machine, service))
	}
	ask := &initpb.ConfigureRequest{Machine: id, Config: "called"}

	if answer := must(guest(id, "agent").Configure(c.ctx, ask))(t); !answer.Configured {
		t.Errorf("got %v, want the guest's answer", answer)
	}
	s.told(t, id, "STARTED one", "STARTED called")

	var large initpb.ConfigureRequest // which comes in several pieces
	if err := c.api.GuestConn(id, "agent").Invoke(c.ctx, "/test.Large/Get", ask, &large); err != nil || len(large.Config) != 3*answerPiece {
		t.Errorf("got %d bytes and %v, want all %d", len(large.Config), err, 3*answerPiece)
	}
	_, err := guest(id, "agent").Configure(c.ctx, &initpb.ConfigureRequest{Config: "refuse"})
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "said the guest") {
		t.Errorf("got %v, want the guest's own status", err)
	}
	_, err = guest(id, "other").Configure(c.ctx, ask)
	refused(t, err, "no-such-service")
	_, err = guest("mch_0", "agent").Configure(c.ctx, ask)
	refused(t, err, "no-such-machine")
	_, err = guest(id, "mute").Configure(c.ctx, ask)
	if status.Code(err) != codes.Unimplemented {
		t.Errorf("got %v, want a method nobody serves", err)
	}
	c.stop(id)
	_, err = guest(id, "agent").Configure(c.ctx, ask)
	refused(t, err, "wrong-phase")
}
