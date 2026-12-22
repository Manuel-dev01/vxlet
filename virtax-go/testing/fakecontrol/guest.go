package fakecontrol

import (
	"context"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	initpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/init"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// Guest is a guest service that runs in one machine.
//
// The fake calls it as init does, when it registers virtax.init.Guest: Configure when it has started and
// when its configuration changes, and Hook before a capture or a hibernation, after a start from a
// point, and after a wake. Inside.Call reaches every unary method it registers.
//
// Its methods may be called by several goroutines at once, and may ask Host anything.
type Guest interface {
	// Register adds its services to a gRPC server, as the function that protoc-gen-go-grpc makes does.
	Register(to grpc.ServiceRegistrar)
	// Memory is a copy of all that the guest holds, for a point. It is taken once the guest has answered
	// the hook before the capture. The guest goes on after it, so what it changes from then on must not
	// show in the copy.
	Memory() any
}

// NewGuest makes the guest service of a machine that starts.
//
// memory is nil when the machine starts from its disks. When it starts from a point, memory is what
// Memory gave when the point was captured, and the guest must go on from there. Many machines can start
// from one point and are given the same value, so NewGuest must copy what the guest will change.
type NewGuest func(host Host, memory any) Guest

// Host is the machine a guest service runs in, as seen from the inside.
type Host struct {
	c  *Control
	id string
}

// Machine is the machine's id. A guest service on a cluster learns it from Configure alone.
func (h Host) Machine() string { return h.id }

// Address is the address of the machine's first net now, and "" when it has none. In a machine that was
// started from a point it is the new one from the start: init changes it before it calls the hook.
func (h Host) Address() string {
	h.c.mu.Lock()
	defer h.c.mu.Unlock()
	if m, ok := h.c.machines.get(h.id); ok {
		return m.address()
	}
	return ""
}

// guest is a guest service of a machine and what it was last configured with.
type guest struct {
	name    string
	config  string
	service Guest // nil for a service that answers nothing
	calls   map[string]unaryCall
}

type unaryCall func(ctx context.Context, request []byte) (answer []byte, err error)

// newGuest starts a service. Without c.mu.
func (c *Control) newGuest(machine string, use *modelpb.UsesService, memory any) *guest {
	g := &guest{name: use.GetService(), config: configOf(use), calls: map[string]unaryCall{}}
	if make := c.services[g.name]; make != nil {
		g.service = make(Host{c: c, id: machine}, memory)
		g.service.Register(registrar(g.calls))
	}
	return g
}

// configOf is a service's configuration as init gives it on. That one left out is JSON's null is what
// the docs say of a host service; unverified for a guest service until S3.
func configOf(use *modelpb.UsesService) string {
	if use.Config == nil {
		return "null"
	}
	return use.GetConfig()
}

// registrar takes a guest's services in place of a gRPC server. There is no connection to a guest: a
// call goes through Inside.Call as bytes, and only its method and its status matter.
type registrar map[string]unaryCall

func (r registrar) RegisterService(service *grpc.ServiceDesc, server any) {
	for _, one := range service.Methods {
		r["/"+service.ServiceName+"/"+one.MethodName] = func(ctx context.Context, request []byte) ([]byte, error) {
			answer, err := one.Handler(server, ctx, func(into any) error {
				if err := proto.Unmarshal(request, into.(proto.Message)); err != nil {
					return status.Error(codes.Internal, "the request cannot be read: "+err.Error())
				}
				return nil
			}, nil)
			if err != nil {
				return nil, err
			}
			return proto.Marshal(answer.(proto.Message))
		}
	}
}

func (c *Control) configure(machine string, g *guest, why initpb.Why) {
	c.tell(g, initpb.Guest_Configure_FullMethodName, &initpb.ConfigureRequest{Config: g.config, Machine: machine, Why: why}, c.hookEach)
}

// hook tells every service of a moment, one after the other, and goes on without the answers that do not
// come in time. The fake takes every service for one that asked for all three hooks.
func (c *Control) hook(guests []*guest, moment initpb.Hook) {
	until := time.Now().Add(c.hookAll)
	for _, g := range guests {
		c.tell(g, initpb.Guest_Hook_FullMethodName, &initpb.HookRequest{Moment: moment}, min(c.hookEach, time.Until(until)))
	}
}

// tell calls a guest as init does: a failure is logged and holds nothing up. Without c.mu.
func (c *Control) tell(g *guest, method string, request proto.Message, atMost time.Duration) {
	call := g.calls[method]
	if call == nil {
		return // it does not serve virtax.init.Guest
	}
	body, err := proto.Marshal(request)
	if err != nil {
		c.t.Errorf("fakecontrol: %s: %v", method, err)
		return
	}
	ctx, cancel := context.WithTimeout(c.life, atMost)
	answered := make(chan error, 1)
	c.running.Add(1)
	go func() {
		defer c.running.Done()
		defer cancel()
		_, err := call(ctx, body)
		answered <- err
	}()
	select {
	case err = <-answered:
	case <-ctx.Done():
		err = ctx.Err()
	}
	if err != nil {
		c.t.Logf("fakecontrol: the guest service %s failed %s: %v", g.name, method, err)
	}
}
