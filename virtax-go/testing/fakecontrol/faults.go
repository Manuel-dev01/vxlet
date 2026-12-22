// The list of fields a request must give is ported from virtax v0.1.18,
// sdk/typescript/src/testing/control.ts. Copyright the virtax authors, licensed under the Apache
// License, Version 2.0; see ../../proto/LICENSE-Apache-2.0.txt. Changed: rewritten in Go, for the calls
// this fake serves.

package fakecontrol

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

// AllMethods stands for every call of the API, for FailNext, FailNextAfterChange, Latency and Calls.
// Each call then has its own fault.
const AllMethods = "*"

// Call is a call that reached the fake, a failed one included.
type Call struct {
	Method string // such as "Machine.Create"
	// Request is the request, or the first message of a stream: the *insidepb.CallRequest that names the
	// machine, the service and the method, for a call of a guest service.
	Request proto.Message
}

// method is a call of the API. Methods are named by service and call, such as "Machine.Create", or in
// full, such as machinepb.Machine_Create_FullMethodName.
type method struct {
	short string
	input protoreflect.MessageType
}

type fault struct {
	err   error
	after bool
	left  int
}

type override func(context.Context, proto.Message) (proto.Message, error)

// faults is what the tests ask to go wrong. Its lock is its own, so that a fault can be set while a
// call is held up.
type faults struct {
	mu        sync.Mutex
	overrides map[*method]override
	next      map[*method][]*fault
	latency   map[*method]time.Duration
	calls     []Call
}

func (c *Control) findMethods() {
	c.methods = map[string]*method{}
	for name, info := range c.server.GetServiceInfo() {
		found, err := protoregistry.GlobalFiles.FindDescriptorByName(protoreflect.FullName(name))
		if err != nil {
			c.t.Fatalf("fakecontrol: %s: %v", name, err)
		}
		service := found.(protoreflect.ServiceDescriptor)
		for _, one := range info.Methods {
			input, err := protoregistry.GlobalTypes.FindMessageByName(service.Methods().ByName(protoreflect.Name(one.Name)).Input().FullName())
			if err != nil {
				c.t.Fatalf("fakecontrol: %s: %v", name, err)
			}
			m := &method{short: name[strings.LastIndexByte(name, '.')+1:] + "." + one.Name, input: input}
			c.methods[m.short] = m
			c.methods["/"+name+"/"+one.Name] = m
		}
	}
}

// named finds the methods a test names.
func (c *Control) named(name string) []*method {
	c.t.Helper()
	if name == AllMethods {
		var all []*method
		for key, m := range c.methods {
			if key == m.short {
				all = append(all, m)
			}
		}
		return all
	}
	m, ok := c.methods[name]
	if !ok {
		c.t.Fatalf("fakecontrol: the API has no method %q: name it like %q", name, "Machine.Create")
	}
	return []*method{m}
}

// Override answers a method with fn instead, also one that the fake does not serve. With fn nil the fake
// answers again. Of a stream, fn is given the first message, and what it answers is the only one sent.
func (c *Control) Override(method string, fn func(ctx context.Context, req proto.Message) (proto.Message, error)) {
	c.t.Helper()
	if method == AllMethods {
		c.t.Fatal("fakecontrol: Override is for one method")
	}
	m := c.named(method)[0]
	c.faults.mu.Lock()
	defer c.faults.mu.Unlock()
	if fn == nil {
		delete(c.faults.overrides, m)
		return
	}
	c.faults.overrides[m] = fn
}

// FailNext makes the next calls of a method fail before they do anything: nothing is changed. With
// OutcomeUnknown it is the change that was not made; see FailNextAfterChange for the other half.
//
// With AllMethods, each method fails this many times. On a cluster, reads go on during an election and
// only changes fail with NoLeader.
func (c *Control) FailNext(method string, err error, times int) {
	c.t.Helper()
	c.fail(method, &fault{err: err, left: times})
}

// FailNextAfterChange makes the next calls of a method do all they do, and then answer err in place of
// their answer. With OutcomeUnknown this is a control node, or a caller, that crashed between the change
// and the answer. A call that is refused gives its own error and does not count.
func (c *Control) FailNextAfterChange(method string, err error, times int) {
	c.t.Helper()
	c.fail(method, &fault{err: err, left: times, after: true})
}

func (c *Control) fail(method string, f *fault) {
	c.t.Helper()
	if f.err == nil {
		c.t.Fatal("fakecontrol: a call can only fail with an error")
	}
	named := c.named(method)
	c.faults.mu.Lock()
	defer c.faults.mu.Unlock()
	for _, m := range named {
		one := *f
		c.faults.next[m] = append(c.faults.next[m], &one)
	}
}

// Latency holds each call of a method up for d before it does anything. 0 ends that, for the calls that
// come after it. A call that is given up meanwhile changes nothing.
func (c *Control) Latency(method string, d time.Duration) {
	c.t.Helper()
	named := c.named(method)
	c.faults.mu.Lock()
	defer c.faults.mu.Unlock()
	for _, m := range named {
		c.faults.latency[m] = d
	}
}

// Calls gives the calls that came so far, in the order they came in, of the methods named, or of all of
// them when none is.
func (c *Control) Calls(methods ...string) []Call {
	c.t.Helper()
	var short []string
	for _, name := range methods {
		for _, m := range c.named(name) {
			short = append(short, m.short)
		}
	}
	c.faults.mu.Lock()
	defer c.faults.mu.Unlock()
	return slices.DeleteFunc(slices.Clone(c.faults.calls), func(call Call) bool {
		return len(methods) > 0 && !slices.Contains(short, call.Method)
	})
}

// begin records a call, holds it up, and gives the fault it is to meet and what answers it instead.
func (c *Control) begin(ctx context.Context, m *method, request proto.Message) (*fault, override, error) {
	c.faults.mu.Lock()
	// A copy, as the fake keeps parts of a request and may change them.
	c.faults.calls = append(c.faults.calls, Call{Method: m.short, Request: proto.Clone(request)})
	wait := c.faults.latency[m]
	c.faults.mu.Unlock()
	if wait > 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			return nil, nil, status.FromContextError(ctx.Err()).Err()
		}
	}
	c.faults.mu.Lock()
	defer c.faults.mu.Unlock()
	for _, f := range c.faults.next[m] {
		if f.left <= 0 {
			continue
		}
		f.left--
		if !f.after {
			return nil, nil, f.err
		}
		return f, c.faults.overrides[m], nil
	}
	return nil, c.faults.overrides[m], nil
}

// finish gives the error a call ends with. f is the fault that begin gave.
func (c *Control) finish(f *fault, err error) error {
	switch {
	case f == nil:
		return err
	case err != nil: // nothing was changed, so the fault waits for a call that changes something
		c.faults.mu.Lock()
		defer c.faults.mu.Unlock()
		f.left++
		return err
	}
	return f.err
}

func (c *Control) unary(ctx context.Context, request any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
	m, message := c.methods[info.FullMethod], request.(proto.Message)
	f, instead, err := c.begin(ctx, m, message)
	if err != nil {
		return nil, err
	}
	var answer any
	if instead != nil {
		var said proto.Message
		if said, err = instead(ctx, message); err == nil && said == nil {
			err = status.Error(codes.Internal, "the override of "+m.short+" answered nothing")
		}
		answer = said
	} else if err = given(m, message); err == nil {
		answer, err = next(ctx, request)
	}
	if err = c.finish(f, err); err != nil {
		return nil, err
	}
	return answer, nil
}

// stream reads the first message itself: every stream of the API begins with one that says what it is
// for.
func (c *Control) stream(server any, stream grpc.ServerStream, info *grpc.StreamServerInfo, next grpc.StreamHandler) error {
	m := c.methods[info.FullMethod]
	first := m.input.New().Interface()
	if err := stream.RecvMsg(first); err != nil {
		return status.Error(codes.InvalidArgument, "the stream ended before it said what it is for")
	}
	f, instead, err := c.begin(stream.Context(), m, first)
	if err != nil {
		return err
	}
	if instead != nil {
		var said proto.Message
		if said, err = instead(stream.Context(), first); err == nil && said != nil {
			err = stream.SendMsg(said)
		}
	} else if err = given(m, first); err == nil {
		err = next(server, &begunStream{ServerStream: stream, first: first})
	}
	return c.finish(f, err)
}

// begunStream gives the first message again to the call's own code.
type begunStream struct {
	grpc.ServerStream
	first proto.Message
}

func (s *begunStream) RecvMsg(into any) error {
	if s.first == nil {
		return s.ServerStream.RecvMsg(into)
	}
	proto.Merge(into.(proto.Message), s.first)
	s.first = nil
	return nil
}

// mustGive holds the fields that control wants in each request, in the order it looks at them. One that
// ends in [] is a list whose items may not be empty. The calls that are not here, List among them,
// refuse nothing as left out. Unverified until S3: the list is the one of the TypeScript fake.
var mustGive = map[string][]string{
	"Machine.Create":     {"start"},
	"Machine.Get":        {"machine"},
	"Machine.Update":     {"machine"},
	"Machine.Remove":     {"machine"},
	"Machine.Start":      {"machine"},
	"Machine.Stop":       {"machine"},
	"Machine.Pause":      {"machine"},
	"Machine.Resume":     {"machine"},
	"Machine.Hibernate":  {"machine"},
	"Machine.Wake":       {"machine"},
	"Machine.Capture":    {"machine"},
	"Machine.Names":      {"machine", "net", "names[]"},
	"Disk.FromUrl":       {"url"},
	"Disk.Copy":          {"disk"},
	"Disk.Get":           {"disk"},
	"Disk.Update":        {"disk"},
	"Disk.Ready":         {"disk"},
	"Disk.Remove":        {"disk"},
	"Disk.Pin":           {"disk", "on[]"},
	"Disk.Unpin":         {"disk"},
	"Point.Get":          {"point"},
	"Point.Update":       {"point"},
	"Point.Ready":        {"point"},
	"Point.Remove":       {"point"},
	"Point.Pin":          {"point", "on[]"},
	"Point.Unpin":        {"point"},
	"Network.Get":        {"network"},
	"Network.Update":     {"network"},
	"Network.Remove":     {"network"},
	"Secret.GetStore":    {"store"},
	"Secret.UpdateStore": {"store"},
	"Secret.RemoveStore": {"store"},
	"Secret.List":        {"store"},
	"Inside.Logs":        {"machine"},
}

func given(m *method, request proto.Message) error {
	message := request.ProtoReflect()
	for _, name := range mustGive[m.short] {
		name, list := strings.CutSuffix(name, "[]")
		field := message.Descriptor().Fields().ByName(protoreflect.Name(name))
		if !list {
			if !message.Has(field) {
				return notGiven(name)
			}
			continue
		}
		items := message.Get(field).List()
		for i := range items.Len() {
			if items.Get(i).String() == "" {
				return notGiven(fmt.Sprintf("%s[%d]", name, i))
			}
		}
	}
	return nil
}
