// The idea and much of the logic are ported from virtax v0.1.18, sdk/typescript/src/testing/control.ts.
// Copyright the virtax authors, licensed under the Apache License, Version 2.0; see
// ../../proto/LICENSE-Apache-2.0.txt. Changed: rewritten in Go for the services vxlet uses, and made
// to follow the documentation where the original takes a short cut. The larger differences:
//   - A machine changes phase after the answer, as on a cluster, not within the call.
//   - A point is ready when the test says so (AdvancePoint), not after 20 ms.
//   - Workers have a size, and a machine that fits on none is refused.
//   - Guest services are real gRPC services that a test plugs in, with init's calls to them.
//   - The events ring has an end.

// Package fakecontrol is an in-memory stand-in for virtax's control API, for tests without a cluster.
//
//	c := fakecontrol.New(t, fakecontrol.GuestService("vxlet-agent", newAgent))
//	api := c.Dial()
//	placed, err := api.Machine.Create(ctx, request)
//
// It is a real gRPC server with the cluster's rules and typed errors, so client.Is and the rest work as
// they do on a cluster. It serves Machine, Disk, Point, Network, Secret, Port, Range, and the parts of Inside and
// Cluster that vxlet calls. Every other call answers Unimplemented unless a test overrides it.
//
// An answer means that the change was agreed on, and the work comes after it. Follow the events, use
// client.UntilPhase, or call Idle, to see it done.
//
// Where the documentation does not say how a cluster behaves, a comment says that it is unverified, and the fake does
// what is hardest on the caller.
package fakecontrol

import (
	"context"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	clusterapi "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/cluster"
	insidepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/inside"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

const (
	gib = 1 << 30
	// patience is how long the methods a test calls wait for the fake's own work.
	patience = 10 * time.Second
)

// Control is a fake cluster. Its methods are safe for use by several goroutines.
type Control struct {
	t        testing.TB
	server   *grpc.Server
	listener *bufconn.Listener
	methods  map[string]*method // by full and by short name
	faults   faults

	life    context.Context // ends with the test
	running sync.WaitGroup  // every goroutine the fake starts

	// Set by the options, and not changed after New.
	services       map[string]NewGuest
	readyAtOnce    bool
	readyAfter     time.Duration
	endedOnRestart bool
	hookEach       time.Duration // how long init waits for one service
	hookAll        time.Duration // how long the worker waits for all of them

	// mu guards everything below. It is never held while a guest's code or a test's function runs,
	// since both may call back.
	mu      sync.Mutex
	changed chan struct{} // closed, and made anew, at each change
	closed  bool
	ids     uint64
	workers []*worker

	machines     table[*machine]
	disks        table[*modelpb.Disk]
	points       table[*point]
	networks     table[*modelpb.Network]
	stores       table[*store]
	ports        table[*clusterpb.PublicPort]
	ranges       []*clusterpb.Range
	held         map[string]string // the dead worker that has not let a disk go, by disk
	addresses    map[string]uint32 // the last address given out, by network
	images       map[string]image
	exec         func(context.Context, Command) (Ran, error)
	tunnel       func(machine, address string, port uint32) string
	read         func(machine, path string) ([]byte, error)
	holdMoves    MoveStep
	moveSpan     time.Duration
	heldStill    uint64   // what moves say of it, and 0 for HeldStill
	throughPoint bool     // moves switch through a point
	offMoves     []string // why the next moves are called off

	events    []*clusterapi.Event // the ring, oldest first
	at        uint64              // the position of the newest event
	ring      int
	pool      uint64 // how large the storage pool is, and how much of it holds data
	poolUsed  uint64
	streaming chan struct{} // closed, and made anew, by EndEvents
}

// Option changes how New makes a Control.
type Option func(*Control)

// Workers names the cluster's workers. There is one, "worker-1", without it.
func Workers(names ...string) Option {
	return func(c *Control) {
		c.workers = nil
		for _, name := range names {
			c.workers = append(c.workers, newWorker(name))
		}
	}
}

// GuestService adds a guest service to the cluster's configuration. A machine that names a service the
// configuration does not have is refused. With make nil the service exists and answers no call.
func GuestService(name string, make NewGuest) Option {
	return func(c *Control) { c.services[name] = make }
}

// PointsReadyAtOnce makes every point ready as soon as it is captured, for tests that are not about the
// time between the two.
func PointsReadyAtOnce() Option { return func(c *Control) { c.readyAtOnce = true } }

// PointsReadyAfter makes every point ready by itself this long after its memory was taken, unless it failed or
// was removed by then.
func PointsReadyAfter(d time.Duration) Option { return func(c *Control) { c.readyAfter = d } }

// EndedOnRestart makes EndCommand set Placed.ended also when init starts the command again. The docs say
// that only the logs show those ends, so the fake leaves Placed as it is without this option.
// Unverified.
func EndedOnRestart() Option { return func(c *Control) { c.endedOnRestart = true } }

// New starts a fake cluster, which ends with the test.
func New(t testing.TB, opts ...Option) *Control {
	t.Helper()
	life, end := context.WithCancel(context.Background())
	c := &Control{
		t:         t,
		listener:  bufconn.Listen(1 << 20),
		life:      life,
		services:  map[string]NewGuest{},
		hookEach:  5 * time.Second,
		hookAll:   10 * time.Second,
		changed:   make(chan struct{}),
		workers:   []*worker{newWorker("worker-1")},
		addresses: map[string]uint32{},
		held:      map[string]string{},
		images:    map[string]image{},
		ring:      50000, // what a control node is said to keep; unverified
		streaming: make(chan struct{}),
		pool:      1024 * gib,
		ranges:    ranges(),
	}
	for _, opt := range opts {
		opt(c)
	}
	c.server = grpc.NewServer(
		grpc.UnaryInterceptor(c.unary),
		grpc.StreamInterceptor(c.stream),
		grpc.MaxRecvMsgSize(64<<20),
		grpc.WaitForHandlers(true),
	)
	c.register()
	c.serve(c.listener)
	t.Cleanup(func() {
		c.mu.Lock()
		c.closed = true
		c.touch()
		c.mu.Unlock()
		end()
		c.server.Stop()
		c.running.Wait()
	})
	return c
}

func (c *Control) serve(on net.Listener) {
	c.running.Add(1)
	go func() {
		defer c.running.Done()
		_ = c.server.Serve(on)
	}()
}

// Dial makes a client for the fake over a connection in memory. It is made with client.New, so it does
// not repeat a call that failed: a test sees each failure as it was sent. See Endpoint for the other.
func (c *Control) Dial() *client.Client {
	c.t.Helper()
	conn, err := grpc.NewClient("passthrough:///fakecontrol",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return c.listener.DialContext(ctx) }),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(64<<20)))
	if err != nil {
		c.t.Fatalf("fakecontrol: %v", err)
	}
	c.t.Cleanup(func() { _ = conn.Close() })
	return client.New(conn)
}

// Endpoint also serves the fake on a port of the loopback interface, and gives its address for
// client.Connect. A client made so repeats calls as it does in production.
func (c *Control) Endpoint() string {
	c.t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		c.t.Fatalf("fakecontrol: %v", err)
	}
	c.serve(listener)
	return "http://" + listener.Addr().String()
}

// Idle waits until nothing is left to do of what was agreed on so far. A machine that waits for room,
// or whose worker is lost, does not hold it up.
func (c *Control) Idle() {
	c.t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.await("the machines' work", func() bool {
		for _, m := range c.machines.all() {
			if m.busy {
				return false
			}
		}
		return true
	})
}

// AdvancePoint makes a point ready: all of it is in the pool. It first waits until the point's memory is
// taken, which happens after the answer of Machine.Capture.
func (c *Control) AdvancePoint(id string) {
	c.t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	p, ok := c.points.get(id)
	if !ok {
		c.t.Errorf("fakecontrol: AdvancePoint: there is no point %q", id)
		return
	}
	if w := c.worker(p.on); w != nil && w.dead {
		c.t.Errorf("fakecontrol: AdvancePoint: the worker %s that has the point %s is lost", w.name, id)
		return
	}
	if !c.await("the capture of "+id, func() bool { return p.captured || p.Failed != nil }) {
		return
	}
	if p.Failed != nil {
		c.t.Errorf("fakecontrol: AdvancePoint: the point %s failed: %s", id, p.GetFailed())
		return
	}
	c.pointReady(p)
}

// EndCommand ends the main command of a running machine with an exit code, and does what the machine's
// when_it_ends says: it stops the machine, or init starts the command again. It returns once that is
// done.
func (c *Control) EndCommand(machine string, code int32) {
	c.t.Helper()
	c.endCommand(machine, &end{code: code})
}

// KillCommand is EndCommand for a command that a signal ended, such as "KILL".
func (c *Control) KillCommand(machine string, signal string) {
	c.t.Helper()
	c.endCommand(machine, &end{signal: signal})
}

func (c *Control) endCommand(id string, how *end) {
	c.t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	m, ok := c.machines.get(id)
	if !ok || m.Phase != modelpb.Phase_PHASE_RUNNING {
		c.t.Errorf("fakecontrol: EndCommand: there is no running machine %q", id)
		return
	}
	if w := c.worker(m.GetOn()); w != nil && w.dead {
		c.t.Errorf("fakecontrol: EndCommand: the worker %s that has the machine %s is lost", w.name, id)
		return
	}
	m.ending = how
	c.kick(m)
	c.await("the end of the command of "+id, func() bool { return m.ending != how })
}

// OnExec says what the commands of Inside.Exec do. Without it a command writes nothing and ends with 0.
// An error ends the call in place of the command.
func (c *Control) OnExec(run func(ctx context.Context, command Command) (Ran, error)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.exec = run
}

// Log adds a line to what the main command of a machine wrote, as Inside.Logs gives it.
func (c *Control) Log(machine string, stream insidepb.Line_Stream, line string) {
	c.t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	m, ok := c.machines.get(machine)
	if !ok {
		c.t.Errorf("fakecontrol: Log: there is no machine %q", machine)
		return
	}
	m.lines = append(m.lines, &insidepb.Line{At: now(), Stream: stream, Line: line})
	c.touch()
}

// Image says what an image declares. An image nobody described runs /usr/bin/ and its own name.
func (c *Control) Image(reference string, says *modelpb.ImageSays) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.images[reference] = image{says: says}
}

// ImageFails makes the disks made from an image fail, as when it cannot be fetched.
func (c *Control) ImageFails(reference, why string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.images[reference] = image{why: why}
}

// SecretValue is what a secret holds. The API never gives a value back, and a test has to see it.
func (c *Control) SecretValue(store, name string) ([]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	s, ok := c.stores.get(store)
	if !ok {
		return nil, false
	}
	value, ok := s.values[name]
	return append([]byte(nil), value...), ok
}

// touch wakes whoever waits for a change. With c.mu held.
func (c *Control) touch() {
	close(c.changed)
	c.changed = make(chan struct{})
}

// until waits until done says so. It is called with c.mu held, and lets go of it while it waits.
func (c *Control) until(ctx context.Context, done func() bool) error {
	for !done() {
		changed := c.changed
		c.mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
		}
		c.mu.Lock()
		if ctx.Err() != nil && !done() {
			return ctx.Err()
		}
	}
	return nil
}

// await is until for a method that a test calls.
func (c *Control) await(what string, done func() bool) bool {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(c.life, patience)
	defer cancel()
	if err := c.until(ctx, done); err != nil {
		c.t.Errorf("fakecontrol: gave up waiting for %s: %v", what, err)
		return false
	}
	return true
}

// id makes an id. They come in order, so that a failing test reads the same each time.
func (c *Control) id(kind string) string {
	c.ids++
	return fmt.Sprintf("%s_%020x", kind, c.ids)
}

func now() *timestamppb.Timestamp { return timestamppb.Now() }

// table keeps things by id, in the order they were made.
type table[T any] struct {
	things map[string]T
	order  []string
}

func (t *table[T]) put(id string, thing T) {
	if t.things == nil {
		t.things = map[string]T{}
	}
	t.things[id] = thing
	t.order = append(t.order, id)
}

func (t *table[T]) get(id string) (T, bool) {
	thing, ok := t.things[id]
	return thing, ok
}

func (t *table[T]) remove(id string) {
	delete(t.things, id)
	for i, one := range t.order {
		if one == id {
			t.order = append(t.order[:i:i], t.order[i+1:]...)
			return
		}
	}
}

func (t *table[T]) all() []T {
	all := make([]T, 0, len(t.order))
	for _, id := range t.order {
		all = append(all, t.things[id])
	}
	return all
}
