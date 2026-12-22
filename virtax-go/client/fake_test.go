package client

import (
	"context"
	"errors"
	"net"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	clusterapi "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/cluster"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	insidepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/inside"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	pointpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/point"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// The servers of these tests answer with a function each.

type machines struct {
	machinepb.UnimplementedMachineServer
	get    func(context.Context, *machinepb.GetRequest) (*clusterpb.Placed, error)
	create func(context.Context, *machinepb.CreateRequest) (*clusterpb.Placed, error)
}

func (s *machines) Get(ctx context.Context, r *machinepb.GetRequest) (*clusterpb.Placed, error) {
	return s.get(ctx, r)
}
func (s *machines) Create(ctx context.Context, r *machinepb.CreateRequest) (*clusterpb.Placed, error) {
	return s.create(ctx, r)
}

type clusters struct {
	clusterapi.UnimplementedClusterServer
	events func(*clusterapi.EventsRequest, clusterapi.Cluster_EventsServer) error
}

func (s *clusters) Events(r *clusterapi.EventsRequest, stream clusterapi.Cluster_EventsServer) error {
	return s.events(r, stream)
}

type disks struct {
	diskpb.UnimplementedDiskServer
	ready func(context.Context, *diskpb.ReadyRequest) (*modelpb.Disk, error)
}

func (s *disks) Ready(ctx context.Context, r *diskpb.ReadyRequest) (*modelpb.Disk, error) {
	return s.ready(ctx, r)
}

type points struct {
	pointpb.UnimplementedPointServer
	ready func(context.Context, *pointpb.ReadyRequest) (*modelpb.Point, error)
}

func (s *points) Ready(ctx context.Context, r *pointpb.ReadyRequest) (*modelpb.Point, error) {
	return s.ready(ctx, r)
}

type insides struct {
	insidepb.UnimplementedInsideServer
	exec func(insidepb.Inside_ExecServer) error
	call func(insidepb.Inside_CallServer) error
}

func (s *insides) Exec(stream insidepb.Inside_ExecServer) error { return s.exec(stream) }
func (s *insides) Call(stream insidepb.Inside_CallServer) error { return s.call(stream) }

// wire is the network between a client and a server of a test.
type wire struct {
	listener *bufconn.Listener
	refuse   atomic.Int32 // how many dials to fail from now on
	dials    atomic.Int32

	mu   sync.Mutex
	last net.Conn
}

func serve(t *testing.T, register func(*grpc.Server), options ...grpc.ServerOption) *wire {
	t.Helper()
	w := &wire{listener: bufconn.Listen(1 << 20)}
	server := grpc.NewServer(options...)
	register(server)
	go func() { _ = server.Serve(w.listener) }()
	t.Cleanup(server.Stop)
	return w
}

func (w *wire) dial(ctx context.Context, _ string) (net.Conn, error) {
	w.dials.Add(1)
	if w.refuse.Add(-1) >= 0 {
		return nil, errors.New("connect: connection refused")
	}
	conn, err := w.listener.DialContext(ctx)
	if err == nil {
		w.mu.Lock()
		w.last = conn
		w.mu.Unlock()
	}
	return conn, err
}

// cut breaks the connection under whatever runs on it.
func (w *wire) cut() {
	w.mu.Lock()
	defer w.mu.Unlock()
	_ = w.last.Close()
}

func quick() timing {
	return timing{
		delay:  func(int) time.Duration { return time.Millisecond },
		poll:   20 * time.Millisecond,
		settle: 5 * time.Millisecond,
	}
}

func (w *wire) client(t *testing.T, cfg Config, change ...func(*timing)) *Client {
	t.Helper()
	if cfg.Endpoint == "" {
		cfg.Endpoint = "http://127.0.0.1"
	}
	times := quick()
	for _, f := range change {
		f(&times)
	}
	c, err := connect(cfg, times, grpc.WithContextDialer(w.dial))
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func within(t *testing.T, d time.Duration) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}

// detailed is an error as the API sends it: a code, a sentence and one detail.
func detailed(t *testing.T, code codes.Code, message string, detail proto.Message) error {
	t.Helper()
	return (&Failure{GRPC: code, Message: message, Detail: detail}).GRPCStatus().Err()
}

func wantCode(t *testing.T, err error, code string, class Class) *Failure {
	t.Helper()
	f, ok := errors.AsType[*Failure](err)
	if !ok {
		t.Fatalf("got %T (%v), want a *Failure with code %q", err, err, code)
	}
	if f.Code != code || f.Class != class {
		t.Fatalf("got %s/%s (%s), want %s/%s", f.Class, f.Code, f.Message, class, code)
	}
	return f
}

// noFollowers fails when a goroutine of follow is still there. One that has just told its caller it
// is done may take a moment to go.
func noFollowers(t *testing.T) {
	t.Helper()
	stacks := make([]byte, 1<<20)
	for range 100 {
		if !strings.Contains(string(stacks[:runtime.Stack(stacks, true)]), "client.(*Client).follow") {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Error("a goroutine of follow was left behind")
}

func isStatus(err error, code codes.Code) bool { return status.Code(err) == code }
