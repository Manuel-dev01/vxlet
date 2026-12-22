package inside

import (
	"context"
	"net"
	"runtime"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	insidepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/inside"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

// patience bounds every wait, so that broken code fails a test and never hangs it.
const patience = 5 * time.Second

func within(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), patience)
	t.Cleanup(cancel)
	return ctx
}

// noLeaks fails the test if goroutines are left once everything else is cleaned up. It must be called
// first, since cleanups run last to first.
func noLeaks(t *testing.T) {
	t.Helper()
	before := runtime.NumGoroutine()
	t.Cleanup(func() {
		deadline := time.Now().Add(patience)
		for runtime.NumGoroutine() > before {
			if time.Now().After(deadline) {
				stacks := make([]byte, 1<<16)
				t.Errorf("%d goroutines, %d before the test:\n%s", runtime.NumGoroutine(), before,
					stacks[:runtime.Stack(stacks, true)])
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	})
}

// insides stands in for the streams that fakecontrol does not play: a command that talks with its
// caller, a tunnel, and lines of a chosen time.
type insides struct {
	insidepb.UnimplementedInsideServer
	exec   func(insidepb.Inside_ExecServer) error
	tunnel func(insidepb.Inside_TunnelServer) error
	logs   func(*insidepb.LogsRequest, insidepb.Inside_LogsServer) error
}

func (s *insides) Exec(stream insidepb.Inside_ExecServer) error     { return s.exec(stream) }
func (s *insides) Tunnel(stream insidepb.Inside_TunnelServer) error { return s.tunnel(stream) }
func (s *insides) Logs(r *insidepb.LogsRequest, stream insidepb.Inside_LogsServer) error {
	return s.logs(r, stream)
}

func serve(t *testing.T, s *insides) *client.Client {
	t.Helper()
	wire := bufconn.Listen(1 << 16)
	server := grpc.NewServer()
	insidepb.RegisterInsideServer(server, s)
	go server.Serve(wire)
	conn, err := grpc.NewClient("passthrough:///inside",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return wire.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		conn.Close()
		server.Stop()
	})
	return client.New(conn)
}

// agent answers every probe with what it is given.
type agent struct {
	agentv1.UnimplementedAgentServer
	probe func(context.Context, *agentv1.ProbeRequest) (*agentv1.ProbeResult, error)
}

func (a *agent) Status(context.Context, *agentv1.StatusRequest) (*agentv1.PodStatus, error) {
	return &agentv1.PodStatus{}, nil
}

func (a *agent) Probe(ctx context.Context, r *agentv1.ProbeRequest) (*agentv1.ProbeResult, error) {
	return a.probe(ctx, r)
}
func (a *agent) Register(to grpc.ServiceRegistrar) { agentv1.RegisterAgentServer(to, a) }
func (a *agent) Memory() any                       { return nil }

// machine starts a machine with the agent in a fake cluster.
func machine(t *testing.T, a *agent) (*fakecontrol.Control, *client.Client, string) {
	t.Helper()
	control := fakecontrol.New(t, fakecontrol.GuestService(agentv1.ServiceName,
		func(fakecontrol.Host, any) fakecontrol.Guest { return a }))
	c, ctx := control.Dial(), within(t)
	disk, err := c.Disk.FromImage(ctx, &diskpb.FromImageRequest{
		Image: "docker.io/library/nginx:1", Described: &modelpb.Described{Name: proto.String("root")},
	})
	if err != nil {
		t.Fatal(err)
	}
	control.Idle()
	placed, err := c.Machine.Create(ctx, &machinepb.CreateRequest{
		Described: &modelpb.Described{Name: proto.String("pod")},
		Start: &modelpb.Start{From: &modelpb.Start_Oci{Oci: &modelpb.FromOci{
			Disk: disk.Id, Size: &modelpb.Size{Cpus: 1, Memory: 1 << 30},
			Inside: &modelpb.Inside{Services: []*modelpb.UsesService{{Service: agentv1.ServiceName}}},
		}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	control.Idle()
	return control, c, placed.Id
}
