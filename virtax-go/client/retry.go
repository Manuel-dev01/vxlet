package client

import (
	"context"
	"errors"
	"io"
	"math/rand/v2"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"

	accesspb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/access"
	certificatepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/certificate"
	clusterapi "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/cluster"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	fspb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/fs"
	gatewaypb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/gateway"
	guestservicepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/guest_service"
	hostpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/host"
	hostservicepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/host_service"
	insidepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/inside"
	issuerpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/issuer"
	licensepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/license"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	networkpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/network"
	pointpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/point"
	portpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/port"
	rangepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/range"
	registrypb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/registry"
	secretpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/secret"
	usagereportspb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/usage_reports"
	zonepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/zone"
)

// readOnly holds the methods that change nothing, and so can be repeated after a lost connection.
// A method that is not here counts as a change.
var readOnly = map[string]bool{
	accesspb.Access_Provider_FullMethodName:           true,
	accesspb.Access_Me_FullMethodName:                 true,
	accesspb.Access_GetKey_FullMethodName:             true,
	accesspb.Access_ListKeys_FullMethodName:           true,
	certificatepb.Certificate_Get_FullMethodName:      true,
	certificatepb.Certificate_List_FullMethodName:     true,
	certificatepb.Certificate_Ready_FullMethodName:    true,
	clusterapi.Cluster_Nodes_FullMethodName:           true,
	clusterapi.Cluster_Node_FullMethodName:            true,
	clusterapi.Cluster_Leadership_FullMethodName:      true,
	clusterapi.Cluster_Events_FullMethodName:          true,
	clusterapi.Cluster_Version_FullMethodName:         true,
	clusterapi.Cluster_Pool_FullMethodName:            true,
	clusterapi.Cluster_Totals_FullMethodName:          true,
	diskpb.Disk_Get_FullMethodName:                    true,
	diskpb.Disk_List_FullMethodName:                   true,
	diskpb.Disk_Ready_FullMethodName:                  true,
	fspb.Fs_Read_FullMethodName:                       true,
	fspb.Fs_Stat_FullMethodName:                       true,
	fspb.Fs_List_FullMethodName:                       true,
	fspb.Fs_Realpath_FullMethodName:                   true,
	gatewaypb.Gateway_Get_FullMethodName:              true,
	gatewaypb.Gateway_List_FullMethodName:             true,
	guestservicepb.GuestService_Get_FullMethodName:    true,
	guestservicepb.GuestService_List_FullMethodName:   true,
	hostpb.Host_Get_FullMethodName:                    true,
	hostpb.Host_List_FullMethodName:                   true,
	hostpb.Host_Ready_FullMethodName:                  true,
	hostservicepb.HostService_Get_FullMethodName:      true,
	hostservicepb.HostService_List_FullMethodName:     true,
	insidepb.Inside_Logs_FullMethodName:               true,
	issuerpb.Issuer_Get_FullMethodName:                true,
	issuerpb.Issuer_List_FullMethodName:               true,
	licensepb.License_Get_FullMethodName:              true,
	machinepb.Machine_Get_FullMethodName:              true,
	machinepb.Machine_List_FullMethodName:             true,
	machinepb.Machine_Moving_FullMethodName:           true,
	networkpb.Network_Get_FullMethodName:              true,
	networkpb.Network_List_FullMethodName:             true,
	pointpb.Point_Get_FullMethodName:                  true,
	pointpb.Point_List_FullMethodName:                 true,
	pointpb.Point_Ready_FullMethodName:                true,
	portpb.Port_Get_FullMethodName:                    true,
	portpb.Port_List_FullMethodName:                   true,
	rangepb.Range_Get_FullMethodName:                  true,
	rangepb.Range_List_FullMethodName:                 true,
	registrypb.RegistryCredential_Get_FullMethodName:  true,
	registrypb.RegistryCredential_List_FullMethodName: true,
	secretpb.Secret_Get_FullMethodName:                true,
	secretpb.Secret_List_FullMethodName:               true,
	secretpb.Secret_GetStore_FullMethodName:           true,
	secretpb.Secret_ListStores_FullMethodName:         true,
	usagereportspb.UsageReports_Get_FullMethodName:    true,
	zonepb.Zone_Get_FullMethodName:                    true,
	zonepb.Zone_List_FullMethodName:                   true,
}

// timing holds the spans a test makes short.
type timing struct {
	delay  func(try int) time.Duration // before try number try+2
	poll   time.Duration               // between looks at a machine when no event comes
	settle time.Duration               // the longest wait for a sign that an events stream is open
}

func realTiming() timing {
	return timing{delay: backoff, poll: 5 * time.Second, settle: 250 * time.Millisecond}
}

// backoff grows from 100 ms to 2 s. The jitter keeps many callers from coming back all at once when
// a control node returns.
func backoff(try int) time.Duration {
	const first, most = 100 * time.Millisecond, 2 * time.Second
	wait := most
	if try < 5 {
		wait = min(first<<try, most)
	}
	return wait/2 + rand.N(wait/2)
}

func sleep(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// retrier repeats the calls that are safe to repeat, for at most window after the first failure.
//
// It repeats them on the same connection. Any control node takes any call and passes a change on to
// the leader, so during an election there is nobody better to ask: the same node answers once there
// is a leader again.
type retrier struct {
	window time.Duration // none when negative
	delay  func(try int) time.Duration
}

// repeatable says whether asking again cannot make a change twice.
func repeatable(f *Failure, readOnly bool) bool {
	switch f.Code {
	case CodeNoLeader, CodeAPIUnreachable: // nothing was changed; the request was never sent
		return true
	case CodeConnectionLost:
		return readOnly
	}
	// outcome-unknown above all: the caller has to look at what there is before asking again.
	return false
}

// do makes a call until it succeeds or cannot be repeated. The call reports whether it reached a
// connection.
func (r retrier) do(ctx context.Context, readOnly bool, call func() (reached bool, err error)) error {
	var since time.Time
	for try := 0; ; try++ {
		began := time.Now()
		reached, err := call()
		if err == nil {
			return nil
		}
		err = FromError(err)
		f, ok := err.(*Failure)
		if !ok {
			return err
		}
		if f = f.sent(reached); !repeatable(f, readOnly) {
			return f
		}
		now := time.Now()
		// A Ready call is held open for as long as the work takes. When it breaks after minutes, that
		// is a new trouble with a window of its own.
		if since.IsZero() || (f.Code == CodeConnectionLost && now.Sub(began) > r.window) {
			since, try = now, 0
		}
		wait := r.delay(try)
		if now.Add(wait).Sub(since) > r.window {
			return f
		}
		if err := sleep(ctx, wait); err != nil {
			return f.endedBy(err)
		}
	}
}

func (r retrier) unary(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	return r.do(ctx, readOnly[method], func() (bool, error) {
		// grpc-go fills in the peer once the call has a stream on a connection, and never before.
		var on peer.Peer
		err := invoker(ctx, method, req, reply, cc, append(opts[:len(opts):len(opts)], grpc.Peer(&on))...)
		return on.Addr != nil, err
	})
}

// stream repeats the opening alone. What was sent and received after it is the caller's, so the
// caller decides how to go on when the stream breaks.
func (r retrier) stream(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	var opened grpc.ClientStream
	err := r.do(ctx, readOnly[method], func() (bool, error) {
		var err error
		opened, err = streamer(ctx, desc, cc, method, opts...)
		// An error here means that there is no stream. The server's own errors come from RecvMsg.
		return false, err
	})
	if err != nil {
		return nil, err
	}
	return &failingStream{opened}, nil
}

// failingStream gives a stream's errors as failures.
type failingStream struct{ inner grpc.ClientStream }

func (s *failingStream) Header() (metadata.MD, error) {
	md, err := s.inner.Header()
	return md, streamError(err)
}
func (s *failingStream) Trailer() metadata.MD     { return s.inner.Trailer() }
func (s *failingStream) CloseSend() error         { return streamError(s.inner.CloseSend()) }
func (s *failingStream) Context() context.Context { return s.inner.Context() }
func (s *failingStream) SendMsg(m any) error      { return streamError(s.inner.SendMsg(m)) }
func (s *failingStream) RecvMsg(m any) error      { return streamError(s.inner.RecvMsg(m)) }

func streamError(err error) error {
	if err == nil || err == io.EOF {
		return err
	}
	err = FromError(err)
	if f, ok := errors.AsType[*Failure](err); ok {
		return f.sent(true)
	}
	return err
}
