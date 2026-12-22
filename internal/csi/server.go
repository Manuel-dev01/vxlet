// Package csi keeps the volumes of PersistentVolumeClaims and their snapshots as virtax disks.
//
// It is the controller half of a CSI driver. There is no node half: a pod's machine is made with its volumes
// as block devices, and init mounts them.
//
// The labels of the disks are all that it remembers. A volume or a snapshot is found again by the name that
// Kubernetes gave it, so a call can be repeated after a crash or a lost answer.
package csi

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/Manuel-dev01/vxlet/virtax-go/client"
)

// DriverName is the driver's name in Kubernetes: that of the CSIDriver, and of the classes' and volumes' driver.
const DriverName = "vxlet.dev"

const (
	// makeTime ends the work for one volume or snapshot. It goes on when the caller has given up. A capture can
	// take it to minutes, as the memory of the machine has to get to the pool.
	makeTime = 5 * time.Minute
	// settleTime is how long CreateSnapshot waits for the snapshot to be ready before it says that it is not.
	settleTime = 3 * time.Second
	// lookPause is between looks for something that may have been made.
	lookPause = time.Second
	// stopTime is what calls under way get to end when the server is to stop.
	stopTime = 5 * time.Second
)

// Config is what a Server is made from.
type Config struct {
	Virtax *client.Client
	// Cluster is the vxlet cluster, as in state.LabelCluster. Only its volumes and snapshots are touched.
	Cluster string
	Version string
	Log     *slog.Logger
}

// Server is the CSI driver.
type Server struct {
	csi.UnimplementedIdentityServer
	csi.UnimplementedControllerServer
	virtax  *client.Client
	cluster string
	version string
	log     *slog.Logger

	mu   sync.Mutex
	busy map[string]bool // the volumes and snapshots that a call works on, by name or by id
}

// New makes a Server.
func New(cfg Config) *Server {
	log := cfg.Log
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &Server{virtax: cfg.Virtax, cluster: cfg.Cluster, version: cfg.Version, log: log, busy: map[string]bool{}}
}

// Serve serves the driver on a unix socket until ctx ends. Only this process's user can use the socket: who can
// reach it can remove volumes.
func (s *Server) Serve(ctx context.Context, socket string) error {
	if err := os.MkdirAll(filepath.Dir(socket), 0o700); err != nil {
		return err
	}
	listener, err := listen(ctx, socket)
	if err != nil {
		return fmt.Errorf("the CSI socket: %w", err)
	}
	server := s.GRPC()
	defer context.AfterFunc(ctx, func() {
		late := time.AfterFunc(stopTime, server.Stop)
		defer late.Stop()
		server.GracefulStop()
	})()
	return server.Serve(listener)
}

// listen takes the place of a socket that an earlier process left, and not that of one in use.
func listen(ctx context.Context, socket string) (net.Listener, error) {
	switch was, err := os.Lstat(socket); {
	case errors.Is(err, fs.ErrNotExist):
	case err != nil:
		return nil, err
	case was.Mode()&fs.ModeSocket == 0:
		return nil, fmt.Errorf("%s is there and is no socket", socket)
	default:
		if other, err := (&net.Dialer{Timeout: time.Second}).DialContext(ctx, "unix", socket); err == nil {
			_ = other.Close()
			return nil, fmt.Errorf("another process serves %s", socket)
		}
		if err := os.Remove(socket); err != nil {
			return nil, err
		}
	}
	listener, err := (&net.ListenConfig{}).Listen(ctx, "unix", socket)
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(socket, 0o600); err != nil {
		return nil, errors.Join(err, listener.Close())
	}
	return listener, nil
}

// GRPC is a gRPC server with the driver's services.
func (s *Server) GRPC() *grpc.Server {
	server := grpc.NewServer(grpc.UnaryInterceptor(s.answer))
	csi.RegisterIdentityServer(server, s)
	csi.RegisterControllerServer(server, s)
	return server
}

// answer gives each error the code that CSI has for it. Requests are not logged, as they can hold secrets.
func (s *Server) answer(ctx context.Context, r any, call *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
	said, err := next(ctx, r)
	if err != nil {
		err = status.Error(codeOf(err), err.Error())
		s.log.Warn("a CSI call failed", "call", call.FullMethod, "error", err)
	}
	return said, err
}

// refusal is an error that this package makes itself.
type refusal struct {
	code    codes.Code
	message string
}

func (r *refusal) Error() string { return r.message }

func refuse(code codes.Code, format string, args ...any) error {
	return &refusal{code, fmt.Sprintf(format, args...)}
}

// codeOf is the CSI code of an error. The sidecars take Aborted, Unavailable and DeadlineExceeded to mean that
// something may have been made or still be under way, and ask again until they know. After most other codes they
// may forget the volume, so those are for when nothing is left of it.
func codeOf(err error) codes.Code {
	if own, ok := errors.AsType[*refusal](err); ok {
		return own.code
	}
	failure, ok := errors.AsType[*client.Failure](client.FromError(err))
	if !ok {
		return codes.Internal
	}
	switch failure.Code {
	case client.CodeTimedOut:
		return codes.DeadlineExceeded
	case client.CodeCancelled:
		return codes.Canceled
	case "not-ready", "disk-not-let-go": // both pass in a moment
		return codes.Aborted
	}
	switch failure.Class {
	case client.Invalid:
		return codes.InvalidArgument
	case client.Missing:
		return codes.NotFound
	case client.Conflict:
		return codes.FailedPrecondition
	case client.Exhausted:
		return codes.ResourceExhausted
	case client.Forbidden:
		return codes.PermissionDenied
	}
	return codes.Unavailable
}

// begin takes a volume or a snapshot for one call. CSI wants a second call for it to be refused meanwhile.
func (s *Server) begin(what string) (end func(), err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.busy[what] {
		return nil, refuse(codes.Aborted, "another call is at work on the %s", what)
	}
	s.busy[what] = true
	return func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		delete(s.busy, what)
	}, nil
}

// GetPluginInfo names the driver.
func (s *Server) GetPluginInfo(context.Context, *csi.GetPluginInfoRequest) (*csi.GetPluginInfoResponse, error) {
	return &csi.GetPluginInfoResponse{Name: DriverName, VendorVersion: s.version}, nil
}

// GetPluginCapabilities says that there is a controller, and that volumes grow while a pod has them.
func (s *Server) GetPluginCapabilities(context.Context, *csi.GetPluginCapabilitiesRequest) (*csi.GetPluginCapabilitiesResponse, error) {
	return &csi.GetPluginCapabilitiesResponse{Capabilities: []*csi.PluginCapability{
		{Type: &csi.PluginCapability_Service_{Service: &csi.PluginCapability_Service{
			Type: csi.PluginCapability_Service_CONTROLLER_SERVICE,
		}}},
		{Type: &csi.PluginCapability_VolumeExpansion_{VolumeExpansion: &csi.PluginCapability_VolumeExpansion{
			Type: csi.PluginCapability_VolumeExpansion_ONLINE,
		}}},
	}}, nil
}

// Probe says that the driver can be asked. Whether virtax answers shows at each call.
func (s *Server) Probe(context.Context, *csi.ProbeRequest) (*csi.ProbeResponse, error) {
	return &csi.ProbeResponse{Ready: wrapperspb.Bool(true)}, nil
}
