package guest

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net/netip"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	initpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/init"
)

const (
	// configWait is how long Reidentify waits for the configuration that has its token. The controller
	// sets the configuration first, and init hands it on by itself, so the call can come before it.
	configWait = 3 * time.Second
	// onForkTime is how long the on-fork command may run.
	onForkTime = 10 * time.Second
	// maxOnForkOutput is how much of the end of its output is given back.
	maxOnForkOutput = 4 << 10
)

// Options are what a Server is made with.
type Options struct {
	System System
	Log    *slog.Logger
	// Root is put before every path. It is for tests, and "" in a machine.
	Root string
}

// Server answers init (virtax.init.Guest) and the controller (vxlet.agent.v1.Agent).
type Server struct {
	initpb.UnimplementedGuestServer
	agentv1.UnimplementedAgentServer

	system System
	log    *slog.Logger
	root   string

	// reidentifying is held for the whole of a Reidentify, its on-fork command included.
	reidentifying sync.Mutex

	mu       sync.Mutex
	config   *agentv1.Config
	changed  chan struct{} // closed, and made anew, when config changes
	identity identity
	last     *agentv1.Reidentified // the answer that made identity.Reidentified true, if one did
	disowned int                   // how often the machine was started from a point

	noting   sync.Mutex // apart, since a warning can come under any lock
	warnings []string

	services services
}

// identity is whose machine this is. It is kept in RunDir for the next agent, should this one end.
type identity struct {
	Boot       string `json:"boot"`
	Address    string `json:"address"`
	Generation uint64 `json:"generation"`
	// Reidentified is false from a start from a point until Reidentify is done.
	Reidentified bool `json:"reidentified"`
	// Guarded says that the guard rule is in the kernel, and so in that of every fork.
	Guarded bool `json:"guarded"`
}

// New makes a Server, which takes up what an agent before it left in this boot.
func New(options Options) *Server {
	s := &Server{system: options.System, log: options.Log, root: options.Root, changed: make(chan struct{})}
	if s.log == nil {
		s.log = slog.New(slog.DiscardHandler)
	}
	text, err := os.ReadFile(s.path(identityFile))
	if err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			s.warn("the identity could not be read", err)
		}
		return s
	}
	var kept identity
	if err := json.Unmarshal(text, &kept); err != nil {
		s.warn("the identity could not be read", err)
	} else if kept.Boot == s.system.BootID() {
		s.identity = kept
		s.log.Info("took up the identity of the agent before", "generation", kept.Generation, "reidentified", kept.Reidentified)
	}
	return s
}

// Register adds both services to a gRPC server.
func (s *Server) Register(to grpc.ServiceRegistrar) {
	initpb.RegisterGuestServer(to, s)
	agentv1.RegisterAgentServer(to, s)
}

// warn logs a failure that the agent goes on after, and tells the controller of it once.
func (s *Server) warn(what string, err error) {
	s.log.Warn(what, "error", err)
	s.noting.Lock()
	defer s.noting.Unlock()
	if !slices.Contains(s.warnings, what) {
		s.warnings = append(s.warnings, what)
	}
}

func (s *Server) keepIdentity() {
	s.identity.Boot = s.system.BootID()
	text, err := json.Marshal(s.identity)
	if err == nil {
		err = put(s.path(identityFile), text, 0o644)
	}
	if err != nil {
		s.warn("the identity could not be kept", err)
	}
}

func (s *Server) address() string {
	address, err := s.system.Address()
	if err != nil {
		s.log.Warn("eth0 has no address", "error", err)
		return ""
	}
	return address.String()
}

// Configure takes the pod's configuration, at the agent's start and at each change.
func (s *Server) Configure(ctx context.Context, request *initpb.ConfigureRequest) (*initpb.ConfigureAnswer, error) {
	config := &agentv1.Config{}
	if err := json.Unmarshal([]byte(request.GetConfig()), config); err != nil {
		// The error could quote the text, which has the token in it.
		s.log.Error("the configuration is not one of vxlet's")
		return nil, status.Error(codes.InvalidArgument, "the configuration is not one of vxlet's")
	}
	if config.Version != agentv1.ConfigVersion {
		return nil, status.Errorf(codes.InvalidArgument, "the configuration has version %d, and this agent reads %d", config.Version, agentv1.ConfigVersion)
	}
	if config.Generation == 0 {
		return nil, status.Error(codes.InvalidArgument, "the configuration has no generation: the first is 1")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.log.Info("configured", "machine", request.GetMachine(), "why", request.GetWhy().String(),
		"pod", config.Pod.Namespace+"/"+config.Pod.Name, "generation", config.Generation)
	s.config = config
	close(s.changed)
	s.changed = make(chan struct{})

	switch {
	case s.identity.Generation == 0:
		// Nothing of this boot is known, so the machine was not started from a point, whose memory would
		// have it: the configuration is its own. This is also a fork that was rebooted.
		s.identity = identity{Generation: config.Generation, Reidentified: true}
		s.own()
	case !s.identity.Reidentified:
		// A fork. The names come with Reidentify, whether this is the source's configuration or its own.
		return &initpb.ConfigureAnswer{Configured: true}, nil
	case config.Generation > s.identity.Generation:
		// The machine has become another pod's, and the hook that says so did not come.
		s.log.Warn("a new generation without a hook")
		s.disown(ctx)
		return &initpb.ConfigureAnswer{Configured: true}, nil
	default:
		s.own()
	}

	if err := s.makeEmptyDirs(config.EmptyDirs); err != nil {
		s.warn("an emptyDir could not be made", err)
	}
	if s.takeUpServices(ctx, config) || config.Cluster.ServiceCIDR == "" {
		s.ready()
	}
	return &initpb.ConfigureAnswer{Configured: true}, nil
}

// own gives the machine its pod's names, and keeps whose it is.
func (s *Server) own() {
	s.identity.Address = s.address()
	if err := s.writeNames(s.config, s.identity.Address); err != nil {
		s.warn("the pod's names could not all be written", err)
	}
	s.keepIdentity()
}

// ready lets the main command start, when it waits in the shim (WaitReady).
func (s *Server) ready() {
	if err := put(s.path(readyFile), []byte(s.system.BootID()), 0o644); err != nil {
		s.warn("the ready file could not be written", err)
	}
}

// Hook is told of the moments of the machine's life. Init waits 5 seconds for the answer.
func (s *Server) Hook(ctx context.Context, request *initpb.HookRequest) (*initpb.HookAnswer, error) {
	began := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.config != nil && s.config.Debug != nil {
		time.Sleep(time.Duration(s.config.Debug.HookDelayMS) * time.Millisecond)
	}
	switch request.GetMoment() {
	case initpb.Hook_HOOK_BEFORE_CAPTURE:
		s.prepare(ctx)
	case initpb.Hook_HOOK_AFTER_START_FROM_POINT:
		s.disown(ctx)
	case initpb.Hook_HOOK_AFTER_WAKE:
		// It is the same machine, with the same address and the same memory, the Service rules included.
		if now := s.address(); now != "" && now != s.identity.Address && s.identity.Reidentified && s.config != nil {
			s.log.Warn("woke with another address", "was", s.identity.Address, "is", now)
			s.own()
		}
	}
	s.log.Info("hook", "moment", request.GetMoment().String(), "address", s.identity.Address, "took", time.Since(began))
	return &initpb.HookAnswer{Done: true}, nil
}

// prepare readies the pod for a capture. A hibernation is one too, and it does no harm there.
func (s *Server) prepare(ctx context.Context) {
	if !s.identity.Guarded {
		if err := s.system.NFT(ctx, guard); err != nil {
			s.log.Warn("no guard against the old address: each fork silences it by itself", "error", err)
		} else {
			s.identity.Guarded = true
		}
	}
	if s.identity.Reidentified {
		s.identity.Address = s.address()
	}
	s.keepIdentity()
	if err := s.system.Sync(); err != nil {
		s.warn("the root file system could not be synced", err)
	}
}

// PrepareFork does what the hook before a capture does.
func (s *Server) PrepareFork(ctx context.Context, request *agentv1.PrepareForkRequest) (*agentv1.Prepared, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.allowed(request.GetToken()); err != nil {
		return nil, err
	}
	s.prepare(ctx)
	return &agentv1.Prepared{Address: s.identity.Address, Generation: s.identity.Generation}, nil
}

// disown takes the identity of the pod that this memory was captured from off the machine. What the
// machine is to be instead comes with Reidentify; until then the pod is not ready.
func (s *Server) disown(ctx context.Context) {
	s.identity.Reidentified = false
	s.last = nil
	s.disowned++
	if err := s.writeMachineID(randomID()); err != nil {
		s.warn("the machine id could not be replaced", err)
	}
	s.cutOff(ctx)
	s.keepIdentity()
}

// cutOff ends the connections of the address the machine had. They are the source pod's, which goes on
// using them. It answers how many sockets and conntrack entries it ended.
//
// The order matters. The kernel ends a TCP socket with a reset to its peer, and a reset from the old
// address would end the source's own connection. So nothing may leave from that address first. The guard
// sees to that from the fork's first moment; without it the address is silenced here.
func (s *Server) cutOff(ctx context.Context) (sockets, flows int) {
	old, err := netip.ParseAddr(s.identity.Address)
	if err != nil {
		return 0, 0 // it had none, or it is done
	}
	now, err := s.system.Address()
	if err != nil || now == old {
		// The address is still to change. Reidentify tries again.
		s.log.Warn("the machine still has the address of its source", "address", old)
		return 0, 0
	}
	var silenced error
	if !s.identity.Guarded {
		silenced = s.system.NFT(ctx, silence(old))
	}
	if silenced != nil {
		s.warn("the old address could not be silenced", silenced)
	} else if sockets, err = s.system.DestroySockets(old); err != nil {
		s.warn("sock_destroy unavailable", err)
	}
	flows, err = s.system.ForgetFlows(func(flow Flow) bool { return flow.From.Addr() == old || flow.To.Addr() == old })
	if err != nil {
		s.warn("conntrack could not be flushed", err)
	}
	s.identity.Address = ""
	s.log.Info("cut off the old address", "old", old, "new", now, "sockets", sockets, "flows", flows)
	return sockets, flows
}

// guard lets nothing out whose source is not an address of the machine. It goes in before a capture. In
// the machine itself it changes nothing. In a fork it holds the source's connections back as soon as
// init has changed the address, with no program to run while the fork waits. The table is apart from the
// Service table, which is replaced whole.
var guard = forkTable("fib saddr type != local drop")

// silence is for a kernel without fib rules. It stays: a socket that could not be destroyed may try for
// long.
func silence(old netip.Addr) string { return forkTable(fmt.Sprintf("ip saddr %s drop", old)) }

func forkTable(rule string) string {
	return `table ip vxlet-fork
delete table ip vxlet-fork
table ip vxlet-fork {
  chain output {
    type filter hook output priority -300; policy accept;
    ` + rule + `
  }
}
`
}

// allowed checks a token against the configuration's.
func (s *Server) allowed(token string) error {
	if s.config == nil {
		return status.Error(codes.FailedPrecondition, "the agent has no configuration yet")
	}
	if !s.holds(token) {
		return status.Error(codes.PermissionDenied, "the token is not this pod's")
	}
	return nil
}

func (s *Server) holds(token string) bool {
	return s.config != nil && s.config.Token != "" && subtle.ConstantTimeCompare([]byte(token), []byte(s.config.Token)) == 1
}

// awaitToken waits for the configuration that has the token. It returns with s.mu held, also with an
// error.
func (s *Server) awaitToken(ctx context.Context, token string) error {
	late := time.NewTimer(configWait)
	defer late.Stop()
	for {
		s.mu.Lock()
		if s.holds(token) {
			return nil
		}
		changed := s.changed
		s.mu.Unlock()
		select {
		case <-changed:
			continue
		case <-late.C:
		case <-ctx.Done():
		}
		s.mu.Lock()
		return s.allowed(token)
	}
}

// Reidentify gives a machine that was started from a point the identity of its own pod. Asked again
// with the same generation, it gives the same answer and does nothing.
func (s *Server) Reidentify(ctx context.Context, to *agentv1.Identity) (*agentv1.Reidentified, error) {
	began := time.Now()
	s.reidentifying.Lock()
	defer s.reidentifying.Unlock()

	err := s.awaitToken(ctx, to.GetToken())
	defer s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	switch {
	case to.GetGeneration() != s.config.Generation:
		return nil, status.Errorf(codes.InvalidArgument, "the identity has generation %d, and the configuration %d", to.GetGeneration(), s.config.Generation)
	case to.GetGeneration() < s.identity.Generation:
		return nil, status.Errorf(codes.FailedPrecondition, "the machine has generation %d already", s.identity.Generation)
	case s.identity.Reidentified && to.GetGeneration() == s.identity.Generation:
		if s.last != nil {
			return s.last, nil
		}
		return &agentv1.Reidentified{Generation: s.identity.Generation, Address: s.identity.Address}, nil
	}

	// When the hook did it all, this finds nothing. It is for a hook that never came or came too early.
	sockets, flows := s.cutOff(ctx)
	address := s.address()
	if address == "" {
		return nil, status.Error(codes.Unavailable, "eth0 has no address yet")
	}
	if address == s.identity.Address {
		return nil, status.Error(codes.Unavailable, "the machine still has the address of its source")
	}

	config := *s.config
	config.Pod = agentv1.ConfigPod{Namespace: to.GetNamespace(), Name: to.GetName(), UID: to.GetUid(), Hostname: to.GetHostname(), Subdomain: to.GetSubdomain()}
	config.HostAliases = nil
	for _, alias := range to.GetHostAliases() {
		config.HostAliases = append(config.HostAliases, agentv1.ConfigHostAlias{IP: alias.GetIp(), Hostnames: alias.GetHostnames()})
	}
	if err := s.writeNames(&config, address); err != nil {
		// A pod with the source's names must not become ready.
		return nil, status.Errorf(codes.Internal, "the pod's names could not all be written: %v", err)
	}

	answer := &agentv1.Reidentified{Generation: to.GetGeneration(), Address: address, SocketsDestroyed: uint32(sockets), ConntrackFlushed: uint32(flows)}
	if to.GetOnFork() != "" {
		// Without the lock, so that Status answers and a capture is not held up. A second Reidentify waits.
		as := s.disowned
		s.mu.Unlock()
		output, exit := s.onFork(ctx, to, address)
		s.mu.Lock()
		if as != s.disowned {
			// Captured meanwhile, and this is the fork: the call is about the machine it came from.
			return nil, status.Error(codes.Aborted, "the machine was started from a point meanwhile")
		}
		answer.OnForkExit, answer.OnForkOutput = int32(exit), output
	}
	answer.TookUs = uint32(time.Since(began).Microseconds())
	if answer.OnForkExit != 0 {
		s.log.Warn("the on-fork command failed", "exit", answer.OnForkExit)
		return answer, nil // not ready: the controller takes it as a fork that failed
	}
	s.identity = identity{Address: address, Generation: to.GetGeneration(), Reidentified: true}
	s.last = answer
	s.keepIdentity()
	s.ready()
	s.log.Info("reidentified", "pod", to.GetNamespace()+"/"+to.GetName(), "generation", to.GetGeneration(),
		"address", address, "forked_from", to.GetForkedFrom(), "took", time.Since(began))
	return answer, nil
}

// onFork runs the pod's vxlet.dev/on-fork command. A command that could not be run, or took too long,
// has the exit code -1.
func (s *Server) onFork(ctx context.Context, to *agentv1.Identity, address string) (output string, exit int) {
	ctx, cancel := context.WithTimeout(ctx, onForkTime)
	defer cancel()
	wrote, exit, err := s.system.Shell(ctx, to.GetOnFork(), []string{
		"PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
		"HOME=/root",
		"VXLET_POD_NAME=" + to.GetName(),
		"VXLET_POD_NAMESPACE=" + to.GetNamespace(),
		"VXLET_POD_UID=" + to.GetUid(),
		"VXLET_POD_IP=" + address,
		"VXLET_FORKED_FROM=" + to.GetForkedFrom(),
	})
	if err != nil {
		wrote, exit = fmt.Appendf(wrote, "\nvxlet: the on-fork command did not end by itself: %v", err), -1
	}
	if over := len(wrote) - maxOnForkOutput; over > 0 {
		wrote = wrote[over:]
	}
	return strings.ToValidUTF8(string(wrote), "?"), exit
}

// Status says what the agent has applied.
func (s *Server) Status(context.Context, *agentv1.StatusRequest) (*agentv1.PodStatus, error) {
	version := s.services.version()
	s.noting.Lock()
	warnings := slices.Clone(s.warnings)
	s.noting.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	return &agentv1.PodStatus{
		Generation:   s.identity.Generation,
		Reidentified: s.identity.Reidentified,
		TableVersion: version,
		Address:      s.address(),
		BootId:       s.system.BootID(),
		Warnings:     warnings,
	}, nil
}
