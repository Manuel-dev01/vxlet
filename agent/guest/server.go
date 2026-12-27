package guest

import (
	"cmp"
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
	"sync/atomic"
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
	// volumeRetry is how long after a volume could not be made it is tried again.
	volumeRetry = time.Second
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
	began atomic.Bool // the main command was seen to run, in this boot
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
	machine  string        // virtax's id of the machine, as init last told it
	identity identity
	last     *agentv1.Reidentified // the answer that made identity.Reidentified true, if one did
	disowned int                   // how often the machine was started from a point
	unset    string                // the setting of the kernel that could not be made, and why; empty when all are
	served   bool                  // a Service table was in force, so the main command may start
	missing  string                // why a volume of the pod is not there, and empty when all are
	retrying bool                  // the volumes will be tried again
	giving   bool                  // the volumes are given to the pod's group just now

	noting   sync.Mutex // apart, since a warning can come under any lock
	warnings []string

	services services

	resolver resolver // names.go

	crew crew // the containers besides the main one
	// life ends with Close. In a machine the agent ends with its process.
	life  context.Context
	Close context.CancelFunc
}

// identity is whose machine this is. It is kept in RunDir for the next agent, should this one end.
type identity struct {
	Boot string `json:"boot"`
	// Machine and Address are what the machine had when the identity was last its own. Another machine or
	// address with the same memory is a fork. Address is empty while Reidentified is false.
	Machine    string `json:"machine"`
	Address    string `json:"address"`
	Generation uint64 `json:"generation"`
	// Reidentified is false from a start from a point until Reidentify is done.
	Reidentified bool `json:"reidentified"`
	// Captured says that the machine was readied for a capture since it got its identity.
	Captured bool `json:"captured"`
	// Foretold is the machine whose configuration said that it is a fork, before the hook did. It is for that hook
	// alone: it is empty once that came, once the machine is a pod of its own, and from the next capture on.
	Foretold string `json:"foretold,omitempty"`
	// Stale are the addresses of the source, and of its source, whose connections are still to be ended.
	Stale []string `json:"stale,omitempty"`
	// Guarded says that the guard rule is in the kernel, and so in that of every fork. Without it, Silenced
	// are the addresses that nothing may leave from.
	Guarded  bool     `json:"guarded"`
	Silenced []string `json:"silenced,omitempty"`
}

// owner is kept on the disk. A fork that boots has its source's disk, and can be told its source's
// configuration; this shows that it is not its own.
type owner struct {
	Machine    string `json:"machine"`
	Generation uint64 `json:"generation"`
}

// New makes a Server, which takes up what an agent before it left in this boot.
func New(options Options) *Server {
	s := &Server{system: options.System, log: options.Log, root: options.Root, changed: make(chan struct{})}
	s.life, s.Close = context.WithCancel(context.Background())
	s.crew.news, s.crew.over = make(chan struct{}), make(chan struct{})
	if s.log == nil {
		s.log = slog.New(slog.DiscardHandler)
	}
	s.makeMainDir()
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
	if config.Version < agentv1.ConfigVersion || config.Version > agentv1.ConfigVersionSysctls {
		return nil, status.Errorf(codes.InvalidArgument, "the configuration has version %d, and this agent reads up to %d", config.Version, agentv1.ConfigVersionSysctls)
	}
	if err := checkContainers(config.Containers, config.Ephemeral); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if config.Generation == 0 {
		return nil, status.Error(codes.InvalidArgument, "the configuration has no generation: the first is 1")
	}
	// Before anybody is told of the configuration, so that the first Status that counts has it.
	s.services.mu.Lock()
	s.passOn(ctx)
	s.services.mu.Unlock()
	if err := s.take(ctx, request, config); err != nil {
		return nil, err
	}
	// Apart from the lock: a slow nft must hold up no hook and no probe.
	served := s.takeUpServices(ctx, config)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.served = s.served || served
	s.makeTerminationLog(config.TerminationLog)
	s.keepMain()
	s.keepStays()
	s.makeVolumes()
	s.settle()
	return &initpb.ConfigureAnswer{Configured: true}, nil
}

// take makes config the pod's, and finds out whether it is this machine's own.
func (s *Server) take(ctx context.Context, request *initpb.ConfigureRequest, config *agentv1.Config) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if config.Generation < s.identity.Generation {
		s.log.Warn("refused an old configuration", "generation", config.Generation, "has", s.identity.Generation)
		return status.Errorf(codes.FailedPrecondition, "the machine has generation %d already", s.identity.Generation)
	}
	s.log.Info("configured", "machine", request.GetMachine(), "why", request.GetWhy().String(),
		"pod", config.Pod.Namespace+"/"+config.Pod.Name, "generation", config.Generation)
	s.config = config
	if err := s.system.OpenLowPorts(); err != nil {
		s.warn("a user other than root cannot listen on a port below 1024", err)
	}
	if err := s.system.TrackFlows(); err != nil {
		s.warn("the pod may lose connections when it has many", err)
	}
	s.setSysctls(config.Sysctls) // after the agent's own, of which the pod can want another
	s.crew.take(slices.Concat(config.Containers, config.Ephemeral), func(name string) bool { return marked(s.root, startedFile(name), s.system.BootID()) })
	s.machine = request.GetMachine()
	close(s.changed)
	s.changed = make(chan struct{})

	switch {
	case s.identity.Generation == 0:
		// Nothing of this boot is known, so the machine was not started from a point just now: its memory
		// would have it. It can still be a fork that was rebooted before it had its own configuration.
		s.identity.Generation = config.Generation
		if of := s.readOwner(); differ(of.Machine, s.machine) && config.Generation <= of.Generation {
			s.log.Warn("booted with the configuration of the machine it was forked from", "source", of.Machine)
			s.disown(ctx)
			return nil
		}
		s.own()
	case !s.identity.Reidentified:
		// A fork. The names come with Reidentify, whether this is the source's configuration or its own.
	case config.Generation > s.identity.Generation, differ(s.identity.Machine, s.machine), differ(s.identity.Address, s.address()):
		// From 0.1.22 on virtax tells a fork its own id before the hook, and until then after it. The hook has the
		// rest done that cannot be done yet.
		s.identity.Foretold = s.machine
		s.disown(ctx)
	default:
		s.own()
	}
	return nil
}

// differ says whether two names are known and not the same.
func differ(a, b string) bool { return a != "" && b != "" && a != b }

// own gives the machine its pod's names, and keeps whose it is.
func (s *Server) own() {
	s.identity.Reidentified = true
	if now := s.address(); now != "" {
		s.identity.Address = now
	}
	if err := s.writeNames(s.config, s.identity.Address); err != nil {
		s.warn("the pod's names could not all be written", err)
	}
	s.keepOwner()
	s.keepIdentity()
}

func (s *Server) readOwner() (of owner) {
	text, err := os.ReadFile(s.path(ownerFile))
	if err == nil {
		err = json.Unmarshal(text, &of)
	}
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		s.warn("the owner of the disk could not be read", err)
	}
	return of
}

func (s *Server) keepOwner() {
	s.identity.Machine = s.machine
	text, err := json.Marshal(owner{Machine: s.machine, Generation: s.identity.Generation})
	if err == nil {
		err = put(s.path(ownerFile), text, 0o644)
	}
	if err != nil {
		s.warn("the owner of the disk could not be kept", err)
	}
}

// makeVolumes makes the volumes that are not there, and sees to it that it is tried again when one
// cannot be made.
func (s *Server) makeVolumes() {
	err := s.mountVolumes(s.config)
	if err == nil && !s.given() {
		s.missing = "the volumes do not have the pod's group yet"
		return
	}
	if err == nil {
		s.missing = ""
		s.makeMainDir()                 // a volume can be over it now
		s.makeWorkdir(s.config.Workdir) // it can be in a volume
		return
	}
	s.missing = "a volume could not be made: " + err.Error()
	s.warn("a volume could not be made", err)
	if s.retrying {
		return
	}
	s.retrying = true
	time.AfterFunc(volumeRetry, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.retrying = false
		s.makeVolumes()
		s.settle()
	})
}

// notReady says why the pod cannot be ready whatever its probes say, and nothing when it can.
func (s *Server) notReady() string {
	if s.config == nil || !s.identity.Reidentified {
		return "the pod does not have its own identity yet"
	}
	return cmp.Or(s.unset, s.missing)
}

// setSysctls makes the pod's settings of the kernel. With one that cannot be made no container starts, as under a
// container runtime. They stay in a fork's memory, and are made again after each boot.
func (s *Server) setSysctls(all []agentv1.ConfigSysctl) {
	s.unset = ""
	for _, one := range all {
		if err := s.system.SetSysctl(one.Name, one.Value); err != nil {
			s.unset = fmt.Sprintf("the sysctl %s could not be set to %q: %v", one.Name, one.Value, err)
			s.warn("a sysctl of the pod could not be set", errors.New(s.unset))
			return
		}
	}
}

// settle lets the main command start when all is there for it, and holds it back in the shim
// (WaitReady, Held) otherwise.
func (s *Server) settle() {
	boot := []byte(s.system.BootID())
	ready := s.notReady() == ""
	if ready {
		s.startEphemeral()
	}
	if ready && len(s.config.Containers) > 0 {
		ready = s.assemble()
	} else if ready && len(s.config.Ephemeral) > 0 {
		// Their places are like those of containers that the main command would have to wait for: AwaitsContainers.
		if err := put(s.path(initializedFile), boot, 0o644); err != nil {
			s.warn("that there is nothing to wait for could not be kept", err)
		}
	}
	if !ready {
		if err := put(s.path(heldFile), boot, 0o644); err != nil {
			s.warn("the main command could not be held back", err)
		}
		return
	}
	if s.served || s.config.Cluster.ServiceCIDR == "" {
		if err := put(s.path(readyFile), boot, 0o644); err != nil {
			s.warn("the ready file could not be written", err)
		}
	}
	if err := os.Remove(s.path(heldFile)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		s.warn("the main command could not be let go", err)
	}
}

// Hook is told of the moments of the machine's life. Init waits 5 seconds for the answer.
func (s *Server) Hook(ctx context.Context, request *initpb.HookRequest) (*initpb.HookAnswer, error) {
	began := time.Now()
	s.mu.Lock()
	var delay time.Duration
	if s.config != nil && s.config.Debug != nil {
		delay = time.Duration(s.config.Debug.HookDelayMS) * time.Millisecond
	}
	s.mu.Unlock()
	time.Sleep(delay)

	if request.GetMoment() == initpb.Hook_HOOK_BEFORE_CAPTURE {
		s.prepare(ctx)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	switch request.GetMoment() {
	case initpb.Hook_HOOK_AFTER_START_FROM_POINT:
		if s.identity.Foretold != "" && s.identity.Foretold == s.machine {
			// The configuration said so already. The address may have changed only since.
			s.identity.Foretold = ""
			s.sever(ctx)
			s.keepIdentity()
			break
		}
		if s.identity.Reidentified && !s.identity.Captured && s.identity.Address != "" && s.identity.Address == s.address() {
			// The machine has got its own identity since it was started, and must not lose it.
			s.log.Warn("the hook after a start from a point came late")
			break
		}
		s.disown(ctx)
	case initpb.Hook_HOOK_AFTER_WAKE:
		// It is the same machine, with the same memory, the Service rules included. Its address may be
		// another, and init may have set the machine's own host name again.
		if s.identity.Reidentified && s.config != nil {
			s.own()
		}
	}
	s.log.Info("hook", "moment", request.GetMoment().String(), "address", s.address(), "took", time.Since(began))
	return &initpb.HookAnswer{Done: true}, nil
}

// prepare readies the pod for a capture. A hibernation is one too, and it does no harm there. It takes
// the lock only for a moment, since the pod goes on running meanwhile. A capture that did not wait for
// it goes on with it in the fork, so it says nothing here about whose the machine is.
func (s *Server) prepare(ctx context.Context) {
	s.mu.Lock()
	s.identity.Captured, s.identity.Foretold = true, ""
	s.mu.Unlock()

	// Each time, since the workload may have flushed it.
	err := s.enforceFork(ctx, guard)
	if err != nil {
		s.log.Warn("no guard against the old address: each fork silences it by itself", "error", err)
	}
	s.mu.Lock()
	s.identity.Guarded = err == nil
	s.keepIdentity()
	s.mu.Unlock()
	if err := s.system.Sync(); err != nil {
		s.warn("the root file system could not be synced", err)
	}
}

// PrepareFork does what the hook before a capture does.
func (s *Server) PrepareFork(ctx context.Context, request *agentv1.PrepareForkRequest) (*agentv1.Prepared, error) {
	s.mu.Lock()
	err := s.allowed(request.GetToken())
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	s.prepare(ctx)
	s.mu.Lock()
	defer s.mu.Unlock()
	return &agentv1.Prepared{Address: s.identity.Address, Generation: s.identity.Generation}, nil
}

// disown takes the identity of the pod that this memory was captured from off the machine. What the
// machine is to be instead comes with Reidentify; until then the pod is not ready.
func (s *Server) disown(ctx context.Context) {
	if old := s.identity.Address; old != "" && !slices.Contains(s.identity.Stale, old) {
		s.identity.Stale = append(slices.Clone(s.identity.Stale), old)
	}
	s.identity.Address = ""
	s.identity.Reidentified = false
	s.last = nil
	s.disowned++
	if err := s.writeMachineID(randomID()); err != nil {
		s.warn("the machine id could not be replaced", err)
	}
	s.log.Info("the machine is a fork, and gave up the identity of its source", "machine", s.machine)
	s.sever(ctx)
	s.keepIdentity()
}

// sever ends the source's connections as far as that can be done now. Reidentify does not go on before all are
// ended, and says why they are not.
func (s *Server) sever(ctx context.Context) {
	if _, _, err := s.cutOff(ctx, ""); err != nil {
		s.log.Info("the source's connections are still there, and it is tried again", "error", err)
	}
}

// cutOff ends the connections of the addresses that this memory had in other machines. They are the
// source pod's, which goes on using them. It answers how many sockets and conntrack entries it ended. With
// an error some may be left, and it is to be called again.
//
// The order matters. The kernel ends a TCP socket with a reset to its peer, and a reset from the old
// address would end the source's own connection. So nothing may leave from that address first. The guard
// sees to that from the fork's first moment; without it the address is silenced here.
//
// The machine can have an old address itself: it is still to change, or the source is gone and the cluster
// gave its address to the fork. given is the address that is known to be the machine's, or empty.
func (s *Server) cutOff(ctx context.Context, given string) (sockets, flows int, err error) {
	if len(s.identity.Stale) == 0 {
		return 0, 0, nil
	}
	now := s.address()
	if now == "" {
		return 0, 0, errors.New("eth0 has no address yet")
	}
	var cut, left []string
	var failed []error
	for _, old := range s.identity.Stale {
		if old == now && old != given {
			left = append(left, old)
			failed = append(failed, errors.New("the machine still has the address of its source"))
		} else {
			cut = append(cut, old)
		}
	}
	if len(cut) == 0 {
		return 0, 0, errors.Join(failed...)
	}
	if !s.identity.Guarded {
		var quiet []string
		for _, old := range slices.Concat(s.identity.Silenced, cut) {
			if old != now && !slices.Contains(quiet, old) {
				quiet = append(quiet, old)
			}
		}
		if !slices.Equal(quiet, s.identity.Silenced) {
			if err := s.enforceFork(ctx, silence(quiet...)); err != nil {
				s.warn("the old address could not be silenced", err)
				return 0, 0, fmt.Errorf("the old address could not be silenced: %w", err)
			}
			s.identity.Silenced = quiet
		}
	}
	for _, old := range cut {
		address, err := netip.ParseAddr(old)
		if err != nil {
			continue // not one that this agent wrote
		}
		n, err := s.system.DestroySockets(address)
		sockets += n
		switch {
		case errors.Is(err, errors.ErrUnsupported):
			// Nothing leaves from the address, so the source is safe. The app keeps connections that are dead.
			s.warn("sock_destroy unavailable", err)
		case err != nil:
			s.warn("connections of the source could not be ended", err)
			left = append(left, old)
			failed = append(failed, err)
		}
	}
	flows, err = s.system.ForgetFlows(func(flow Flow) bool {
		return slices.Contains(cut, flow.From.Addr().String()) || slices.Contains(cut, flow.To.Addr().String())
	})
	if err != nil {
		s.warn("conntrack could not be flushed", err)
	}
	s.identity.Stale = left
	s.log.Info("cut off the old addresses", "old", cut, "left", left, "now", now, "sockets", sockets, "flows", flows)
	return sockets, flows, errors.Join(failed...)
}

// enforceFork puts a script about old addresses in force.
func (s *Server) enforceFork(ctx context.Context, script string) error {
	ctx, cancel := context.WithTimeout(ctx, nftTime)
	defer cancel()
	return s.system.NFT(ctx, script)
}

// guard lets nothing out whose source is not an address of the machine. It goes in before a capture. In
// the machine itself it changes nothing. In a fork it holds the source's connections back as soon as
// init has changed the address, with no program to run while the fork waits. The table is apart from the
// Service table, which is replaced whole.
var guard = forkTable("fib saddr type != local drop")

// silence is for a kernel without fib rules. It stays: a socket that could not be destroyed may try for
// long. It replaces the one before.
func silence(old ...string) string {
	rules := make([]string, len(old))
	for i, address := range old {
		rules[i] = "ip saddr " + address + " drop"
	}
	return forkTable(rules...)
}

func forkTable(rules ...string) string {
	return `table ip vxlet-fork
delete table ip vxlet-fork
table ip vxlet-fork {
  chain output {
    type filter hook output priority -300; policy accept;
    ` + strings.Join(rules, "\n    ") + `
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

	address := s.address()
	switch given := to.GetAddress(); {
	case address == "":
		return nil, status.Error(codes.Unavailable, "eth0 has no address yet")
	case differ(given, address):
		return nil, status.Errorf(codes.Unavailable, "the machine has the address %s, and not yet %s", address, given)
	}
	// When the hook did it all, this finds nothing. It is for a hook that never came, came too early or did
	// not get it done.
	sockets, flows, err := s.cutOff(ctx, to.GetAddress())
	if err != nil {
		s.keepIdentity()
		return nil, status.Errorf(codes.Unavailable, "the source's connections are not cut off: %v", err)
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
	s.config = &config
	s.identity.Captured = false // before the command below: it may be captured while that runs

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
	s.identity.Address, s.identity.Generation, s.identity.Reidentified, s.identity.Foretold = address, to.GetGeneration(), true, ""
	s.last = answer
	s.keepOwner()
	s.keepIdentity()
	s.settle()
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
	s.noting.Lock()
	warnings := slices.Clone(s.warnings)
	s.noting.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	answer := &agentv1.PodStatus{
		Generation:   s.identity.Generation,
		Reidentified: s.identity.Reidentified,
		TableVersion: s.services.version.Load(),
		Address:      s.address(),
		BootId:       s.system.BootID(),
		Warnings:     warnings,
		NotReady:     s.notReady(),
		Entries:      s.services.entries.Load(),
		Ephemeral:    true,
	}
	s.tellRuns(answer)
	s.tellContainers(answer)
	if answer.NotReady == "" {
		answer.NotReady = s.crew.waits()
	}
	if answer.NotReady == "" && !s.began.Load() && s.config.Workdir != "" {
		answer.NotReady = "the main command has not started"
	}
	return answer, nil
}
