package guest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	initpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/init"
)

// fake is a kernel that keeps a list of what was done to it.
type fake struct {
	crewKernel
	mu       sync.Mutex
	address  string
	boot     string
	did      []string
	scripts  []string
	flows    []Flow
	nft      func(script string) error
	destroy  error
	shell    func() (string, int, error)
	mounted  map[string]string
	mount    error
	give     error
	hostname string
	lowPorts bool
	tracks   bool
	passOn   error
	sysctl   error
}

func (f *fake) note(what string) { f.mu.Lock(); f.did = append(f.did, what); f.mu.Unlock() }

func (f *fake) Address() (netip.Addr, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return netip.ParseAddr(f.address)
}
func (f *fake) BootID() string { return f.boot }
func (f *fake) SetHostname(name string) error {
	f.hostname = name
	f.note("hostname " + name)
	return nil
}
func (f *fake) OpenLowPorts() error { f.lowPorts = true; return nil }
func (f *fake) SetSysctl(name, value string) error {
	f.note("sysctl " + name + "=" + value)
	return f.sysctl
}
func (f *fake) TrackFlows() error            { f.tracks = true; return nil }
func (f *fake) PassOn(context.Context) error { return f.passOn }
func (f *fake) NFT(_ context.Context, script string) error {
	f.scripts = append(f.scripts, script)
	if strings.Contains(script, "fib saddr") {
		f.note("guard")
	} else if strings.Contains(script, "vxlet-fork") {
		f.note("silence")
	} else {
		f.note("services")
	}
	if f.nft != nil {
		return f.nft(script)
	}
	return nil
}
func (f *fake) DestroySockets(addr netip.Addr) (int, error) {
	f.note("destroy " + addr.String())
	return 2, f.destroy
}
func (f *fake) ForgetFlows(drop func(Flow) bool) (int, error) {
	f.note("forget")
	before := len(f.flows)
	f.flows = slices.DeleteFunc(f.flows, drop)
	return before - len(f.flows), nil
}
func (f *fake) MountEmpty(path, backing string, _ int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.mount != nil {
		return f.mount
	}
	f.did = append(f.did, "mount "+filepath.Base(path))
	f.mounted[filepath.ToSlash(path)] = filepath.ToSlash(backing)
	return nil
}
func (f *fake) Followed(string) bool { return false }
func (f *fake) SubPath(dir, part string, makes bool) (string, error) {
	at := filepath.Join(dir, part)
	if _, err := os.Stat(at); err == nil {
		return at, nil
	} else if !makes {
		return "", err
	}
	return at, os.MkdirAll(at, 0o777)
}
func (f *fake) Bind(from, path string, readOnly bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.did = append(f.did, "bind "+filepath.Base(path))
	f.mounted[filepath.ToSlash(path)] = filepath.ToSlash(from)
	if readOnly {
		f.mounted[filepath.ToSlash(path)] += " to read"
	}
	return f.mount
}
func (f *fake) GiveToGroup(dir string, group int, onMismatch bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.did = append(f.did, fmt.Sprintf("give %s to %d %v", filepath.Base(dir), group, onMismatch))
	return f.give
}
func (f *fake) Mounted(path string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, there := f.mounted[filepath.ToSlash(path)]
	return there
}
func (f *fake) Sync() error            { f.note("sync"); return nil }
func (f *fake) Disk() (DiskUse, error) { return DiskUse{Capacity: 100, Used: 40, InodesUsed: 7}, nil }
func (f *fake) Shell(_ context.Context, command string, env []string) ([]byte, int, error) {
	f.note("shell " + command + " as " + env[2])
	output, exit, err := f.shell()
	return []byte(output), exit, err
}

const sourceUID, forkUID = "6f1c2d3e-0000-4000-8000-0000000000aa", "6f1c2d3e-0000-4000-8000-0000000000bb"

func configOf(name, uid, token string, generation uint64) agentv1.Config {
	return agentv1.Config{
		Version: 1, Token: token, Generation: generation,
		Pod:     agentv1.ConfigPod{Namespace: "default", Name: name, UID: uid, Hostname: name},
		Cluster: agentv1.ConfigCluster{Domain: "cluster.local", DNS: "10.43.0.10", ServiceCIDR: "10.43.0.0/16"},
		DNS:     agentv1.ConfigDNS{Nameservers: []string{"10.43.0.10"}, Search: []string{"default.svc.cluster.local"}, Options: []string{"ndots:5"}},
	}
}

type pod struct {
	*Server
	t       *testing.T
	kernel  *fake
	root    string
	machine string
}

func newPod(t *testing.T) *pod {
	t.Helper()
	p := &pod{t: t, root: t.TempDir(), machine: "mch_1", kernel: &fake{address: "10.64.0.10", boot: "boot-1", mounted: map[string]string{}}}
	p.kernel.crewKernel = newCrewKernel(p)
	p.restart()
	t.Cleanup(func() { p.halt() })
	return p
}

// halt ends the agent, and what it does by itself.
func (p *pod) halt() { p.Close(); p.crew.work.Wait() }

// restart is an agent that ends and is started again, in the same machine.
func (p *pod) restart() {
	if p.Server != nil {
		p.halt()
	}
	p.Server = New(Options{System: p.kernel, Root: p.root})
}

func (p *pod) configure(config agentv1.Config) {
	p.t.Helper()
	text, _ := json.Marshal(config)
	if _, err := p.Configure(p.t.Context(), &initpb.ConfigureRequest{Config: string(text), Machine: p.machine}); err != nil {
		p.t.Fatal(err)
	}
}

func (p *pod) hook(moment initpb.Hook) {
	p.t.Helper()
	if _, err := p.Hook(p.t.Context(), &initpb.HookRequest{Moment: moment}); err != nil {
		p.t.Fatal(err)
	}
}

func (p *pod) file(name string) string {
	p.t.Helper()
	text, err := os.ReadFile(filepath.Join(p.root, name))
	if err != nil {
		p.t.Fatal(err)
	}
	return string(text)
}

func (p *pod) isReady() bool {
	ctx, cancel := context.WithTimeout(p.t.Context(), time.Millisecond)
	defer cancel()
	return WaitReady(ctx, p.root, p.kernel.boot)
}

func (p *pod) status() *agentv1.PodStatus {
	got, _ := p.Status(p.t.Context(), nil)
	return got
}

func identityOf(name, uid, token string, generation uint64) *agentv1.Identity {
	return &agentv1.Identity{Token: token, Generation: generation, Namespace: "default", Name: name, Uid: uid, Hostname: name, ForkedFrom: "source"}
}

func table(version uint64, token string, endpoint string) *agentv1.ServiceTable {
	return &agentv1.ServiceTable{Token: token, Version: version, Services: []*agentv1.Service{{
		Namespace: "kube-system", Name: "kube-dns", ClusterIp: "10.43.0.10",
		Ports: []*agentv1.ServicePort{{Name: "dns", Protocol: agentv1.Protocol_PROTOCOL_UDP, Port: 53, Endpoints: []*agentv1.Endpoint{{Address: endpoint, Port: 53}}}},
	}}}
}

func wantCode(t *testing.T, err error, want codes.Code) {
	t.Helper()
	if status.Code(err) != want {
		t.Fatalf("got %v, want %v", err, want)
	}
}

func TestColdPod(t *testing.T) {
	p := newPod(t)
	p.configure(configOf("source", sourceUID, "a", 1))
	if p.isReady() {
		t.Error("ready before the first Service table")
	}
	if got := p.file("/etc/hosts"); !strings.Contains(got, "10.64.0.10\tsource\n") || !strings.Contains(got, "127.0.0.1\tlocalhost\n") {
		t.Errorf("hosts:\n%s", got)
	}
	if got, want := p.file("/etc/resolv.conf"), "nameserver 10.43.0.10\nsearch default.svc.cluster.local\noptions ndots:5\n"; got != want {
		t.Errorf("resolv.conf: %q", got)
	}
	if got := p.file("/etc/machine-id"); got != "6f1c2d3e0000400080000000000000aa\n" {
		t.Errorf("machine-id %q", got)
	}
	if !p.kernel.lowPorts {
		t.Error("ports below 1024 are for root alone")
	}
	if !p.kernel.tracks {
		t.Error("conntrack has only the few entries that the kernel gives a small machine")
	}
	if p.kernel.hostname != "source" || p.file("/etc/hostname") != "source\n" {
		t.Error("the host name is not the pod's")
	}
	if _, err := p.ApplyServices(t.Context(), table(4, "a", "10.64.0.9")); err != nil {
		t.Fatal(err)
	}
	if got := p.status(); !p.isReady() || !got.Reidentified || got.Generation != 1 || got.TableVersion != 4 || got.Address != "10.64.0.10" || len(got.Warnings) > 0 {
		t.Errorf("status %v", got)
	}
}

// Without a Service range there is no table to wait for.
func TestReadyWithoutServices(t *testing.T) {
	p := newPod(t)
	config := configOf("s1", sourceUID, "a", 1)
	config.Cluster = agentv1.ConfigCluster{}
	p.configure(config)
	if !p.isReady() {
		t.Error("not ready")
	}
}

func TestConfigureRefuses(t *testing.T) {
	p := newPod(t)
	for _, text := range []string{"", "[]", `{"v":6,"generation":1}`, `{"v":1}`, `{"v":1,"token":"very-secret","generation":"x"}`,
		`{"v":3,"generation":1,"containers":[{"name":"../x","kind":"app","command":["true"]}]}`, `{"v":3,"generation":1,"containers":[{"name":"x","kind":"y","command":["true"]}]}`,
		`{"v":3,"generation":1,"containers":[{"name":"x","kind":"app"}]}`} {
		_, err := p.Configure(t.Context(), &initpb.ConfigureRequest{Config: text})
		wantCode(t, err, codes.InvalidArgument)
		if strings.Contains(err.Error(), "very-secret") {
			t.Error("the error shows the token")
		}
	}
}

func fork(t *testing.T) *pod { return forkOf(t, newPod(t)) }

func noFib(script string) error {
	if strings.Contains(script, "fib saddr") {
		return errors.New("no fib")
	}
	return nil
}

func forkOf(t *testing.T, p *pod) *pod {
	t.Helper()
	p.configure(configOf("source", sourceUID, "a", 1))
	if _, err := p.ApplyServices(t.Context(), table(4, "a", "10.64.0.9")); err != nil {
		t.Fatal(err)
	}
	p.hook(initpb.Hook_HOOK_BEFORE_CAPTURE)
	if !slices.Contains(p.kernel.did, "guard") {
		t.Error("captured without the guard")
	}
	// From here on p is the fork: the same memory, with another address.
	p.machine, p.kernel.address, p.kernel.did = "mch_2", "10.64.0.33", nil
	return p
}

func TestFork(t *testing.T) {
	p := fork(t)
	p.kernel.flows = []Flow{
		{Protocol: 6, From: netip.MustParseAddrPort("10.64.0.10:4000"), To: netip.MustParseAddrPort("10.43.0.1:443")},
		{Protocol: 6, From: netip.MustParseAddrPort("10.64.0.7:4000"), To: netip.MustParseAddrPort("10.64.0.10:80")},
		{Protocol: 6, From: netip.MustParseAddrPort("127.0.0.1:4000"), To: netip.MustParseAddrPort("127.0.0.1:80")},
	}
	p.hook(initpb.Hook_HOOK_AFTER_START_FROM_POINT)
	if want := []string{"destroy 10.64.0.10", "forget"}; !slices.Equal(p.kernel.did, want) {
		t.Errorf("did %q, want %q", p.kernel.did, want)
	}
	if len(p.kernel.flows) != 1 {
		t.Errorf("flows left: %v", p.kernel.flows)
	}
	if id := p.file("/etc/machine-id"); id == "6f1c2d3e0000400080000000000000aa\n" || len(id) != 33 {
		t.Errorf("machine-id %q is the source's, or none", id)
	}
	if p.status().Reidentified {
		t.Error("still has the source's identity")
	}
	probe, err := p.Probe(t.Context(), &agentv1.ProbeRequest{Kind: &agentv1.ProbeRequest_Tcp{Tcp: &agentv1.TCPSocket{Port: 1}}})
	if err != nil || probe.Success || !strings.Contains(probe.Message, "identity") {
		t.Errorf("probe of a fork with no identity: %v, %v", probe, err)
	}

	// The source's token is of no use for the fork's identity once the fork has its own.
	p.configure(configOf("fork", forkUID, "b", 2))
	if p.status().Reidentified {
		t.Error("a configuration alone makes no identity")
	}
	answer, err := p.Reidentify(t.Context(), identityOf("fork", forkUID, "b", 2))
	if err != nil {
		t.Fatal(err)
	}
	if answer.Address != "10.64.0.33" || answer.Generation != 2 {
		t.Errorf("answer %v", answer)
	}
	if hosts := p.file("/etc/hosts"); !strings.Contains(hosts, "10.64.0.33\tfork\n") || strings.Contains(hosts, "source") {
		t.Errorf("hosts:\n%s", hosts)
	}
	if p.file("/etc/machine-id") != "6f1c2d3e0000400080000000000000bb\n" || p.kernel.hostname != "fork" {
		t.Error("the names are not the fork's")
	}
	if got := p.status(); !got.Reidentified || got.Generation != 2 || got.TableVersion != 4 {
		t.Errorf("status %v", got)
	}

	// An answer that was lost: asked again, nothing is done twice.
	p.kernel.did = nil
	again, err := p.Reidentify(t.Context(), identityOf("fork", forkUID, "b", 2))
	if err != nil || again.Address != answer.Address || len(p.kernel.did) > 0 {
		t.Errorf("again: %v, %v, did %q", again, err, p.kernel.did)
	}
}

func TestReidentifyWaitsForItsConfiguration(t *testing.T) {
	p := fork(t)
	p.hook(initpb.Hook_HOOK_AFTER_START_FROM_POINT)
	done := make(chan error)
	go func() {
		_, err := p.Reidentify(t.Context(), identityOf("fork", forkUID, "b", 2))
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("did not wait: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	p.configure(configOf("fork", forkUID, "b", 2))
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestReidentifyRefuses(t *testing.T) {
	p := fork(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	p.hook(initpb.Hook_HOOK_AFTER_START_FROM_POINT)
	p.configure(configOf("fork", forkUID, "b", 2))
	_, err := p.Reidentify(ctx, identityOf("fork", forkUID, "a", 2))
	wantCode(t, err, codes.PermissionDenied)
	_, err = p.Reidentify(t.Context(), identityOf("fork", forkUID, "b", 3))
	wantCode(t, err, codes.InvalidArgument)
	if p.status().Reidentified {
		t.Error("a refused identity was taken")
	}
}

// The hook can come before the address changes. Nothing may be cut then: the resets would go out.
func TestHookBeforeTheAddressChanges(t *testing.T) {
	p := fork(t)
	p.kernel.address = "10.64.0.10"
	p.hook(initpb.Hook_HOOK_AFTER_START_FROM_POINT)
	if len(p.kernel.did) > 0 {
		t.Errorf("did %q with the source's address in place", p.kernel.did)
	}
	p.configure(configOf("fork", forkUID, "b", 2))
	_, err := p.Reidentify(t.Context(), identityOf("fork", forkUID, "b", 2))
	wantCode(t, err, codes.Unavailable)

	p.kernel.address = "10.64.0.33"
	answer, err := p.Reidentify(t.Context(), identityOf("fork", forkUID, "b", 2))
	if err != nil || answer.SocketsDestroyed != 2 {
		t.Errorf("got %v, %v", answer, err)
	}
	if want := []string{"destroy 10.64.0.10", "forget", "hostname fork"}; !slices.Equal(p.kernel.did, want) {
		t.Errorf("did %q, want %q", p.kernel.did, want)
	}
}

// Without the guard the fork silences the old address, and does so first: a socket destroyed before would
// send a reset from it, and end the source's connection.
func TestNoGuard(t *testing.T) {
	p := newPod(t)
	p.kernel.nft = noFib
	forkOf(t, p)
	p.hook(initpb.Hook_HOOK_AFTER_START_FROM_POINT)
	if want := []string{"silence", "destroy 10.64.0.10", "forget"}; !slices.Equal(p.kernel.did, want) {
		t.Errorf("did %q, want %q", p.kernel.did, want)
	}
	if !strings.Contains(p.kernel.scripts[len(p.kernel.scripts)-1], "ip saddr 10.64.0.10 drop") {
		t.Error("the old address is not silenced")
	}
}

// When nothing holds the old address back, no socket is destroyed.
func TestNoDestroyWithoutSilence(t *testing.T) {
	p := newPod(t)
	p.kernel.nft = noFib
	forkOf(t, p)
	p.kernel.nft = func(string) error { return errors.New("no nft") }
	p.hook(initpb.Hook_HOOK_AFTER_START_FROM_POINT)
	if slices.Contains(p.kernel.did, "destroy 10.64.0.10") {
		t.Error("destroyed sockets whose resets could go out")
	}
	if !slices.Contains(p.status().Warnings, "the old address could not be silenced") {
		t.Errorf("warnings %q", p.status().Warnings)
	}
	p.configure(configOf("fork", forkUID, "b", 2))
	_, err := p.Reidentify(t.Context(), identityOf("fork", forkUID, "b", 2))
	wantCode(t, err, codes.Unavailable)

	// It is tried again until it is done.
	p.kernel.nft = noFib
	answer, err := p.Reidentify(t.Context(), identityOf("fork", forkUID, "b", 2))
	if err != nil || answer.SocketsDestroyed != 2 {
		t.Errorf("got %v, %v", answer, err)
	}
}

// A socket that could not be ended is the source's, so the fork is not ready with it.
func TestDestroyIsTriedAgain(t *testing.T) {
	p := fork(t)
	p.kernel.destroy = errors.New("interrupted")
	p.hook(initpb.Hook_HOOK_AFTER_START_FROM_POINT)
	p.restart() // what is left to do outlives the agent
	p.configure(configOf("fork", forkUID, "b", 2))
	_, err := p.Reidentify(t.Context(), identityOf("fork", forkUID, "b", 2))
	wantCode(t, err, codes.Unavailable)
	if got := p.status(); got.Reidentified || got.NotReady == "" {
		t.Errorf("status %v", got)
	}
	p.kernel.destroy = nil
	if _, err := p.Reidentify(t.Context(), identityOf("fork", forkUID, "b", 2)); err != nil {
		t.Fatal(err)
	}
	if got := p.status(); !got.Reidentified || got.NotReady != "" {
		t.Errorf("status %v", got)
	}
}

func TestNoSockDestroyIsAWarning(t *testing.T) {
	p := fork(t)
	p.kernel.destroy = fmt.Errorf("destroy: %w", errors.ErrUnsupported)
	p.hook(initpb.Hook_HOOK_AFTER_START_FROM_POINT)
	p.configure(configOf("fork", forkUID, "b", 2))
	if _, err := p.Reidentify(t.Context(), identityOf("fork", forkUID, "b", 2)); err != nil {
		t.Fatal(err)
	}
	if got := p.status(); !got.Reidentified || !slices.Contains(got.Warnings, "sock_destroy unavailable") {
		t.Errorf("status %v", got)
	}
}

func TestOnFork(t *testing.T) {
	p := fork(t)
	p.hook(initpb.Hook_HOOK_AFTER_START_FROM_POINT)
	p.configure(configOf("fork", forkUID, "b", 2))
	to := identityOf("fork", forkUID, "b", 2)
	to.OnFork = "reseed"

	p.kernel.shell = func() (string, int, error) { return strings.Repeat("x", 9000) + "no", 3, nil }
	answer, err := p.Reidentify(t.Context(), to)
	if err != nil || answer.OnForkExit != 3 || len(answer.OnForkOutput) != maxOnForkOutput || !strings.HasSuffix(answer.OnForkOutput, "no") {
		t.Fatalf("got exit %d and %d bytes, %v", answer.GetOnForkExit(), len(answer.GetOnForkOutput()), err)
	}
	if p.status().Reidentified {
		t.Error("ready after a failed on-fork command")
	}
	p.kernel.shell = func() (string, int, error) { return "", 0, context.DeadlineExceeded }
	if answer, err = p.Reidentify(t.Context(), to); err != nil || answer.OnForkExit != -1 {
		t.Fatalf("a command that took too long: %v, %v", answer, err)
	}
	p.kernel.shell = func() (string, int, error) { return "ok", 0, nil }
	if answer, err = p.Reidentify(t.Context(), to); err != nil || answer.OnForkExit != 0 || !p.status().Reidentified {
		t.Fatalf("got %v, %v", answer, err)
	}
	if !slices.Contains(p.kernel.did, "shell reseed as VXLET_POD_NAME=fork") {
		t.Errorf("did %q", p.kernel.did)
	}
}

// A machine that is captured while its on-fork command runs must not give that pod's name to the fork.
func TestCapturedDuringOnFork(t *testing.T) {
	p := fork(t)
	p.hook(initpb.Hook_HOOK_AFTER_START_FROM_POINT)
	p.configure(configOf("fork", forkUID, "b", 2))
	to := identityOf("fork", forkUID, "b", 2)
	to.OnFork = "slow"
	p.kernel.shell = func() (string, int, error) {
		p.hook(initpb.Hook_HOOK_AFTER_START_FROM_POINT)
		return "", 0, nil
	}
	_, err := p.Reidentify(t.Context(), to)
	wantCode(t, err, codes.Aborted)
	if p.status().Reidentified {
		t.Error("the fork took the identity of the machine it came from")
	}
}

func TestAgentRestarts(t *testing.T) {
	t.Run("in a cold pod", func(t *testing.T) {
		p := newPod(t)
		p.configure(configOf("source", sourceUID, "a", 1))
		if _, err := p.ApplyServices(t.Context(), table(4, "a", "10.64.0.9")); err != nil {
			t.Fatal(err)
		}
		if strings.Contains(p.file(tableFile), "\x0a\x01a") {
			t.Error("the token is in the table's file")
		}
		p.restart()
		p.configure(configOf("source", sourceUID, "a", 1))
		last := p.kernel.scripts[len(p.kernel.scripts)-1]
		if got := p.status(); got.TableVersion != 4 || !strings.Contains(last, "delete table ip vxlet\n") {
			t.Errorf("status %v after the script\n%s", got, last)
		}
	})
	t.Run("in a fork with no identity yet", func(t *testing.T) {
		p := fork(t)
		p.hook(initpb.Hook_HOOK_AFTER_START_FROM_POINT)
		p.restart()
		p.configure(configOf("source", sourceUID, "a", 1)) // the point's configuration, which is not the fork's
		if p.status().Reidentified || p.kernel.hostname != "source" {
			t.Error("took the source's identity")
		}
		p.configure(configOf("fork", forkUID, "b", 2))
		if _, err := p.Reidentify(t.Context(), identityOf("fork", forkUID, "b", 2)); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("with the machine", func(t *testing.T) {
		p := fork(t)
		p.hook(initpb.Hook_HOOK_AFTER_START_FROM_POINT)
		p.kernel.boot = "boot-2"
		if p.isReady() {
			t.Error("ready by the file of another boot")
		}
		p.restart()
		p.configure(configOf("fork", forkUID, "b", 2))
		if got := p.status(); !got.Reidentified || got.Generation != 2 || got.TableVersion != 0 {
			t.Errorf("a fork that was rebooted: %v", got)
		}
	})
}

func TestHibernation(t *testing.T) {
	p := newPod(t)
	p.configure(configOf("source", sourceUID, "a", 1))
	p.hook(initpb.Hook_HOOK_BEFORE_CAPTURE)
	p.hook(initpb.Hook_HOOK_AFTER_WAKE)
	if got := p.status(); !got.Reidentified || got.Generation != 1 {
		t.Errorf("status %v", got)
	}
}

func TestApplyServices(t *testing.T) {
	p := newPod(t)
	_, err := p.ApplyServices(t.Context(), table(1, "a", "10.64.0.9"))
	wantCode(t, err, codes.FailedPrecondition)
	p.configure(configOf("source", sourceUID, "a", 1))
	_, err = p.ApplyServices(t.Context(), table(1, "wrong", "10.64.0.9"))
	wantCode(t, err, codes.PermissionDenied)

	if _, err = p.ApplyServices(t.Context(), table(5, "a", "10.64.0.9")); err != nil {
		t.Fatal(err)
	}
	scripts := len(p.kernel.scripts)
	late, err := p.ApplyServices(t.Context(), table(4, "a", "10.64.0.8"))
	if err != nil || late.Version != 5 || len(p.kernel.scripts) != scripts {
		t.Errorf("an old table: %v, %v", late, err)
	}

	client, server := netip.MustParseAddrPort("10.64.0.10:4000"), netip.MustParseAddrPort("10.43.0.10:53")
	p.kernel.flows = []Flow{
		{Protocol: 17, From: client, To: server, Answers: netip.MustParseAddrPort("10.64.0.9:53")},
		{Protocol: 17, From: client, To: server, Answers: netip.MustParseAddrPort("10.64.0.12:53")},
		{Protocol: 6, From: client, To: server, Answers: netip.MustParseAddrPort("10.64.0.9:53")},
	}
	if _, err = p.ApplyServices(t.Context(), table(6, "a", "10.64.0.12")); err != nil {
		t.Fatal(err)
	}
	if last := p.kernel.scripts[len(p.kernel.scripts)-1]; strings.Contains(last, "delete table") {
		t.Errorf("a change replaced the whole table:\n%s", last)
	}
	if len(p.kernel.flows) != 2 || p.kernel.flows[0].Answers.String() != "10.64.0.12:53" {
		t.Errorf("flows left: %v", p.kernel.flows)
	}

	// Someone in the pod flushed the rules: the change in place fails, and the whole table goes in.
	p.kernel.nft = func(script string) error {
		if strings.Contains(script, "delete table ip vxlet") {
			return nil
		}
		return errors.New("no such chain")
	}
	if got, err := p.ApplyServices(t.Context(), table(7, "a", "10.64.0.13")); err != nil || got.Version != 7 {
		t.Errorf("got %v, %v", got, err)
	}
	p.kernel.nft = func(string) error { return errors.New("broken") }
	_, err = p.ApplyServices(t.Context(), table(8, "a", "10.64.0.14"))
	wantCode(t, err, codes.Internal)
	if v := p.status().TableVersion; v != 0 {
		t.Errorf("version %d is said to be in force, and what is in force is not known", v)
	}
	_, err = p.ApplyServices(t.Context(), table(9, "a", "not an address"))
	wantCode(t, err, codes.InvalidArgument)
}

// The pod says that it is the entry of Services only when it is, also to a controller that sent it the table before.
func TestEntries(t *testing.T) {
	for name, cannot := range map[string]error{"a kernel that takes them": nil, "a kernel that does not": errors.New("no such rule")} {
		t.Run(name, func(t *testing.T) {
			p := newPod(t)
			p.kernel.passOn = cannot
			p.configure(configOf("source", sourceUID, "a", 1))
			sent := table(5, "a", "10.64.0.9")
			sent.Services[0].Ports[0].EntryPort = 62848
			if _, err := p.ApplyServices(t.Context(), sent); err != nil {
				t.Fatal(err)
			}
			script, is := p.kernel.scripts[len(p.kernel.scripts)-1], p.status()
			if want := cannot == nil; is.Entries != want || strings.Contains(script, "62848") != want || is.TableVersion != 5 {
				t.Errorf("status %v, and the rules are:\n%s", is, script)
			}
			if (cannot != nil) != (len(is.Warnings) == 1) {
				t.Errorf("warnings %q", is.Warnings)
			}
		})
	}
}

func TestEmptyDirs(t *testing.T) {
	p := newPod(t)
	full := filepath.Join(p.root, "full")
	if err := errors.Join(os.MkdirAll(full, 0o755), os.WriteFile(filepath.Join(full, "of-the-image"), nil, 0o644)); err != nil {
		t.Fatal(err)
	}
	config := configOf("source", sourceUID, "a", 1)
	config.EmptyDirs = []agentv1.ConfigEmptyDir{{Path: "/cache"}, {Path: "/full"}, {Path: "/shm", Memory: true, SizeBytes: 1 << 20}}
	p.configure(config)
	at := func(name string) string { return filepath.ToSlash(filepath.Join(p.root, name)) }
	want := map[string]string{at("/full"): at(backingDir + "/1"), at("/shm"): ""}
	check := func(when string) {
		t.Helper()
		if len(p.kernel.mounted) != len(want) || p.kernel.mounted[at("/full")] != want[at("/full")] || !p.kernel.Mounted(at("/shm")) {
			t.Errorf("%s: mounted %v, want %v", when, p.kernel.mounted, want)
		}
	}
	check("at first")
	if _, err := os.Stat(filepath.Join(p.root, "cache")); err != nil {
		t.Error(err)
	}
	// What the pod wrote must still be there after a reboot, not hidden by an empty directory.
	if err := os.WriteFile(filepath.Join(p.root, "cache", "of-the-pod"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	p.kernel.boot, p.kernel.mounted = "boot-2", map[string]string{}
	p.restart()
	p.configure(config)
	check("after a reboot")
}

// Volumes that the pod has in parts or at several places: each is mounted once, out of sight, and bound from there.
func TestBinds(t *testing.T) {
	p := newPod(t)
	at := func(name string) string { return filepath.ToSlash(filepath.Join(p.root, name)) }
	const cache, data, app = agentv1.VolumesDir + "/cache", agentv1.VolumesDir + "/data", agentv1.VolumesDir + "/app/0"
	if err := errors.Join(os.MkdirAll(at(app), 0o755), os.WriteFile(at(app+"/file"), []byte("a: b"), 0o644)); err != nil {
		t.Fatal(err)
	}
	config := configOf("source", sourceUID, "a", 1)
	config.Version = agentv1.ConfigVersionBinds
	config.EmptyDirs = []agentv1.ConfigEmptyDir{{Path: "/z"}, {Path: cache, Memory: true}}
	config.Binds = []agentv1.ConfigBind{
		{Path: "/a/logs", From: cache, SubPath: "logs/web"},
		{Path: "/a", From: cache, ReadOnly: true},
		{Path: "/z/app.yaml", From: app, SubPath: "file"},
		{Path: "/tmp", From: data, SubPath: "tmp", Disk: true},
	}
	p.kernel.mounted[at("/tmp")] = "init"
	p.configure(config)
	if got := p.status().GetNotReady(); !strings.Contains(got, "/tmp") || !strings.Contains(got, "its disk is not mounted") {
		t.Errorf("without the disk the pod is not ready for %q", got)
	}
	p.kernel.mu.Lock()
	p.kernel.mounted[at(data)] = "disk"
	p.kernel.mu.Unlock()
	p.restart()
	p.configure(config)
	want := map[string]string{
		at(cache): "", at(data): "disk", at("/a"): at(cache) + " to read", at("/a/logs"): at(cache + "/logs/web"),
		at("/z/app.yaml"): at(app + "/file"), at("/tmp"): at(data + "/tmp"),
	}
	if !maps.Equal(p.kernel.mounted, want) {
		t.Errorf("mounted %v, want %v", p.kernel.mounted, want)
	}
	if did := strings.Join(p.kernel.did, ", "); !strings.Contains(did, "mount cache, bind a, bind logs") || strings.Count(did, "bind tmp") != 1 {
		t.Errorf("did %q", did)
	}
	if info, err := os.Stat(at(cache + "/logs/web")); err != nil || !info.IsDir() {
		t.Errorf("the subPath was not made: %v", err)
	}
	if info, err := os.Stat(at("/z/app.yaml")); err != nil || info.IsDir() {
		t.Errorf("one file has no file to be mounted over: %v", err)
	}
	before := len(p.kernel.did)
	p.restart()
	p.configure(config)
	if did := strings.Join(p.kernel.did[before:], ", "); strings.Contains(did, "bind") || strings.Contains(did, "mount") {
		t.Errorf("a restarted agent did %q again", did)
	}
}

// What a part of an image volume names has to be in the image. An empty directory there would pass for its files.
func TestBindOfAnImageWithoutThePart(t *testing.T) {
	p := newPod(t)
	at := func(name string) string { return filepath.ToSlash(filepath.Join(p.root, name)) }
	const model = agentv1.VolumesDir + "/model"
	if err := os.MkdirAll(at(model+"/there"), 0o755); err != nil {
		t.Fatal(err)
	}
	p.kernel.mounted[at(model)] = "disk"
	config := configOf("source", sourceUID, "a", 1)
	config.Version = agentv1.ConfigVersionImages
	config.Binds = []agentv1.ConfigBind{
		{Path: "/a", From: model, SubPath: "there", Disk: true, Image: true, ReadOnly: true},
		{Path: "/b", From: model, SubPath: "not", Disk: true, Image: true, ReadOnly: true},
	}
	p.configure(config)
	if got := p.status().GetNotReady(); !strings.Contains(got, "the volume at /b") {
		t.Errorf("the pod is not ready for %q", got)
	}
	if got := p.kernel.mounted[at("/a")]; got != at(model+"/there")+" to read" {
		t.Errorf("the part that is there is mounted as %q", got)
	}
	if _, err := os.Stat(at(model + "/not")); err == nil {
		t.Error("it was made")
	}
}

// A volume of files can only be read at its place, so what is mounted in it gets its place in the volume itself.
func TestBindsInAVolumeOfFiles(t *testing.T) {
	p := newPod(t)
	at := func(name string) string { return filepath.ToSlash(filepath.Join(p.root, name)) }
	const files, inner, cache = agentv1.FilesDir + "/main/a", agentv1.FilesDir + "/main/b", agentv1.VolumesDir + "/cache"
	if err := errors.Join(os.MkdirAll(at(files), 0o755), os.MkdirAll(at(inner), 0o755), os.WriteFile(at(inner+"/file"), nil, 0o644)); err != nil {
		t.Fatal(err)
	}
	config := configOf("source", sourceUID, "a", 1)
	config.Version = agentv1.ConfigVersionBinds
	config.EmptyDirs = []agentv1.ConfigEmptyDir{{Path: cache}}
	config.Binds = []agentv1.ConfigBind{
		{Path: "/etc/app/cache/x", From: cache}, {Path: "/etc/app/one", From: inner, SubPath: "file", ReadOnly: true}, {Path: "/etc/app", From: files, ReadOnly: true},
	}
	p.configure(config)
	if got := p.status().GetNotReady(); got != "" {
		t.Errorf("not ready: %s", got)
	}
	if did := strings.Join(p.kernel.did, ", "); !strings.Contains(did, "bind app, bind x, bind one") {
		t.Errorf("did %q", did)
	}
	if dir, err := os.Stat(at(files + "/cache/x")); err != nil || !dir.IsDir() {
		t.Errorf("there is no place for the directory: %v", err)
	}
	if file, err := os.Stat(at(files + "/one")); err != nil || file.IsDir() {
		t.Errorf("there is no place for the file: %v", err)
	}
	if _, err := os.Stat(at("/etc/app/one")); err == nil {
		t.Error("the place was made where it could only be read")
	}
}

// Init mounts memory at /tmp and /run by itself. A volume at /tmp goes over it, once, and what is at /run stays.
func TestEmptyDirsOverInitsMounts(t *testing.T) {
	p := newPod(t)
	at := func(name string) string { return filepath.ToSlash(filepath.Join(p.root, name)) }
	for _, path := range []string{"/tmp", "/run"} {
		p.kernel.mounted[at(path)] = "init"
	}
	config := configOf("source", sourceUID, "a", 1)
	config.EmptyDirs = []agentv1.ConfigEmptyDir{{Path: "/tmp"}, {Path: "/run", Memory: true}}
	mounts := func() (n int) {
		for _, did := range p.kernel.did {
			if strings.HasPrefix(did, "mount ") {
				n++
			}
		}
		return n
	}
	p.configure(config)
	p.restart()
	p.configure(config)
	if got := p.kernel.mounted; got[at("/tmp")] != at(backingDir+"/0") || got[at("/run")] != "init" || mounts() != 1 {
		t.Errorf("mounted %v in %d mounts", got, mounts())
	}
	p.kernel.boot, p.kernel.mounted = "boot-2", map[string]string{at("/tmp"): "init", at("/run"): "init"}
	p.restart()
	p.configure(config)
	if got := p.kernel.mounted; got[at("/tmp")] != at(backingDir+"/0") {
		t.Errorf("after a reboot: mounted %v", got)
	}
}

// The source is gone, and the cluster gave its address to the fork.
func TestForkWithTheAddressOfItsSource(t *testing.T) {
	p := newPod(t)
	p.kernel.nft = noFib
	forkOf(t, p)
	p.kernel.address = "10.64.0.10"
	p.hook(initpb.Hook_HOOK_AFTER_START_FROM_POINT)
	p.configure(configOf("fork", forkUID, "b", 2))
	to := identityOf("fork", forkUID, "b", 2)
	_, err := p.Reidentify(t.Context(), to)
	wantCode(t, err, codes.Unavailable) // no one said whether the address is still to change
	to.Address = "10.64.0.33"
	_, err = p.Reidentify(t.Context(), to)
	wantCode(t, err, codes.Unavailable) // it is
	to.Address = "10.64.0.10"
	answer, err := p.Reidentify(t.Context(), to)
	if err != nil || answer.Address != "10.64.0.10" || answer.SocketsDestroyed != 2 {
		t.Fatalf("got %v, %v", answer, err)
	}
	if slices.Contains(p.kernel.did, "silence") {
		t.Error("the fork's own address is silenced")
	}
}

// An old address that was silenced and is the machine's again must be let through.
func TestSilenceIsLifted(t *testing.T) {
	p := newPod(t)
	p.kernel.nft = noFib
	forkOf(t, p)
	become := func(name, uid, token string, generation uint64) {
		t.Helper()
		p.hook(initpb.Hook_HOOK_AFTER_START_FROM_POINT)
		p.configure(configOf(name, uid, token, generation))
		to := identityOf(name, uid, token, generation)
		to.Address = p.kernel.address
		if _, err := p.Reidentify(t.Context(), to); err != nil {
			t.Fatal(err)
		}
	}
	become("fork", forkUID, "b", 2)
	p.hook(initpb.Hook_HOOK_BEFORE_CAPTURE)
	p.machine, p.kernel.address = "mch_3", "10.64.0.10"
	become("third", sourceUID, "c", 3)
	last := p.kernel.scripts[len(p.kernel.scripts)-1]
	if strings.Contains(last, "saddr 10.64.0.10 ") || !strings.Contains(last, "saddr 10.64.0.33 drop") {
		t.Errorf("the last script:\n%s", last)
	}
}

// Init may tell a fork its source's configuration before the hook, and the agent may be a new one.
func TestForkBeforeItsHook(t *testing.T) {
	for _, c := range []struct{ name, machine, address string }{
		{"another machine", "mch_2", "10.64.0.10"},
		{"another address", "", "10.64.0.33"},
	} {
		t.Run(c.name, func(t *testing.T) {
			p := fork(t)
			p.machine, p.kernel.address = c.machine, c.address
			p.restart()
			p.configure(configOf("source", sourceUID, "a", 1))
			if p.status().Reidentified {
				t.Fatal("took the source's identity")
			}
			if slices.Contains(p.kernel.did, "hostname source") {
				t.Error("took the source's name")
			}
			p.hook(initpb.Hook_HOOK_AFTER_START_FROM_POINT)
			p.kernel.address = "10.64.0.33"
			p.configure(configOf("fork", forkUID, "b", 2))
			answer, err := p.Reidentify(t.Context(), identityOf("fork", forkUID, "b", 2))
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Contains(p.kernel.did, "destroy 10.64.0.10") {
				t.Errorf("the source's address was forgotten: %v, did %q", answer, p.kernel.did)
			}
		})
	}
}

// virtax 0.1.21 has the hook come first, and 0.1.22 the configuration with the new machine's id. Either way the
// source's identity is given up once, and nothing is told as if it were wrong.
func TestForkIsToldInEitherOrder(t *testing.T) {
	const old, now = "10.64.0.10", "10.64.0.33"
	hook := func(p *pod) { p.hook(initpb.Hook_HOOK_AFTER_START_FROM_POINT) }
	configured := func(p *pod) { p.configure(configOf("source", sourceUID, "a", 1)) }
	moved := func(p *pod) { p.kernel.address = now }
	restarted := func(p *pod) { p.restart() }
	for _, c := range []struct {
		name    string
		address string // at first
		steps   []func(*pod)
	}{
		{"0.1.21: the hook alone", now, []func(*pod){hook}},
		{"0.1.21: the hook, then the configuration", now, []func(*pod){hook, configured}},
		{"0.1.22: the configuration, then the hook", now, []func(*pod){configured, hook}},
		{"0.1.22: the address changes in between", old, []func(*pod){configured, moved, hook}},
		{"0.1.22: the agent ends in between", now, []func(*pod){configured, restarted, configured, hook}},
	} {
		t.Run(c.name, func(t *testing.T) {
			p := fork(t)
			var log strings.Builder
			p.Server.log = slog.New(slog.NewTextHandler(&log, nil))
			p.kernel.address = c.address
			var id string
			for i, step := range c.steps {
				step(p)
				p.Server.log = slog.New(slog.NewTextHandler(&log, nil))
				if p.status().Reidentified {
					t.Fatalf("it has the source's identity after step %d", i+1)
				}
				if got := p.file("/etc/machine-id"); i == 0 {
					id = got
				} else if got != id {
					t.Errorf("step %d gave it another machine-id", i+1)
				}
			}
			did := slices.DeleteFunc(slices.Clone(p.kernel.did), func(what string) bool { return what == "services" }) // of the new agent
			if want := []string{"destroy " + old, "forget"}; !slices.Equal(did, want) {
				t.Errorf("did %q, want %q", did, want)
			}
			if strings.Contains(log.String(), "WARN") {
				t.Errorf("the log has warnings:\n%s", &log)
			}
			p.configure(configOf("fork", forkUID, "b", 2))
			if _, err := p.Reidentify(t.Context(), identityOf("fork", forkUID, "b", 2)); err != nil {
				t.Fatal(err)
			}

			// Nor is a fork of the fork taken for the machine that was told already.
			p.hook(initpb.Hook_HOOK_BEFORE_CAPTURE)
			p.machine, p.kernel.address = "mch_3", "10.64.0.34"
			if strings.HasPrefix(c.name, "0.1.22") {
				p.configure(configOf("fork", forkUID, "b", 2))
			}
			hook(p)
			if p.status().Reidentified || !slices.Contains(p.kernel.did, "destroy "+now) {
				t.Errorf("a fork of the fork has its identity: did %q", p.kernel.did)
			}
		})
	}
}

// The hook that comes after the configuration can come late. It must not cut off the on-fork command of the same
// machine, but does so in one that was captured meanwhile.
func TestHookDuringOnFork(t *testing.T) {
	for _, c := range []struct {
		name, machine string
		want          codes.Code
	}{{"of the same machine", "mch_2", codes.OK}, {"of a machine that was captured from it", "mch_3", codes.Aborted}} {
		t.Run(c.name, func(t *testing.T) {
			p := fork(t)
			p.configure(configOf("source", sourceUID, "a", 1))
			p.configure(configOf("fork", forkUID, "b", 2))
			to := identityOf("fork", forkUID, "b", 2)
			to.OnFork = "slow"
			p.kernel.shell = func() (string, int, error) {
				if p.machine = c.machine; c.machine != "mch_2" {
					p.configure(configOf("fork", forkUID, "b", 2))
				}
				p.hook(initpb.Hook_HOOK_AFTER_START_FROM_POINT)
				return "", 0, nil
			}
			_, err := p.Reidentify(t.Context(), to)
			wantCode(t, err, c.want)
			if got := p.status().Reidentified; got != (c.want == codes.OK) {
				t.Errorf("it has an identity: %v", got)
			}
		})
	}
}

// A fork that is rebooted before it has its own configuration has nothing in memory, and its source's disk.
func TestForkRebootedWithItsSourcesConfiguration(t *testing.T) {
	p := fork(t)
	p.kernel.boot, p.kernel.hostname = "boot-2", ""
	p.restart()
	p.configure(configOf("source", sourceUID, "a", 1))
	if p.status().Reidentified || p.kernel.hostname != "" || p.isReady() || !Held(p.root, "boot-2") {
		t.Errorf("took the source's identity: %v", p.status())
	}
	p.configure(configOf("fork", forkUID, "b", 2))
	if _, err := p.ApplyServices(t.Context(), table(4, "b", "10.64.0.9")); err != nil {
		t.Fatal(err)
	}
	if p.isReady() {
		t.Error("the main command starts with no identity")
	}
	if _, err := p.Reidentify(t.Context(), identityOf("fork", forkUID, "b", 2)); err != nil {
		t.Fatal(err)
	}
	if !p.isReady() || Held(p.root, "boot-2") {
		t.Error("the main command is still held back")
	}
	// The same machine again, in a boot of its own.
	p.kernel.boot = "boot-3"
	p.restart()
	p.configure(configOf("fork", forkUID, "b", 2))
	if !p.status().Reidentified {
		t.Error("a machine does not know its own disk")
	}
}

func TestLateHook(t *testing.T) {
	p := fork(t)
	p.configure(configOf("fork", forkUID, "b", 2))
	if _, err := p.Reidentify(t.Context(), identityOf("fork", forkUID, "b", 2)); err != nil {
		t.Fatal(err)
	}
	p.hook(initpb.Hook_HOOK_AFTER_START_FROM_POINT)
	if !p.status().Reidentified {
		t.Error("a hook that came late took the fork's identity away")
	}
	// A fork of the fork is told by the same hook, also when it still has the address.
	p.hook(initpb.Hook_HOOK_BEFORE_CAPTURE)
	p.hook(initpb.Hook_HOOK_AFTER_START_FROM_POINT)
	if p.status().Reidentified {
		t.Error("a fork of the fork has its identity")
	}
}

func TestOldConfiguration(t *testing.T) {
	p := newPod(t)
	p.configure(configOf("fork", forkUID, "b", 2))
	text, _ := json.Marshal(configOf("source", sourceUID, "a", 1))
	_, err := p.Configure(t.Context(), &initpb.ConfigureRequest{Config: string(text)})
	wantCode(t, err, codes.FailedPrecondition)
	if _, err := p.ApplyServices(t.Context(), table(4, "b", "10.64.0.9")); err != nil {
		t.Errorf("the old configuration was taken: %v", err)
	}
}

// Init may set the machine's own host name again when it wakes.
func TestWake(t *testing.T) {
	p := newPod(t)
	p.configure(configOf("source", sourceUID, "a", 1))
	p.hook(initpb.Hook_HOOK_BEFORE_CAPTURE)
	p.kernel.hostname, p.kernel.address = "mch-1", "10.64.0.44"
	p.hook(initpb.Hook_HOOK_AFTER_WAKE)
	if hosts := p.file("/etc/hosts"); p.kernel.hostname != "source" || !strings.Contains(hosts, "10.64.0.44\tsource\n") {
		t.Errorf("host name %q, hosts:\n%s", p.kernel.hostname, hosts)
	}
}

func TestVolumeThatFails(t *testing.T) {
	p := newPod(t)
	p.kernel.mount = errors.New("no memory")
	config := configOf("source", sourceUID, "a", 1)
	config.EmptyDirs = []agentv1.ConfigEmptyDir{{Path: "/a/b", Memory: true}, {Path: "/a", Memory: true}}
	p.configure(config)
	if _, err := p.ApplyServices(t.Context(), table(4, "a", "10.64.0.9")); err != nil {
		t.Fatal(err)
	}
	if got := p.status(); p.isReady() || !Held(p.root, "boot-1") || !strings.Contains(got.NotReady, "no memory") {
		t.Errorf("the pod runs without its volume: %v", got)
	}
	probe, err := p.Probe(t.Context(), &agentv1.ProbeRequest{Kind: &agentv1.ProbeRequest_Tcp{Tcp: &agentv1.TCPSocket{Port: 1}}})
	if err != nil || probe.Success || !strings.Contains(probe.Message, "no memory") {
		t.Errorf("probe: %v, %v", probe, err)
	}
	p.kernel.mu.Lock()
	p.kernel.mount = nil
	p.kernel.mu.Unlock()
	for end := time.Now().Add(5 * time.Second); !p.isReady(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("the volumes were not tried again")
		}
	}
	if got := p.status(); got.NotReady != "" || Held(p.root, "boot-1") {
		t.Errorf("still held back: %v", got)
	}
	// The volume inside the other one goes on top of it.
	p.kernel.mu.Lock()
	defer p.kernel.mu.Unlock()
	if a, b := slices.Index(p.kernel.did, "mount a"), slices.Index(p.kernel.did, "mount b"); a < 0 || b < a {
		t.Errorf("did %q", p.kernel.did)
	}
}

// Nothing waits for an nft that hangs but the call that it is for.
func TestSlowNFT(t *testing.T) {
	p := newPod(t)
	config := configOf("source", sourceUID, "a", 1)
	p.configure(config)
	if _, err := p.ApplyServices(t.Context(), table(4, "a", "10.64.0.9")); err != nil {
		t.Fatal(err)
	}
	p.restart()
	for name, call := range map[string]func(){
		"the table of the agent before": func() { p.configure(config) },
		"the guard":                     func() { p.hook(initpb.Hook_HOOK_BEFORE_CAPTURE) },
	} {
		began, end, done := make(chan bool), make(chan bool), make(chan bool)
		p.kernel.nft = func(string) error { began <- true; <-end; return nil }
		go func() { call(); close(done) }()
		<-began
		free := make(chan bool)
		go func() {
			p.status()
			_, _ = p.Probe(t.Context(), &agentv1.ProbeRequest{TimeoutMs: 1, Kind: &agentv1.ProbeRequest_Tcp{Tcp: &agentv1.TCPSocket{Host: "127.0.0.1", Port: 1}}})
			p.hook(initpb.Hook_HOOK_AFTER_WAKE)
			close(free)
		}()
		select {
		case <-free:
		case <-time.After(5 * time.Second):
			t.Errorf("%s holds up the others", name)
		}
		close(end)
		<-done
	}
}
