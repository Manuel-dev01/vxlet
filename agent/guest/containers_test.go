package guest

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	initpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/init"
)

// crewKernel runs containers without a process, and keeps a list of what it was told to do.
type crewKernel struct {
	root string
	boot func() string

	guard    *sync.Mutex
	ending   *sync.Mutex // held while a run ends
	did      []string
	running  map[string]chan struct{} // closed when the run is over
	ends     map[string][]int32       // how the next runs end by themselves; those after them go on
	deaf     map[string]bool          // containers that take no notice of their stop signal
	unready  map[string]error
	code     map[string]int32 // how containers end that take their stop signal well
	left     string           // of the main command
	lockless error
}

func (k *crewKernel) locked(do func()) {
	k.guard.Lock()
	defer k.guard.Unlock()
	do()
}

func (k *crewKernel) events() (did []string) {
	k.locked(func() { did = slices.Clone(k.did) })
	return did
}

func (k *crewKernel) MakeCgroups() error { return k.lockless }
func (k *crewKernel) LimitContainer(name string, memory, cpu int64) error {
	return nil
}
func (k *crewKernel) PrepareContainer(c agentv1.ConfigContainer) (err error) {
	k.locked(func() { err = k.unready[c.Name] })
	return err
}
func (k *crewKernel) ContainerUse(name string) (ContainerUse, error) {
	return ContainerUse{CPUNanoseconds: 5, WorkingSet: 6, Memory: 7, RSS: 8}, nil
}

func (k *crewKernel) StartShim(_ context.Context, name string) error {
	code, ends, over := int32(0), false, make(chan struct{})
	k.locked(func() {
		if k.running[name] != nil {
			k.did = append(k.did, name+" RUNS TWICE")
		}
		k.running[name] = over
		if ends = len(k.ends[name]) > 0; ends {
			code, k.ends[name] = k.ends[name][0], k.ends[name][1:]
		}
	})
	runs := ReadContainerRuns(k.root, k.boot(), name)
	runs.Begin(time.Now())
	err := runs.KeepContainer(k.root, name)
	k.locked(func() { k.did = append(k.did, "start "+name) }) // a test that sees it can end the run
	if ends {
		k.end(name, code, 0)
	}
	return err
}

func (k *crewKernel) AwaitShim(ctx context.Context, name string) error {
	var over chan struct{}
	k.locked(func() { over = k.running[name] })
	if over != nil {
		select {
		case <-over:
		case <-ctx.Done():
		}
	}
	return ctx.Err()
}

// end ends a run. The main command's shim holds the machine when the pod ends.
func (k *crewKernel) end(name string, code, signal int32) {
	k.ending.Lock()
	defer k.ending.Unlock()
	var over chan struct{}
	k.locked(func() { over = k.running[name] })
	if name == "" {
		runs := ReadRuns(k.root, k.boot())
		runs.End(time.Now(), code, signal, "")
		runs.Held = Ending(k.root, k.boot())
		k.locked(func() { runs.Left = k.left })
		_ = runs.Keep(k.root)
		return
	}
	if over == nil {
		return
	}
	runs := ReadContainerRuns(k.root, k.boot(), name)
	runs.End(time.Now(), code, signal, "")
	_ = runs.KeepContainer(k.root, name)
	k.locked(func() { delete(k.running, name) }) // only once it is written down, as a shim ends
	close(over)
}

func (k *crewKernel) SignalContainer(name, signal string) error {
	deaf, code, well := false, int32(0), false
	k.locked(func() {
		k.did = append(k.did, strings.TrimSpace("signal "+name+" "+signal))
		deaf = k.deaf[name]
		code, well = k.code[name]
	})
	if well {
		k.end(name, code, 0)
	} else if !deaf {
		k.end(name, 143, 15)
	}
	return nil
}

func (k *crewKernel) KillContainer(name string) error {
	k.locked(func() { k.did = append(k.did, "kill "+name) })
	k.end(name, 137, 9)
	return nil
}

func newCrewKernel(p *pod) crewKernel {
	return crewKernel{
		root: p.root, boot: func() string { return p.kernel.boot }, guard: &sync.Mutex{}, ending: &sync.Mutex{},
		running: map[string]chan struct{}{}, ends: map[string][]int32{}, deaf: map[string]bool{}, unready: map[string]error{},
	}
}

func containersConfig(all ...agentv1.ConfigContainer) agentv1.Config {
	config := configOf("source", sourceUID, "a", 1)
	config.Version, config.Cluster.ServiceCIDR = agentv1.ConfigVersionContainers, ""
	for i := range all {
		all[i].Command = []string{"run"}
	}
	config.Containers = all
	return config
}

func (p *pod) until(what string, is func() bool) {
	p.t.Helper()
	for end := time.Now().Add(15 * time.Second); !is(); time.Sleep(2 * time.Millisecond) {
		if time.Now().After(end) {
			p.t.Fatalf("not %s: did %q, status %v", what, p.kernel.events(), p.status())
		}
	}
}

func (p *pod) starts(name string) (n int) {
	for _, one := range p.kernel.events() {
		if one == "start "+name {
			n++
		}
	}
	return n
}

func (p *pod) container(name string) *agentv1.Container {
	for _, one := range p.status().GetContainers() {
		if one.GetName() == name {
			return one
		}
	}
	p.t.Fatalf("no container %s", name)
	return nil
}

func (p *pod) held(names ...string) func() bool {
	return func() bool {
		return !slices.ContainsFunc(names, func(name string) bool { return !p.container(name).GetHeld() })
	}
}

func (p *pod) mainRuns() {
	p.t.Helper()
	runs := ReadRuns(p.root, p.kernel.boot)
	runs.Begin(time.Now())
	if err := runs.Keep(p.root); err != nil {
		p.t.Fatal(err)
	}
}

const (
	initKind, sidecar, app = agentv1.KindInit, agentv1.KindSidecar, agentv1.KindApp
	still                  = 50 * time.Millisecond // long enough to see that nothing happens
)

// The order of Kubernetes: each init container ends well before the next one starts, a sidecar is up before what
// follows it, and the main command and the others start together after them.
func TestContainersStartInOrder(t *testing.T) {
	p := newPod(t)
	p.kernel.ends["first"] = []int32{3, 0} // it fails once
	p.kernel.ends["last"] = nil
	p.configure(containersConfig(
		agentv1.ConfigContainer{Name: "first", Kind: initKind},
		agentv1.ConfigContainer{Name: "proxy", Kind: sidecar, AwaitsStart: true},
		agentv1.ConfigContainer{Name: "logs", Kind: sidecar},
		agentv1.ConfigContainer{Name: "last", Kind: initKind},
		agentv1.ConfigContainer{Name: "web", Kind: app},
	))
	p.until("at the sidecar", func() bool { return p.starts("proxy") == 1 })
	time.Sleep(still)
	if did := p.kernel.events(); !slices.Equal(did, []string{"start first", "start first", "start proxy"}) {
		t.Errorf("before the sidecar is up: %q", did)
	}
	if got := p.status(); !strings.Contains(got.GetNotReady(), "proxy") || len(got.GetContainers()) != 5 || !p.container("first").GetHeld() || p.container("first").GetRestarts() != 1 {
		t.Errorf("status %v", got)
	}
	if !Held(p.root, "boot-1") || p.isReady() {
		t.Error("the main command is not held back")
	}
	if _, err := p.Started(t.Context(), &agentv1.ContainerRequest{Token: "a", Name: "proxy"}); err != nil {
		t.Fatal(err)
	}
	p.until("at the last init container", func() bool { return p.starts("last") == 1 })
	time.Sleep(still)
	if p.starts("logs") != 1 || p.starts("web") != 0 || p.isReady() || !strings.Contains(p.status().GetNotReady(), "last") {
		t.Errorf("did %q, status %v", p.kernel.events(), p.status())
	}
	p.kernel.end("last", 0, 0)
	p.until("at the app", func() bool { return p.starts("web") == 1 && p.isReady() })
	if Held(p.root, "boot-1") || p.status().GetNotReady() != "" {
		t.Errorf("the main command is still held back: %v", p.status())
	}

	// A sidecar is started again however it ended, and so is an app whose restart is always.
	p.kernel.end("proxy", 0, 0)
	p.kernel.end("web", 0, 0)
	p.until("started again", func() bool { return p.starts("proxy") == 2 && p.starts("web") == 2 })
}

// A pod with an init container that failed for good starts nothing more, also with another agent.
func TestInitContainerThatFails(t *testing.T) {
	p := newPod(t)
	config := containersConfig(
		agentv1.ConfigContainer{Name: "proxy", Kind: sidecar},
		agentv1.ConfigContainer{Name: "bad", Kind: initKind, Restart: agentv1.RestartNever},
		agentv1.ConfigContainer{Name: "next", Kind: initKind},
		agentv1.ConfigContainer{Name: "web", Kind: app},
	)
	p.kernel.ends["bad"] = []int32{7}
	p.configure(config)
	check := func(when string) {
		t.Helper()
		p.until("held "+when, p.held("proxy", "bad", "next", "web"))
		time.Sleep(still)
		if did := p.kernel.events(); !slices.Equal(did, []string{"start proxy", "start bad", "signal proxy"}) {
			t.Errorf("%s: did %q", when, did)
		}
		if got := p.status(); !strings.Contains(got.GetNotReady(), "bad failed") || p.isReady() || !Held(p.root, "boot-1") {
			t.Errorf("%s: %v", when, got)
		}
		if got := p.container("next"); len(got.GetRuns()) != 0 {
			t.Errorf("%s: %v", when, got)
		}
	}
	check("at first")
	p.restart()
	p.configure(config)
	check("with another agent")
}

// What runs goes on when the agent is another one, and what is done is not done again.
func TestAgentRestartsAmongContainers(t *testing.T) {
	p := newPod(t)
	config := containersConfig(
		agentv1.ConfigContainer{Name: "proxy", Kind: sidecar, AwaitsStart: true},
		agentv1.ConfigContainer{Name: "first", Kind: initKind},
		agentv1.ConfigContainer{Name: "last", Kind: initKind},
		agentv1.ConfigContainer{Name: "web", Kind: app},
	)
	again := func() {
		p.restart()
		p.configure(config)
		time.Sleep(still)
	}
	p.configure(config)
	p.until("at the sidecar", func() bool { return p.starts("proxy") == 1 })
	again()
	if _, err := p.Started(t.Context(), &agentv1.ContainerRequest{Token: "a", Name: "proxy"}); err != nil {
		t.Fatal(err)
	}
	p.until("at the first", func() bool { return p.starts("first") == 1 })
	again() // it still knows that the sidecar is up
	p.kernel.end("first", 0, 0)
	p.until("at the last", func() bool { return p.starts("last") == 1 })
	p.halt()
	p.kernel.end("last", 0, 0) // no agent sees it
	again()
	p.until("at the app", func() bool { return p.starts("web") == 1 && p.isReady() })
	again()
	want := []string{"start proxy", "start first", "start last", "start web"}
	if did := p.kernel.events(); !slices.Equal(did, want) {
		t.Errorf("did %q, want %q", did, want)
	}

	// A container that ended while there was no agent is started again by the next one.
	p.halt()
	p.kernel.end("web", 1, 0)
	again()
	p.until("started again", func() bool { return p.starts("web") == 2 })

	// After a reboot all of it runs once more.
	p.halt()
	p.kernel.locked(func() { clear(p.kernel.running); p.kernel.crewKernel.did = nil })
	p.kernel.boot = "boot-2"
	again()
	p.until("at the sidecar", func() bool { return p.starts("proxy") == 1 })
	if did := p.kernel.events(); !slices.Equal(did, []string{"start proxy"}) || p.isReady() || p.container("first").GetRuns() != nil {
		t.Errorf("after a reboot it did %q", did)
	}
}

// A shim that was killed cannot say how the run ended.
func TestShimThatWasKilled(t *testing.T) {
	p := newPod(t)
	p.configure(containersConfig(agentv1.ConfigContainer{Name: "web", Kind: app}))
	p.until("started", func() bool { return p.starts("web") == 1 })
	p.kernel.locked(func() { close(p.kernel.running["web"]); delete(p.kernel.running, "web") })
	p.until("started again", func() bool { return p.starts("web") == 2 })
	if run := p.container("web").GetRuns()[0]; run.GetExitCode() != 137 || run.GetEndedUnixMs() == 0 || run.GetMessage() == "" || !slices.Contains(p.kernel.events(), "kill web") {
		t.Errorf("run %v, did %q", run, p.kernel.events())
	}
}

func TestContainerThatIsNotReady(t *testing.T) {
	p := newPod(t)
	p.kernel.unready["web"] = errors.New("its disk is not mounted")
	config := containersConfig(agentv1.ConfigContainer{Name: "web", Kind: app, SecretEnv: map[string]string{"KEY": "/secret"}})
	p.configure(config)
	p.until("told of the secret", func() bool { return strings.Contains(p.container("web").GetProblem(), "KEY") })
	if err := os.WriteFile(filepath.Join(p.root, "secret"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	p.until("told of the disk", func() bool { return strings.Contains(p.container("web").GetProblem(), "its disk") })
	if p.starts("web") > 0 {
		t.Error("it was started")
	}
	p.kernel.locked(func() { clear(p.kernel.unready) })
	p.until("started", func() bool { return p.starts("web") == 1 })
	p.until("without a problem", func() bool { return p.container("web").GetProblem() == "" })
}

// Without cgroups they run all the same.
func TestContainersWithoutCgroups(t *testing.T) {
	p := newPod(t)
	p.kernel.lockless = errors.New("no such device")
	p.configure(containersConfig(agentv1.ConfigContainer{Name: "web", Kind: app}))
	p.until("started", func() bool { return p.starts("web") == 1 })
	if got := p.status().GetWarnings(); !slices.Contains(got, "the containers run without limits") {
		t.Errorf("warnings %q", got)
	}
}

func TestEnd(t *testing.T) {
	p := newPod(t)
	config := containersConfig(
		agentv1.ConfigContainer{Name: "one", Kind: sidecar},
		agentv1.ConfigContainer{Name: "two", Kind: sidecar, StopSignal: "SIGQUIT"},
		agentv1.ConfigContainer{Name: "web", Kind: app},
		agentv1.ConfigContainer{Name: "job", Kind: app, Restart: agentv1.RestartOnFailure},
	)
	config.Main = &agentv1.ConfigContainer{Name: "main", StopSignal: "SIGINT"}
	p.kernel.ends["job"] = []int32{0}
	p.kernel.deaf["web"] = true
	p.configure(config)
	p.until("started", func() bool { return p.starts("web") == 1 && p.starts("job") == 1 })
	p.mainRuns()
	if _, err := p.End(t.Context(), &agentv1.EndRequest{Token: "b"}); err == nil {
		t.Error("ended with a token that is not its own")
	}

	first := make(chan *agentv1.EndAnswer, 1)
	go func() {
		answer, _ := p.End(t.Context(), &agentv1.EndRequest{Token: "a", GraceMs: 60_000})
		first <- answer
	}()
	p.until("ending", func() bool { return p.status().GetMainHeld() })
	time.Sleep(still)
	if slices.Contains(p.kernel.events(), "signal two SIGQUIT") {
		t.Error("the sidecars do not wait for the others")
	}
	// Called again with a shorter grace, it does not begin anew but ends sooner.
	answer, err := p.End(t.Context(), &agentv1.EndRequest{Token: "a", GraceMs: 1})
	if err != nil || !slices.Equal(answer.GetKilled(), []string{"web"}) {
		t.Errorf("answer %v, %v", answer, err)
	}
	if answer := <-first; !slices.Equal(answer.GetKilled(), []string{"web"}) {
		t.Errorf("the first call: %v", answer)
	}
	did := p.kernel.events()
	at := func(what string) int { return slices.Index(did, what) }
	if at("signal  SIGINT") < 0 || at("signal web") < 0 || at("kill web") < at("signal web") || at("signal two SIGQUIT") < at("kill web") || at("signal one") < at("signal two SIGQUIT") {
		t.Errorf("did %q", did)
	}
	if !p.held("one", "two", "web", "job")() {
		t.Errorf("status %v", p.status())
	}

	// Another agent starts nothing, and an End that is asked for again answers at once.
	p.restart()
	p.configure(config)
	if _, err := p.End(t.Context(), &agentv1.EndRequest{Token: "a", GraceMs: 1000}); err != nil {
		t.Error(err)
	}
	time.Sleep(still)
	if now := p.kernel.events(); len(now) != len(did) {
		t.Errorf("did %q again", now[len(did):])
	}
}

// End when an agent that began it was killed, and one container still runs.
func TestEndGoesOnWithAnotherAgent(t *testing.T) {
	p := newPod(t)
	config := containersConfig(agentv1.ConfigContainer{Name: "proxy", Kind: sidecar}, agentv1.ConfigContainer{Name: "web", Kind: app})
	p.kernel.deaf["web"] = true
	p.configure(config)
	p.until("started", func() bool { return p.starts("web") == 1 })
	go func() { _, _ = p.End(t.Context(), &agentv1.EndRequest{Token: "a", GraceMs: 60_000}) }()
	p.until("told", func() bool { return slices.Contains(p.kernel.events(), "signal web") })
	p.restart()
	p.configure(config)
	if answer, err := p.End(t.Context(), &agentv1.EndRequest{Token: "a", GraceMs: 1}); err != nil || !slices.Equal(answer.GetKilled(), []string{"web"}) {
		t.Errorf("%v, %v", answer, err)
	}
	if p.starts("web") != 1 || p.starts("proxy") != 1 || !p.held("web", "proxy")() {
		t.Errorf("did %q", p.kernel.events())
	}
}

// The pod ends while its init containers are at work.
func TestEndDuringTheInitContainers(t *testing.T) {
	p := newPod(t)
	p.configure(containersConfig(agentv1.ConfigContainer{Name: "first", Kind: initKind}, agentv1.ConfigContainer{Name: "web", Kind: app}))
	p.until("started", func() bool { return p.starts("first") == 1 })
	if _, err := p.End(t.Context(), &agentv1.EndRequest{Token: "a", GraceMs: 60_000}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(still)
	if did := p.kernel.events(); !slices.Equal(did, []string{"start first", "signal first"}) || p.isReady() {
		t.Errorf("did %q", did)
	}
}

func TestKill(t *testing.T) {
	p := newPod(t)
	kill := func(name string, grace uint32) error {
		_, err := p.Kill(t.Context(), &agentv1.KillRequest{Token: "a", Name: name, GraceMs: grace})
		return err
	}
	config := containersConfig(agentv1.ConfigContainer{Name: "web", Kind: app}, agentv1.ConfigContainer{Name: "job", Kind: app, Restart: agentv1.RestartNever})
	p.configure(config)
	p.until("started", func() bool { return p.starts("web") == 1 && p.starts("job") == 1 })
	p.kernel.locked(func() { p.kernel.deaf["web"] = true })
	if err := kill("web", 30); err != nil {
		t.Fatal(err)
	}
	if run := p.container("web").GetRuns()[0]; run.GetExitCode() != 137 || run.GetEndedUnixMs() == 0 {
		t.Errorf("answered before the run had ended: %v", run)
	}
	p.until("started again", func() bool { return p.starts("web") == 2 })
	if err := kill("job", 60_000); err != nil {
		t.Fatal(err)
	}
	p.until("held", p.held("job"))
	if err := kill("job", 60_000); err != nil {
		t.Errorf("a container that has ended: %v", err)
	}
	if p.starts("job") != 1 {
		t.Error("a container that is not to be started again was")
	}
	wantCode(t, kill("none", 1), codes.NotFound)
	_, err := p.Kill(t.Context(), &agentv1.KillRequest{Token: "b", Name: "web"})
	wantCode(t, err, codes.PermissionDenied)

	// The main one: without a name, and by its name when the configuration has it. Its shim is not told that the pod
	// ends, so it does as when the command ends by itself.
	p.mainRuns()
	if err := kill("", 60_000); err != nil {
		t.Fatal(err)
	}
	wantCode(t, kill("main", 1), codes.NotFound)
	config.Main = &agentv1.ConfigContainer{Name: "main", StopSignal: "SIGINT"}
	p.configure(config)
	p.mainRuns()
	if err := kill("main", 60_000); err != nil {
		t.Fatal(err)
	}
	if got := p.status(); got.GetMainHeld() || len(got.GetRuns()) != 2 || got.GetRuns()[1].GetExitCode() != 143 {
		t.Errorf("status %v", got)
	}
	if did := p.kernel.events(); !slices.Contains(did, "signal") || !slices.Contains(did, "signal  SIGINT") {
		t.Errorf("did %q", did)
	}
}

// After a probe that failed, a container is started again also when it ends well and its policy is OnFailure.
func TestKillHasItStartedAgain(t *testing.T) {
	p := newPod(t)
	p.configure(containersConfig(agentv1.ConfigContainer{Name: "web", Kind: app, Restart: agentv1.RestartOnFailure},
		agentv1.ConfigContainer{Name: "job", Kind: app, Restart: agentv1.RestartNever}, agentv1.ConfigContainer{Name: "well", Kind: app, Restart: agentv1.RestartOnFailure}))
	p.until("started", func() bool { return p.starts("web") == 1 && p.starts("job") == 1 && p.starts("well") == 1 })
	p.kernel.locked(func() { p.kernel.code = map[string]int32{"web": 0, "job": 0, "well": 0} })
	for name, again := range map[string]bool{"web": true, "job": true, "well": false} {
		if _, err := p.Kill(t.Context(), &agentv1.KillRequest{Token: "a", Name: name, GraceMs: 60_000, Again: again}); err != nil {
			t.Fatal(err)
		}
	}
	p.until("started again", func() bool { return p.starts("web") == 2 })
	p.until("held", p.held("job", "well"))
	if run := p.container("web").GetRuns()[0]; run.GetExitCode() != 0 || p.starts("job") != 1 || p.starts("well") != 1 {
		t.Errorf("%v; did %q", run, p.kernel.events())
	}
	// It goes for that run alone.
	p.kernel.end("web", 0, 0)
	p.until("held", p.held("web"))
}

// The answer says when the main command's run is not over for good.
func TestKillSaysWhatIsLeft(t *testing.T) {
	p := newPod(t)
	p.configure(containersConfig())
	p.mainRuns()
	if got := p.status(); got.GetRestartsInPlace() {
		t.Error("a shim that says nothing of it is taken for one that can start the command again in place")
	}
	runs := p.runs()
	runs.InPlace = true
	if err := runs.Keep(p.root); err != nil {
		t.Fatal(err)
	}
	if !p.status().GetRestartsInPlace() {
		t.Error("the status does not say that it can be started again in place")
	}
	p.kernel.locked(func() { p.kernel.left = "2 processes" })
	run := runs.Last[len(runs.Last)-1]
	for range 2 { // asked again, it says the same
		answer, err := p.Kill(t.Context(), &agentv1.KillRequest{Token: "a", GraceMs: 60_000, Again: true, StartedUnixMs: run.Started})
		if err != nil || answer.GetLeft() != "2 processes" {
			t.Errorf("%v, %v", answer, err)
		}
	}
	if boot := p.kernel.boot; !Again(p.root, boot, "", run) || Again(p.root, boot, "", Run{Started: run.Started + 1}) || Again(p.root, "other", "", run) {
		t.Error("the shim is not told which run is followed by another")
	}
}

func TestStartedRefuses(t *testing.T) {
	p := newPod(t)
	p.kernel.unready["proxy"] = errors.New("no disk")
	p.configure(containersConfig(agentv1.ConfigContainer{Name: "proxy", Kind: sidecar, AwaitsStart: true}))
	for _, c := range []struct {
		token, name string
		want        codes.Code
	}{{"b", "proxy", codes.PermissionDenied}, {"a", "none", codes.NotFound}, {"a", "proxy", codes.FailedPrecondition}} {
		_, err := p.Started(t.Context(), &agentv1.ContainerRequest{Token: c.token, Name: c.name})
		wantCode(t, err, c.want)
	}
}

func TestAwaitRunByDigest(t *testing.T) {
	p := newPod(t)
	p.configure(containersConfig(agentv1.ConfigContainer{Name: "web", Kind: app}))
	p.until("started", func() bool { return len(p.container("web").GetRuns()) == 1 })
	seen := map[string]bool{}
	for _, one := range []struct {
		what string
		do   func()
	}{
		{"a start of the main command", p.mainRuns},
		{"its end", func() { p.kernel.end("", 0, 0) }},
		{"the end and start of a container", func() { p.kernel.end("web", 1, 0) }},
	} {
		known := p.status().GetRunsDigest()
		if known == "" || seen[known] {
			t.Errorf("before %s the digest is %q, as before", one.what, known)
		}
		seen[known] = true
		ctx, cancel := context.WithTimeout(t.Context(), still)
		if answer, err := p.AwaitRun(ctx, &agentv1.AwaitRunRequest{RunsDigest: known}); err == nil {
			t.Errorf("before %s it answered %v", one.what, answer)
		}
		cancel()
		time.AfterFunc(still, one.do)
		if answer, err := p.AwaitRun(t.Context(), &agentv1.AwaitRunRequest{RunsDigest: known}); err != nil || !answer.GetChanged() {
			t.Errorf("%s: %v, %v", one.what, answer, err)
		}
		p.until("quiet", func() bool {
			before := p.status().GetRunsDigest()
			time.Sleep(still)
			return before == p.status().GetRunsDigest()
		})
	}
}

func TestAgain(t *testing.T) {
	for _, c := range []struct {
		kind, restart string
		code          int32
		want          bool
	}{
		{initKind, "", 0, false}, {initKind, "", 1, true}, {initKind, agentv1.RestartAlways, 0, false},
		{initKind, agentv1.RestartOnFailure, 1, true}, {initKind, agentv1.RestartNever, 1, false},
		{sidecar, "", 0, true}, {sidecar, agentv1.RestartNever, 1, true},
		{app, "", 0, true}, {app, agentv1.RestartAlways, 0, true}, {app, agentv1.RestartOnFailure, 0, false},
		{app, agentv1.RestartOnFailure, 1, true}, {app, agentv1.RestartNever, 1, false},
	} {
		if got := again(agentv1.ConfigContainer{Kind: c.kind, Restart: c.restart}, Run{Code: c.code}); got != c.want {
			t.Errorf("%+v: got %v", c, got)
		}
	}
}

// The containers have the files themselves mounted, so a change must go into the same file.
func TestContainersHaveThePodsNames(t *testing.T) {
	p := newPod(t)
	p.configure(containersConfig(agentv1.ConfigContainer{Name: "web", Kind: app}))
	path := filepath.Join(p.root, namesDir, "hosts")
	open, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer open.Close()
	p.kernel.address = "10.64.0.77"
	p.hook(initpb.Hook_HOOK_AFTER_WAKE)
	was, _ := open.Stat()
	now, err := os.Stat(path)
	if err != nil || !os.SameFile(was, now) {
		t.Errorf("it is another file: %v", err)
	}
	if got := p.file(namesDir + "/hosts"); !strings.Contains(got, "10.64.0.77\tsource\n") || got != p.file("/etc/hosts") {
		t.Errorf("hosts:\n%s", got)
	}
	if p.file(namesDir+"/hostname") != "source\n" || !strings.Contains(p.file(namesDir+"/resolv.conf"), "10.43.0.10") {
		t.Error("the other names are not the pod's")
	}
}

// A file that the main container has a volume at is its own, also in a fork. The other containers have the pod's.
func TestOwnFilesOfTheMainContainer(t *testing.T) {
	p := newPod(t)
	files := []string{"/etc/hosts", "/etc/hostname", "/etc/resolv.conf"}
	for _, name := range files {
		if err := put(filepath.Join(p.root, name), []byte("mine\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	config := containersConfig(agentv1.ConfigContainer{Name: "web", Kind: app})
	config.OwnFiles = files
	p.configure(config)
	p.hook(initpb.Hook_HOOK_AFTER_WAKE)
	check := func(hostname string) {
		t.Helper()
		for _, name := range files {
			if got := p.file(name); got != "mine\n" {
				t.Errorf("%s was written over: %q", name, got)
			}
		}
		if p.kernel.hostname != hostname || p.file(namesDir+"/hostname") != hostname+"\n" ||
			!strings.Contains(p.file(namesDir+"/hosts"), "\t"+hostname+"\n") || !strings.Contains(p.file(namesDir+"/resolv.conf"), "10.43.0.10") {
			t.Errorf("the other containers do not have the names of %s", hostname)
		}
	}
	check("source")
	p.hook(initpb.Hook_HOOK_AFTER_START_FROM_POINT)
	p.kernel.address = "10.64.0.78"
	config.Pod = agentv1.ConfigPod{Namespace: "default", Name: "copy", UID: forkUID, Hostname: "copy"}
	config.Generation = 2
	p.configure(config)
	if _, err := p.Reidentify(t.Context(), &agentv1.Identity{
		Token: config.Token, Generation: 2, Namespace: "default", Name: "copy", Uid: forkUID, Hostname: "copy", Address: "10.64.0.78",
	}); err != nil {
		t.Fatal(err)
	}
	check("copy")
}

func TestStatsOfContainers(t *testing.T) {
	p := newPod(t)
	p.configure(containersConfig(agentv1.ConfigContainer{Name: "web", Kind: app}))
	stats, err := p.Stats(t.Context(), nil)
	if err != nil || len(stats.GetContainers()) != 1 {
		t.Fatalf("%v, %v", stats, err)
	}
	if got := stats.GetContainers()[0]; got.GetName() != "web" || got.GetCpuUsageCoreNanoseconds() != 5 || got.GetMemoryWorkingSetBytes() != 6 || got.GetMemoryUsageBytes() != 7 || got.GetMemoryRssBytes() != 8 {
		t.Errorf("got %v", got)
	}
}

// The volumes get the pod's group before anything of the pod runs, once in a boot, however long that takes.
func TestFSGroup(t *testing.T) {
	p := newPod(t)
	group := int64(2000)
	config := containersConfig(agentv1.ConfigContainer{Name: "web", Kind: app, Binds: []agentv1.ConfigBind{{Path: "/d", From: "/disk", Disk: true}, {Path: "/s", From: "/secret"}, {Path: "/i", From: "/image", Disk: true, Image: true}}})
	config.FSGroup, config.FSGroupOnRootMismatch = &group, true
	config.EmptyDirs = []agentv1.ConfigEmptyDir{{Path: "/cache"}}
	config.Binds = []agentv1.ConfigBind{{Path: "/data", From: "/disk", SubPath: "x", Disk: true}, {Path: "/files", From: "/image", Disk: true, Image: true, ReadOnly: true}}
	p.kernel.mounted[filepath.ToSlash(p.root)+"/disk"], p.kernel.mounted[filepath.ToSlash(p.root)+"/image"] = "disk", "disk"
	p.kernel.give = errors.New("no such group")
	gave := func() (did []string) {
		p.kernel.mu.Lock()
		defer p.kernel.mu.Unlock()
		for _, one := range p.kernel.did {
			if strings.HasPrefix(one, "give ") {
				did = append(did, one)
			}
		}
		return did
	}
	p.configure(config)
	p.until("told", func() bool { return strings.Contains(p.status().GetNotReady(), "no such group") })
	if p.isReady() || p.starts("web") > 0 || !Held(p.root, "boot-1") {
		t.Error("it runs with volumes that are not its group's")
	}
	p.kernel.mu.Lock()
	p.kernel.give, p.kernel.did = nil, nil
	p.kernel.mu.Unlock()
	p.until("started", func() bool { return p.isReady() && p.starts("web") == 1 })
	want := []string{"give cache to 2000 true", "give disk to 2000 true"}
	if did := gave(); !slices.Equal(did, want) {
		t.Errorf("did %q", did)
	}
	p.restart()
	p.configure(config)
	time.Sleep(still)
	if did := gave(); !slices.Equal(did, want) || p.status().GetNotReady() != "" {
		t.Errorf("another agent did %q", did)
	}
}

// The shim is told how to run the main command, before it may start.
func TestMainContainer(t *testing.T) {
	p := newPod(t)
	config := containersConfig()
	config.Main = &agentv1.ConfigContainer{Name: "main", User: "web", ReadOnlyRoot: true}
	config.TerminationLog = "/word"
	config.EmptyDirs = []agentv1.ConfigEmptyDir{{Path: "/cache"}}
	if _, known := ReadMain(p.root, "boot-1"); known {
		t.Error("known before the agent has its configuration")
	}
	p.configure(config)
	main, known := ReadMain(p.root, "boot-1")
	if !known || main.Container.User != "web" || !slices.Equal(main.Writable, []string{"/cache", "/word"}) || !p.isReady() {
		t.Errorf("%v, %+v", known, main)
	}
	if _, known := ReadMain(p.root, "boot-2"); known {
		t.Error("known after a reboot")
	}
}

// An ephemeral container starts whatever the others do, runs once, and is not started again by an agent after this one
// nor after a reboot. The main command does not wait for it.
func TestEphemeralContainers(t *testing.T) {
	for _, c := range []struct {
		name   string
		others []agentv1.ConfigContainer
	}{
		{name: "a pod with one container"},
		{"a pod that is at its init container", []agentv1.ConfigContainer{{Name: "init", Kind: initKind}}},
		{"a pod with others", []agentv1.ConfigContainer{{Name: "web", Kind: app}}},
	} {
		t.Run(c.name, func(t *testing.T) {
			p := newPod(t)
			config := containersConfig(c.others...)
			p.configure(config)
			for _, one := range c.others {
				p.until("running", func() bool { return p.starts(one.Name) == 1 })
			}
			ready := p.isReady()
			add := func(name string) {
				config.Ephemeral = append(config.Ephemeral, agentv1.ConfigContainer{Name: name, Kind: agentv1.KindEphemeral, Command: []string{"sh"}, Restart: agentv1.RestartNever})
				p.configure(config)
				p.until("started", func() bool { return p.starts(name) == 1 })
			}
			// As virtax's init makes the place of its disk.
			if err := os.MkdirAll(filepath.Join(p.root, agentv1.ContainerRoot("debug")), 0o755); err != nil {
				t.Fatal(err)
			}
			add("debug")
			add("more")
			if !p.status().GetEphemeral() || p.container("debug").GetHeld() || p.isReady() != ready {
				t.Errorf("status %v, ready %v and before %v", p.status(), p.isReady(), ready)
			}
			p.restart()
			p.configure(config)
			p.kernel.end("debug", 1, 0)
			p.until("ended for good", p.held("debug"))
			if runs := p.container("debug").GetRuns(); len(runs) != 1 || runs[0].GetExitCode() != 1 || p.container("more").GetHeld() {
				t.Errorf("status %v", p.status())
			}

			p.halt()
			p.kernel.locked(func() { clear(p.kernel.running); p.kernel.crewKernel.did = nil })
			p.kernel.boot = "boot-2"
			p.restart()
			p.configure(config)
			p.until("held after a reboot", p.held("debug", "more"))
			time.Sleep(still)
			if p.starts("debug")+p.starts("more") != 0 || p.container("debug").GetRuns() != nil {
				t.Errorf("after a reboot it did %q", p.kernel.events())
			}
			if waits := AwaitsContainers(p.root, "boot-2"); waits != (len(c.others) > 0 && c.others[0].Kind == initKind) {
				t.Errorf("the main command waits: %v", waits)
			}
		})
	}
}

func TestEphemeralContainersEndWithThePod(t *testing.T) {
	p := newPod(t)
	p.kernel.deaf["debug"] = true
	config := containersConfig(agentv1.ConfigContainer{Name: "web", Kind: app})
	config.Ephemeral = []agentv1.ConfigContainer{{Name: "debug", Kind: agentv1.KindEphemeral, Command: []string{"sh"}}}
	p.configure(config)
	p.until("running", func() bool { return p.starts("web") == 1 && p.starts("debug") == 1 })
	if _, err := p.End(t.Context(), &agentv1.EndRequest{Token: "a", GraceMs: 50}); err != nil {
		t.Fatal(err)
	}
	if !p.held("web", "debug")() {
		t.Errorf("status %v", p.status())
	}
}
