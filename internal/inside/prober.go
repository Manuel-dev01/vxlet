package inside

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/internal/mapping"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
)

// ProbeKind is one of a container's three probes, spelled as in the kubelet's events.
type ProbeKind string

// The probes.
const (
	Startup   ProbeKind = "Startup"
	Readiness ProbeKind = "Readiness"
	Liveness  ProbeKind = "Liveness"
)

const (
	// answerMargin is what the way to the agent and back may take on top of the probe's timeout, which
	// the agent itself keeps.
	answerMargin = 2 * time.Second
	// deadlineSlack is how much earlier than here a deadline may pass at the other side.
	deadlineSlack = 100 * time.Millisecond
	// maxProbeOutput is what is kept of a command's output, as in the kubelet.
	maxProbeOutput = 10 << 10
	// maxProbeMessage keeps a message fit for a condition and an event.
	maxProbeMessage = 1 << 10
)

// ProberConfig is what a Prober needs. Client, Machine and Container are required.
type ProberConfig struct {
	Client    *client.Client
	Machine   string
	Container *corev1.Container
	// Exec is how the commands of exec probes run. It should be how the container's own command runs.
	Exec ExecOptions
	// StartedAt is when the container started, from which initialDelaySeconds counts. Now when zero.
	StartedAt time.Time

	// Forked is for a container that came out of the memory of a warm one. It has passed its startup
	// probe there and its initial delays are over, so it is probed at once. It is ready once its
	// readiness probe has succeeded successThreshold times here. A restart of it is as any other.
	Forked bool
	// Resume is for a container that was probed before, by a vxlet that has ended since. Its result is
	// kept until probes change it, so that restarting vxlet does not take every pod out of its Services.
	Resume *Resume
	// ControllerStarted is when this vxlet started. As in the kubelet, a probe whose period is longer
	// than that is ago begins at a random time within its period, so that the probes of all pods do not
	// come at once. The zero value turns this off. It is never done for a fork or after a restart.
	ControllerStarted time.Time
	// Probes counts the connections that the probes make. It may be nil.
	Probes *Probes

	// The callbacks are called one at a time and in order, by Run. While one runs, the probes go on but
	// no other callback comes, and a restarted container is not probed yet. Any may be nil. They may
	// call the methods of the Prober.

	// OnChange is called after each change of started or ready, with what Result gave then.
	OnChange func(started, ready bool, message string)
	// OnUnhealthy is called for each probe that fails or errs, also below the threshold. The kubelet makes a
	// Warning event with the reason Unhealthy of it.
	OnUnhealthy func(probe ProbeKind, message string)
	// OnFailed is called when the liveness or the startup probe has failed failureThreshold times in a
	// row: the container is to be restarted. Neither is probed again until Restarted.
	OnFailed func(Failed)
	// OnSilent is called each time that a probe could not be asked failureThreshold times in a row. That says
	// nothing about the container, but it is time to see whether the machine still has its agent.
	OnSilent func()
}

// Resume is the last known result of a container.
type Resume struct{ Started, Ready bool }

// Failed is a container that has to be restarted.
type Failed struct {
	Probe   ProbeKind
	Message string
	// GracePeriodSeconds is the probe's own terminationGracePeriodSeconds, which goes before the pod's.
	// Nil when it has none.
	GracePeriodSeconds *int64
	// Err is set when the last failure was an agent that did not answer in time. The container may hang, and
	// so may the way to it. An agent that answers when it is asked again tells the two apart.
	Err error
}

// Prober runs the probes of one container as the kubelet does.
type Prober struct {
	config ProberConfig
	agent  agentv1.AgentClient
	probes map[ProbeKind]*corev1.Probe
	ask    func(context.Context, *corev1.Probe) outcome // replaced in tests of the timing

	wake chan struct{} // has room for one: something is there for Run

	mu     sync.Mutex
	life   *life
	ending bool // Terminating was called
	// What Result gives, and the events that Run has not delivered yet.
	started, ready bool
	why            string
	events         []event
}

// life is one run of the container. A restart replaces it, and the outcome of a probe that began in
// an earlier one is dropped.
type life struct {
	running bool
	since   time.Time // when the container started
	forked  bool
	spread  bool // see ControllerStarted

	startupPassed   bool
	readinessPassed bool
	open            chan struct{} // closed when startupPassed: the other two probes wait for it
}

type event struct {
	call func()
	// only, when set, is the life the event is about. It has no meaning in the next one.
	only *life
}

// outcome is what one probe found.
type outcome struct {
	ok      bool
	message string // why it failed
	err     error  // set when nothing in the container answered
	// void says that the error tells nothing about the container, as when the cluster's API is away. Such a
	// probe did not happen. The kubelet drops them as well, and here it matters more: they come for every
	// pod at once.
	void bool
}

// NewProber makes the prober of a container that runs. Its probes begin with Run.
func NewProber(config ProberConfig) *Prober {
	p := &Prober{config: config, probes: map[ProbeKind]*corev1.Probe{}, wake: make(chan struct{}, 1)}
	p.agent = agentv1.NewAgentClient(config.Client.GuestConn(config.Machine, agentv1.ServiceName))
	p.ask = p.probe
	for kind, given := range map[ProbeKind]*corev1.Probe{
		Startup:   config.Container.StartupProbe,
		Readiness: config.Container.ReadinessProbe,
		Liveness:  config.Container.LivenessProbe,
	} {
		if given == nil {
			continue
		}
		// The API server fills these in. They are for a pod that did not come through it.
		probe := *given
		probe.TimeoutSeconds = orDefault(probe.TimeoutSeconds, 1)
		probe.PeriodSeconds = orDefault(probe.PeriodSeconds, 10)
		probe.SuccessThreshold = orDefault(probe.SuccessThreshold, 1)
		probe.FailureThreshold = orDefault(probe.FailureThreshold, 3)
		p.probes[kind] = &probe
	}

	since := config.StartedAt
	if since.IsZero() {
		since = time.Now()
	}
	first := p.newLife(since)
	first.forked, first.spread = config.Forked, !config.Forked
	first.startupPassed = first.startupPassed || config.Forked
	if resume := config.Resume; resume != nil {
		first.startupPassed = first.startupPassed || resume.Started
		first.readinessPassed = first.readinessPassed || resume.Ready
	}
	p.begin(first)
	p.events = nil // a first result is not a change
	return p
}

func orDefault(given, otherwise int32) int32 {
	if given > 0 {
		return given
	}
	return otherwise
}

func (p *Prober) newLife(since time.Time) *life {
	return &life{
		running: true, since: since, open: make(chan struct{}),
		startupPassed: p.probes[Startup] == nil, readinessPassed: p.probes[Readiness] == nil,
	}
}

// Result says whether the container has started and is ready, as in its ContainerStatus. The message
// says why it is not, and is empty when it is.
func (p *Prober) Result() (started, ready bool, message string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.result()
}

func (p *Prober) result() (started, ready bool, message string) {
	if p.started && p.ready {
		return true, true, ""
	}
	return p.started, p.ready, p.why
}

// Restarted says that the container's command was started again. Result shows it at once.
func (p *Prober) Restarted(at time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.begin(p.newLife(at))
}

// Stopped says that the container's command has ended. The container is neither started nor ready, and
// is not probed, until Restarted.
func (p *Prober) Stopped() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.begin(&life{open: make(chan struct{})})
}

// Terminating says that the pod is being deleted. As in the kubelet, the startup and liveness probes
// end, so that they do not get in the way of a graceful stop, and the startup probe counts as passed.
// Readiness is probed on: it says whether the pod still serves while it ends.
func (p *Prober) Terminating() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.ending = true
	if p.life.running && !p.life.startupPassed {
		p.passStartup()
		p.update()
	}
}

// begin puts a life in the place of the last one.
func (p *Prober) begin(l *life) {
	p.life = l
	switch {
	case !l.running:
		p.why = "the container is not running"
	case l.startupPassed || p.ending:
		p.passStartup()
	default:
		p.why = "the startup probe has not succeeded yet"
	}
	p.update()
	p.signal() // Run begins anew
}

func (p *Prober) passStartup() {
	p.life.startupPassed = true
	p.why = "the readiness probe has not succeeded yet"
	select {
	case <-p.life.open:
	default:
		close(p.life.open)
	}
}

// update works the result out again, and tells of a change.
func (p *Prober) update() {
	started := p.life.running && p.life.startupPassed
	ready := started && p.life.readinessPassed
	if started == p.started && ready == p.ready {
		return
	}
	p.started, p.ready = started, ready
	if p.config.OnChange != nil {
		started, ready, message := p.result()
		p.tell(event{call: func() { p.config.OnChange(started, ready, message) }})
	}
}

func (p *Prober) tell(e event) {
	p.events = append(p.events, e)
	p.signal()
}

func (p *Prober) signal() {
	select {
	case p.wake <- struct{}{}:
	default:
	}
}

// Run probes and calls the callbacks until ctx ends. No callback begins after it has returned. It is
// to be called once.
func (p *Prober) Run(ctx context.Context) {
	for ctx.Err() == nil {
		p.mu.Lock()
		l := p.life
		p.mu.Unlock()

		probing, stop := context.WithCancel(ctx)
		var workers sync.WaitGroup
		if l.running {
			for kind, probe := range p.probes {
				workers.Go(func() { p.work(probing, l, kind, probe) })
			}
		}
		p.deliver(ctx, l)
		stop()
		workers.Wait()
	}
}

// deliver calls the callbacks until ctx ends or the life is over.
func (p *Prober) deliver(ctx context.Context, l *life) {
	for ctx.Err() == nil {
		p.mu.Lock()
		if p.life != l {
			p.mu.Unlock()
			return
		}
		var next event
		if len(p.events) > 0 {
			next, p.events = p.events[0], p.events[1:]
		}
		p.mu.Unlock()

		switch {
		case next.call == nil:
			select {
			case <-p.wake:
			case <-ctx.Done():
			}
		case next.only == nil || next.only == l:
			next.call()
		}
	}
}

// work runs one probe through one life of the container.
func (p *Prober) work(ctx context.Context, l *life, kind ProbeKind, probe *corev1.Probe) {
	period := time.Duration(probe.PeriodSeconds) * time.Second
	var wait time.Duration
	if !l.forked {
		// The kubelet's period runs from when it took the pod up, and the first probe is the first tick
		// after the delay, so up to a period late. Here the period runs from the end of the delay.
		wait = time.Until(l.since.Add(time.Duration(probe.InitialDelaySeconds) * time.Second))
	}
	if l.spread && period > time.Since(p.config.ControllerStarted) {
		wait = max(wait, time.Duration(rand.Float64()*float64(period)))
	}
	if wait > 0 {
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return
		}
	}

	ticks := time.NewTicker(period)
	defer ticks.Stop()
	// The kubelet probes readiness as soon as the startup probe has passed, and liveness at its next tick.
	var opened <-chan struct{}
	if kind == Readiness {
		opened = l.open
	}
	var last bool
	var run int32 // how many outcomes in a row were as the last
	var voids int32
	for {
		passed := isClosed(l.open)
		if kind == Startup && passed {
			return // also in a fork, which passed it before it was one
		}
		if kind == Startup || passed {
			opened = nil
			found := p.ask(ctx, probe)
			if ctx.Err() != nil {
				return
			}
			if found.void {
				voids++
				p.erred(l, kind, found, voids%probe.FailureThreshold == 0)
			} else {
				voids = 0
				if found.ok != last {
					last, run = found.ok, 0
				}
				run++
				if !p.found(l, kind, probe, found, run) {
					return
				}
			}
		}
		select {
		case <-ticks.C:
		case <-opened:
		case <-ctx.Done():
			return
		}
	}
}

func isClosed(c <-chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}

// found takes an outcome in, the run-th in a row of its sort, and says whether to go on probing.
func (p *Prober) found(l *life, kind ProbeKind, probe *corev1.Probe, found outcome, run int32) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.life != l || kind != Readiness && (p.ending || kind == Startup && l.startupPassed) {
		return false
	}
	if found.ok {
		if run < probe.SuccessThreshold {
			return true
		}
		switch kind {
		case Startup:
			p.passStartup()
		case Readiness:
			l.readinessPassed = true
		}
		p.update()
		return kind != Startup
	}

	message := string(kind) + " probe failed: " + found.message
	if kind != Liveness {
		p.why = message
	}
	if p.config.OnUnhealthy != nil {
		p.tell(event{call: func() { p.config.OnUnhealthy(kind, message) }})
	}
	if run < probe.FailureThreshold {
		return true
	}
	if kind == Readiness {
		l.readinessPassed = false
		p.update()
		return true
	}
	if p.config.OnFailed != nil {
		failed := Failed{Probe: kind, Message: message, GracePeriodSeconds: probe.TerminationGracePeriodSeconds, Err: found.err}
		p.tell(event{only: l, call: func() { p.config.OnFailed(failed) }})
	}
	return false
}

// erred tells of a probe that did not happen. It changes no result. silent says that this is so for a while.
func (p *Prober) erred(l *life, kind ProbeKind, found outcome, silent bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.life != l {
		return
	}
	message := string(kind) + " probe errored: " + found.message
	if kind != Liveness {
		p.why = message
	}
	if p.config.OnUnhealthy != nil {
		p.tell(event{call: func() { p.config.OnUnhealthy(kind, message) }})
	}
	if silent && p.config.OnSilent != nil {
		p.tell(event{only: l, call: p.config.OnSilent})
	}
}

// probe runs a probe once.
func (p *Prober) probe(ctx context.Context, probe *corev1.Probe) outcome {
	timeout := time.Duration(probe.TimeoutSeconds) * time.Second
	if probe.Exec != nil {
		return p.probeExec(ctx, probe.Exec.Command, timeout)
	}
	request, err := agentRequest(probe, p.config.Container)
	if err != nil {
		return failure(err.Error())
	}
	request.TimeoutMs = uint32(timeout.Milliseconds())
	ctx, cancel := context.WithTimeout(ctx, timeout+answerMargin)
	defer cancel()
	defer p.config.Probes.begin()()
	result, err := p.agent.Probe(ctx, request)
	if err != nil {
		return unanswered(err)
	}
	p.config.Probes.count(probe, result)
	if !result.GetSuccess() {
		return failure(result.GetMessage())
	}
	return outcome{ok: true}
}

// probeExec runs a probe's command. As in the kubelet, $(VAR) stands for the value that the container's env
// gives as it is, and for nothing when that value comes from somewhere else.
func (p *Prober) probeExec(ctx context.Context, command []string, timeout time.Duration) outcome {
	given := map[string]string{}
	for _, env := range p.config.Container.Env {
		given[env.Name] = env.Value
	}
	expanded := make([]string, len(command))
	for i, text := range command {
		expanded[i] = mapping.Expand(text, func(name string) (string, bool) { value, ok := given[name]; return value, ok })
	}
	outer := ctx
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	result, err := p.config.Client.Exec(ctx, p.config.Machine, p.config.Exec.command(expanded), client.ExecOptions{
		Cwd: p.config.Exec.Cwd, User: p.config.Exec.User, Env: p.config.Exec.Env,
		// The cluster ends the command too, should it not notice that this side has stopped waiting. It does
		// so later: a command that it ended just before this side's deadline could still exit with 0.
		Timeout: timeout + time.Second, MaxOutput: maxProbeOutput,
	})
	if until, _ := ctx.Deadline(); err != nil && time.Until(until) < deadlineSlack {
		<-ctx.Done() // the other side knows the deadline as well, and its clock can be ahead
	}
	switch {
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		// The command may be slow, or the way to it. If the agent does not answer either, it is the way or the
		// whole machine, and the container is not to blame: a cluster that stalls would have all of them killed.
		call, cancel := context.WithTimeout(outer, answerMargin)
		defer cancel()
		if _, err := p.agent.Status(call, &agentv1.StatusRequest{}); err != nil {
			return unanswered(err)
		}
		return failure(fmt.Sprintf("the command timed out after %s", timeout))
	case err != nil:
		return unanswered(err)
	case result.Signal != "":
		return failure("the command was ended by signal " + result.Signal)
	case result.Code != 0:
		message := fmt.Sprintf("the command exited with code %d", result.Code)
		if said := strings.TrimSpace(string(result.Output) + string(result.Errors)); said != "" {
			message += ": " + said
		}
		return failure(message)
	}
	return outcome{ok: true}
}

func failure(message string) outcome {
	return outcome{message: strings.ToValidUTF8(message[:min(len(message), maxProbeMessage)], "")}
}

func unanswered(err error) outcome {
	found := failure("the container could not be asked: " + err.Error())
	found.err = err
	found.void = !client.Is(err, client.CodeTimedOut)
	return found
}

// agentRequest is a probe as the agent takes it.
func agentRequest(probe *corev1.Probe, container *corev1.Container) (*agentv1.ProbeRequest, error) {
	switch {
	case probe.HTTPGet != nil:
		port, err := resolvePort(probe.HTTPGet.Port, container)
		if err != nil {
			return nil, err
		}
		get := &agentv1.HTTPGet{
			Scheme: string(cmp.Or(probe.HTTPGet.Scheme, corev1.URISchemeHTTP)),
			Host:   probe.HTTPGet.Host, Port: port, Path: probe.HTTPGet.Path,
		}
		for _, header := range probe.HTTPGet.HTTPHeaders {
			get.Headers = append(get.Headers, &agentv1.HTTPHeader{Name: header.Name, Value: header.Value})
		}
		return &agentv1.ProbeRequest{Kind: &agentv1.ProbeRequest_Http{Http: get}}, nil
	case probe.TCPSocket != nil:
		port, err := resolvePort(probe.TCPSocket.Port, container)
		if err != nil {
			return nil, err
		}
		return &agentv1.ProbeRequest{Kind: &agentv1.ProbeRequest_Tcp{
			Tcp: &agentv1.TCPSocket{Host: probe.TCPSocket.Host, Port: port},
		}}, nil
	case probe.GRPC != nil:
		check := &agentv1.GRPC{Port: uint32(probe.GRPC.Port)}
		if probe.GRPC.Service != nil {
			check.Service = *probe.GRPC.Service
		}
		return &agentv1.ProbeRequest{Kind: &agentv1.ProbeRequest_Grpc{Grpc: check}}, nil
	}
	return nil, errors.New("the probe has no exec, httpGet, tcpSocket or grpc")
}

// resolvePort finds a port as the kubelet does: a text is the name of one of the container's ports, or
// else a number.
func resolvePort(port intstr.IntOrString, container *corev1.Container) (uint32, error) {
	number := port.IntValue()
	if port.Type == intstr.String {
		named := false
		for _, one := range container.Ports {
			if one.Name == port.StrVal {
				number, named = int(one.ContainerPort), true
				break
			}
		}
		if !named {
			var err error
			if number, err = strconv.Atoi(port.StrVal); err != nil {
				return 0, fmt.Errorf("the container has no port named %q", port.StrVal)
			}
		}
	}
	if number < 1 || number > 65535 {
		return 0, fmt.Errorf("%s is not a port", port.String())
	}
	return uint32(number), nil
}
