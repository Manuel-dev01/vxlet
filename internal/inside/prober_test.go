package inside

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

// took is how long a probe of a trial takes.
const took = 10 * time.Millisecond

// trial runs a prober on synctest's clock, with probes that find what the test says.
type trial struct {
	*Prober
	began time.Time

	mu    sync.Mutex
	found map[ProbeKind]string // for each probe in turn: s for success, f for failure, e for an error; the last is repeated
	log   []string
}

// is a probe of a kind. The command names the kind for the trial, and has no other use.
func is(kind ProbeKind, set func(*corev1.Probe)) *corev1.Probe {
	probe := &corev1.Probe{ProbeHandler: corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: []string{string(kind)}}}}
	if set != nil {
		set(probe)
	}
	return probe
}

func newTrial(config ProberConfig, found map[ProbeKind]string) *trial {
	r := &trial{began: time.Now(), found: found}
	config.OnChange = func(started, ready bool, message string) {
		r.note("started=%t ready=%t %s", started, ready, message)
	}
	config.OnFailed = func(f Failed) {
		grace := "none"
		if f.GracePeriodSeconds != nil {
			grace = fmt.Sprint(*f.GracePeriodSeconds)
		}
		r.note("%s failed, grace %s", f.Probe, grace)
	}
	config.OnSilent = func() { r.note("silent") }
	r.Prober = NewProber(config)
	r.ask = func(ctx context.Context, probe *corev1.Probe) outcome {
		kind := ProbeKind(probe.Exec.Command[0])
		r.note("%s", kind)
		select {
		case <-time.After(took):
		case <-ctx.Done():
			return failure("cut off")
		}
		r.mu.Lock()
		defer r.mu.Unlock()
		found := cmp.Or(r.found[kind], "f") // the log shows a probe that nobody expected
		if len(found) > 1 {
			r.found[kind] = found[1:]
		}
		switch found[0] {
		case 's':
			return outcome{ok: true}
		case 'e':
			return unanswered(errors.New("the API is away"))
		}
		return failure("bad")
	}
	return r
}

func (r *trial) note(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.log = append(r.log, fmt.Sprintf("%-6s ", time.Since(r.began))+strings.TrimSpace(fmt.Sprintf(format, args...)))
}

// start runs the prober until the test ends.
func (r *trial) start(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	ended := make(chan struct{})
	go func() {
		r.Run(ctx)
		close(ended)
	}()
	t.Cleanup(func() {
		cancel()
		<-ended
	})
}

// wants compares all that happened up to now.
func (r *trial) wants(t *testing.T, want ...string) {
	t.Helper()
	synctest.Wait()
	r.mu.Lock()
	defer r.mu.Unlock()
	got := slices.Clone(r.log)
	for i, line := range want {
		at, what, _ := strings.Cut(line, " ")
		want[i] = fmt.Sprintf("%-6s %s", at, what)
	}
	slices.Sort(got) // two probes may begin in the same moment
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("got\n\t%s\nwant\n\t%s", strings.Join(got, "\n\t"), strings.Join(want, "\n\t"))
	}
}

func (r *trial) result(t *testing.T, started, ready bool, message string) {
	t.Helper()
	if s, y, m := r.Result(); s != started || y != ready || m != message {
		t.Errorf("the result is started=%t ready=%t %q, want started=%t ready=%t %q", s, y, m, started, ready, message)
	}
}

const (
	notStarted = "the startup probe has not succeeded yet"
	notReady   = "the readiness probe has not succeeded yet"
)

func TestProberTiming(t *testing.T) {
	for _, test := range []struct {
		name                         string
		startup, readiness, liveness *corev1.Probe
		forked                       bool
		resume                       *Resume
		found                        map[ProbeKind]string
		runs                         time.Duration
		want                         []string
	}{
		{name: "no probes", runs: time.Hour},
		{
			name:      "the defaults",
			readiness: is(Readiness, nil), liveness: is(Liveness, nil),
			found: map[ProbeKind]string{Readiness: "sfffs", Liveness: "sffsfff"},
			runs:  69 * time.Second,
			want: []string{
				"0s Readiness", "0s Liveness", "10ms started=true ready=true",
				"10s Readiness", "10s Liveness", "20s Readiness", "20s Liveness", "30s Readiness", "30s Liveness",
				"30.01s started=true ready=false Readiness probe failed: bad",
				"40s Readiness", "40s Liveness", "40.01s started=true ready=true",
				"50s Readiness", "50s Liveness", "1m0s Readiness", "1m0s Liveness",
				"1m0.01s Liveness failed, grace none",
			},
		},
		{
			// An outage of the cluster's API comes for every pod at once, and must not restart them.
			name:      "probes that did not happen",
			readiness: is(Readiness, nil), liveness: is(Liveness, nil),
			found: map[ProbeKind]string{Readiness: "seeeeffs", Liveness: "ffeeeef"},
			runs:  65 * time.Second,
			want: []string{
				"0s Readiness", "0s Liveness", "10ms started=true ready=true",
				"10s Readiness", "10s Liveness", "20s Readiness", "20s Liveness", "30s Readiness", "30s Liveness",
				"40s Readiness", "40s Liveness", "50s Readiness", "50s Liveness", "1m0s Readiness", "1m0s Liveness",
				"30.01s silent", "40.01s silent", // the third in a row of each
				"1m0.01s Liveness failed, grace none",
			},
		},
		{
			name: "liveness ends when it has failed",
			liveness: is(Liveness, func(p *corev1.Probe) {
				p.PeriodSeconds, p.FailureThreshold, p.TerminationGracePeriodSeconds = 2, 2, proto.Int64(7)
			}),
			found: map[ProbeKind]string{Liveness: "f"},
			runs:  time.Hour,
			want:  []string{"0s Liveness", "2s Liveness", "2.01s Liveness failed, grace 7"},
		},
		{
			name: "thresholds count what is in a row",
			readiness: is(Readiness, func(p *corev1.Probe) {
				p.InitialDelaySeconds, p.PeriodSeconds, p.SuccessThreshold, p.FailureThreshold = 5, 1, 2, 2
			}),
			found: map[ProbeKind]string{Readiness: "sfssfsffs"},
			runs:  13500 * time.Millisecond,
			want: []string{
				"5s Readiness", "6s Readiness", "7s Readiness", "8s Readiness", "8.01s started=true ready=true",
				"9s Readiness", "10s Readiness", "11s Readiness", "12s Readiness",
				"12.01s started=true ready=false Readiness probe failed: bad", "13s Readiness",
			},
		},
		{
			// Readiness follows the startup probe at once, and liveness with its next tick.
			name:      "startup holds the others back",
			startup:   is(Startup, func(p *corev1.Probe) { p.InitialDelaySeconds, p.PeriodSeconds = 1, 2 }),
			readiness: is(Readiness, nil),
			liveness:  is(Liveness, func(p *corev1.Probe) { p.PeriodSeconds = 4 }),
			found:     map[ProbeKind]string{Startup: "ffs", Readiness: "s", Liveness: "s"},
			runs:      13 * time.Second,
			want: []string{
				"1s Startup", "3s Startup", "5s Startup",
				"5.01s started=true ready=false " + notReady, "5.01s Readiness", "5.02s started=true ready=true",
				"8s Liveness", "10s Readiness", "12s Liveness",
			},
		},
		{
			name: "startup fails for good",
			startup: is(Startup, func(p *corev1.Probe) {
				p.PeriodSeconds, p.FailureThreshold, p.TerminationGracePeriodSeconds = 1, 2, proto.Int64(3)
			}),
			readiness: is(Readiness, nil), liveness: is(Liveness, nil),
			found: map[ProbeKind]string{Startup: "f"},
			runs:  time.Hour,
			want:  []string{"0s Startup", "1s Startup", "1.01s Startup failed, grace 3"},
		},
		{
			name:      "a fork",
			forked:    true,
			startup:   is(Startup, nil),
			readiness: is(Readiness, func(p *corev1.Probe) { p.InitialDelaySeconds = 30 }),
			found:     map[ProbeKind]string{Readiness: "s"},
			runs:      11 * time.Second,
			want:      []string{"0s Readiness", "10ms started=true ready=true", "10s Readiness"},
		},
		{
			name:    "resumed: a ready container stays so until probes say otherwise",
			resume:  &Resume{Started: true, Ready: true},
			startup: is(Startup, nil), readiness: is(Readiness, func(p *corev1.Probe) { p.FailureThreshold = 2 }),
			found: map[ProbeKind]string{Readiness: "f"},
			runs:  11 * time.Second,
			want: []string{
				"0s Readiness", "10s Readiness", "10.01s started=true ready=false Readiness probe failed: bad",
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newTrial(ProberConfig{
					Container: &corev1.Container{StartupProbe: test.startup, ReadinessProbe: test.readiness, LivenessProbe: test.liveness},
					Forked:    test.forked, Resume: test.resume,
				}, test.found)
				before := test.forked || test.resume != nil
				switch {
				case test.startup != nil && !before:
					r.result(t, false, false, notStarted)
				case test.readiness != nil && test.resume == nil:
					r.result(t, true, false, notReady)
				default:
					r.result(t, true, true, "")
				}
				r.start(t)
				time.Sleep(test.runs)
				r.wants(t, test.want...)
			})
		})
	}
}

// The delay counts from the container's start, which may be before the prober's.
func TestProberStartedBefore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newTrial(ProberConfig{
			Container: &corev1.Container{ReadinessProbe: is(Readiness, func(p *corev1.Probe) { p.InitialDelaySeconds = 30 })},
			StartedAt: time.Now().Add(-28 * time.Second),
		}, map[ProbeKind]string{Readiness: "s"})
		r.start(t)
		time.Sleep(3 * time.Second)
		r.wants(t, "2s Readiness", "2.01s started=true ready=true")
	})
}

func TestProberRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newTrial(ProberConfig{
			Container: &corev1.Container{
				StartupProbe:   is(Startup, func(p *corev1.Probe) { p.InitialDelaySeconds = 2 }),
				ReadinessProbe: is(Readiness, func(p *corev1.Probe) { p.PeriodSeconds, p.SuccessThreshold = 5, 2 }),
				LivenessProbe:  is(Liveness, func(p *corev1.Probe) { p.PeriodSeconds, p.FailureThreshold = 5, 2 }),
			},
			Forked: true, // which is said of the first run alone
		}, map[ProbeKind]string{Startup: "s", Readiness: "s", Liveness: "sfsf"})
		r.start(t)
		time.Sleep(10*time.Second + took/2) // the third probes are under way
		r.result(t, true, true, "")
		r.Restarted(time.Now())
		r.result(t, false, false, notStarted) // at once
		time.Sleep(8 * time.Second)
		r.wants(t,
			"0s Readiness", "0s Liveness", "5s Readiness", "5s Liveness", "5.01s started=true ready=true",
			"10s Readiness", "10s Liveness",
			"10.005s started=false ready=false "+notStarted,
			// All begins anew: the delay, the gate and the counts. Two successes are needed again, and the
			// failure of before the restart does not count.
			"12.005s Startup", "12.015s started=true ready=false "+notReady,
			"12.015s Readiness", "15.005s Readiness", "15.005s Liveness", "15.015s started=true ready=true",
		)
	})
}

// The outcome of a probe that was under way when the container restarted says nothing of the new one,
// also when the callbacks are held up and the old probes were not told yet.
func TestProberDropsOldOutcomes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := NewProber(ProberConfig{Container: &corev1.Container{ReadinessProbe: is(Readiness, nil)}})
		old := p.life
		p.Restarted(time.Now())
		if p.found(old, Readiness, p.probes[Readiness], outcome{ok: true}, 1) {
			t.Error("the old probe goes on")
		}
		if _, ready, _ := p.Result(); ready {
			t.Error("ready by a probe of the container before")
		}
	})
}

func TestProberStopped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newTrial(ProberConfig{Container: &corev1.Container{}}, nil)
		r.start(t)
		time.Sleep(time.Second)
		r.Stopped()
		r.result(t, false, false, "the container is not running")
		time.Sleep(time.Second)
		r.Restarted(time.Now())
		r.result(t, true, true, "")
		r.wants(t, "1s started=false ready=false the container is not running", "2s started=true ready=true")
	})
}

func TestProberTerminating(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newTrial(ProberConfig{Container: &corev1.Container{
			ReadinessProbe: is(Readiness, func(p *corev1.Probe) { p.PeriodSeconds, p.FailureThreshold = 1, 3 }),
			LivenessProbe:  is(Liveness, func(p *corev1.Probe) { p.PeriodSeconds, p.FailureThreshold = 1, 2 }),
		}}, map[ProbeKind]string{Readiness: "sf", Liveness: "f"})
		r.start(t)
		time.Sleep(time.Second + took/2) // the second liveness probe, which would be the end, is under way
		r.Terminating()
		time.Sleep(3 * time.Second)
		r.wants(t,
			"0s Readiness", "0s Liveness", "10ms started=true ready=true", "1s Readiness", "1s Liveness",
			"2s Readiness", "3s Readiness", "3.01s started=true ready=false Readiness probe failed: bad", "4s Readiness",
		)
	})
}

// A new container's failure must not be answered by a restart of the one after it.
func TestProberFailureOfThePast(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		held := make(chan struct{})
		failed := 0
		p := NewProber(ProberConfig{
			Container:   &corev1.Container{LivenessProbe: is(Liveness, func(p *corev1.Probe) { p.FailureThreshold = 1 })},
			OnUnhealthy: func(ProbeKind, string) { <-held }, // a slow callback before OnFailed
			OnFailed:    func(Failed) { failed++ },
		})
		asked := 0
		p.ask = func(context.Context, *corev1.Probe) outcome { asked++; return outcome{ok: asked > 1, message: "bad"} }
		ctx, cancel := context.WithCancel(t.Context())
		go p.Run(ctx)
		time.Sleep(time.Second)
		p.Restarted(time.Now())
		close(held)
		time.Sleep(time.Second)
		cancel()
		synctest.Wait()
		if failed != 0 || asked != 2 {
			t.Errorf("%d restarts asked for and %d probes, want none and 2", failed, asked)
		}
	})
}

func TestProberSpread(t *testing.T) {
	first := func(controller time.Duration, forked, restart bool) time.Duration {
		var at time.Duration
		synctest.Test(t, func(t *testing.T) {
			p := NewProber(ProberConfig{
				Container: &corev1.Container{ReadinessProbe: is(Readiness, nil)},
				Forked:    forked, ControllerStarted: time.Now().Add(-controller),
			})
			if restart {
				p.Restarted(time.Now())
			}
			began := time.Now()
			ctx, cancel := context.WithCancel(t.Context())
			p.ask = func(context.Context, *corev1.Probe) outcome {
				at = time.Since(began)
				cancel()
				return outcome{}
			}
			p.Run(ctx)
		})
		return at
	}
	var least, most time.Duration = time.Hour, 0
	for range 50 {
		at := first(time.Second, false, false)
		least, most = min(least, at), max(most, at)
	}
	// By chance this fails once in 10^6 runs or so: 0.75^50.
	if least > 2500*time.Millisecond || most < 7500*time.Millisecond || most >= 10*time.Second {
		t.Errorf("the first probes come from %s to %s, want them all over the period of 10s", least, most)
	}
	for name, at := range map[string]time.Duration{
		"long after the start": first(11*time.Second, false, false),
		"a fork":               first(time.Second, true, false),
		"after a restart":      first(time.Second, false, true),
	} {
		if at != 0 {
			t.Errorf("%s: the first probe comes after %s", name, at)
		}
	}
}

// What the probes really ask, and what they make of the answers.
func TestProbe(t *testing.T) {
	noLeaks(t)
	var asked *agentv1.ProbeRequest
	var command fakecontrol.Command
	answer, trouble := &agentv1.ProbeResult{Success: true}, error(nil)
	hangs := false
	control, c, id := machine(t, &agent{probe: func(ctx context.Context, r *agentv1.ProbeRequest) (*agentv1.ProbeResult, error) {
		asked = r
		if hangs {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return answer, trouble
	}})
	ran := fakecontrol.Ran{}
	control.OnExec(func(ctx context.Context, given fakecontrol.Command) (fakecontrol.Ran, error) {
		command = given
		if given.Args[0] == "sleep" {
			<-ctx.Done()
		}
		return ran, nil
	})
	container := &corev1.Container{Ports: []corev1.ContainerPort{{Name: "web", ContainerPort: 8080}, {Name: "9", ContainerPort: 90}}}
	probe := func(machine string, handler corev1.ProbeHandler) outcome {
		container.LivenessProbe = &corev1.Probe{ProbeHandler: handler}
		p := NewProber(ProberConfig{Client: c, Machine: machine, Container: container, Exec: ExecOptions{User: "web", Cwd: "/srv"}})
		return p.probe(within(t), p.probes[Liveness])
	}
	exec := func(command ...string) corev1.ProbeHandler {
		return corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: command}}
	}
	tcp := func(port intstr.IntOrString) corev1.ProbeHandler {
		return corev1.ProbeHandler{TCPSocket: &corev1.TCPSocketAction{Port: port}}
	}
	wants := func(t *testing.T, got outcome, ok bool, message string, unasked bool) {
		t.Helper()
		if got.ok != ok || !strings.HasPrefix(got.message, message) || (message == "") != (got.message == "") || (got.err != nil) != unasked {
			t.Errorf("got %+v, want ok=%t %q", got, ok, message)
		}
	}

	t.Run("exec", func(t *testing.T) {
		container.Env = []corev1.EnvVar{{Name: "PORT", Value: "80"}, {Name: "KEY", ValueFrom: &corev1.EnvVarSource{}}}
		wants(t, probe(id, exec("test", "$(HOME) $(PORT) $$(PORT) <$(KEY)>")), true, "", false)
		if command.Args[1] != "$(HOME) 80 $(PORT) <>" || command.User != "web" || command.Cwd != "/srv" {
			t.Errorf("it ran %+v", command)
		}
		ran = fakecontrol.Ran{Output: []byte("not yet\n"), Code: 3}
		wants(t, probe(id, exec("x")), false, "the command exited with code 3: not yet", false)
		ran = fakecontrol.Ran{Signal: "SEGV"}
		wants(t, probe(id, exec("x")), false, "the command was ended by signal SEGV", false)
		ran = fakecontrol.Ran{Output: []byte(strings.Repeat("é", 9000)), Code: 1}
		if got := probe(id, exec("x")); len(got.message) > maxProbeMessage || got.ok {
			t.Errorf("a message of %d bytes", len(got.message))
		}
		ran = fakecontrol.Ran{} // an exit with 0, and too late
		began := time.Now()
		wants(t, probe(id, exec("sleep", "9")), false, "the command timed out after 1s", false)
		if spent := time.Since(began); spent < time.Second {
			t.Errorf("it waited %s for a timeout of 1s", spent)
		}
		wants(t, probe("mch_none", exec("x")), false, "the container could not be asked: ", true)
	})
	t.Run("http", func(t *testing.T) {
		wants(t, probe(id, corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{
			Path: "/ok?a=b", Port: intstr.FromString("web"), Host: "example.org",
			HTTPHeaders: []corev1.HTTPHeader{{Name: "A", Value: "1"}, {Name: "A", Value: "2"}},
		}}), true, "", false)
		want := &agentv1.ProbeRequest{TimeoutMs: 1000, Kind: &agentv1.ProbeRequest_Http{Http: &agentv1.HTTPGet{
			Scheme: "HTTP", Host: "example.org", Port: 8080, Path: "/ok?a=b",
			Headers: []*agentv1.HTTPHeader{{Name: "A", Value: "1"}, {Name: "A", Value: "2"}},
		}}}
		if !proto.Equal(asked, want) {
			t.Errorf("asked %v, want %v", asked, want)
		}
	})
	t.Run("grpc", func(t *testing.T) {
		wants(t, probe(id, corev1.ProbeHandler{GRPC: &corev1.GRPCAction{Port: 7000, Service: proto.String("live")}}), true, "", false)
		if check := asked.GetGrpc(); check.GetPort() != 7000 || check.GetService() != "live" {
			t.Errorf("asked %v", asked)
		}
	})
	t.Run("ports", func(t *testing.T) {
		for _, test := range []struct {
			port intstr.IntOrString
			want uint32
		}{
			{intstr.FromInt32(81), 81}, {intstr.FromString("web"), 8080},
			{intstr.FromString("82"), 82}, {intstr.FromString("9"), 90}, // a name goes before a number
			{intstr.FromString("db"), 0}, {intstr.FromInt32(0), 0}, {intstr.FromInt32(65536), 0},
		} {
			asked = nil
			got := probe(id, tcp(test.port))
			if asked.GetTcp().GetPort() != test.want || got.ok != (test.want != 0) {
				t.Errorf("the port %s asks for %v and gives %+v", test.port.String(), asked, got)
			}
		}
	})
	t.Run("failures", func(t *testing.T) {
		answer = &agentv1.ProbeResult{Message: "connection refused"}
		wants(t, probe(id, tcp(intstr.FromInt32(80))), false, "connection refused", false)
		trouble = errors.New("the agent is broken")
		wants(t, probe(id, tcp(intstr.FromInt32(80))), false, "the container could not be asked: ", true)
		wants(t, probe("mch_none", tcp(intstr.FromInt32(80))), false, "the container could not be asked: ", true)
		wants(t, probe(id, corev1.ProbeHandler{}), false, "the probe has no ", false)
		if got := probe("mch_none", tcp(intstr.FromInt32(80))); !got.void {
			t.Errorf("a machine that cannot be asked counts as a failed probe: %+v", got)
		}
		hangs = true // the agent, or its machine
		if got := probe(id, tcp(intstr.FromInt32(80))); got.void || got.err == nil {
			t.Errorf("a machine that hangs does not count: %+v", got)
		}
	})
}

// All of it together, on a real clock: the callbacks, and an agent that hangs.
func TestProberCallbacks(t *testing.T) {
	noLeaks(t)
	_, c, id := machine(t, &agent{probe: func(ctx context.Context, _ *agentv1.ProbeRequest) (*agentv1.ProbeResult, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}})
	var said []string
	failed := make(chan Failed, 1)
	p := NewProber(ProberConfig{
		Client: c, Machine: id,
		Container: &corev1.Container{LivenessProbe: &corev1.Probe{
			ProbeHandler:     corev1.ProbeHandler{TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromInt32(80)}},
			FailureThreshold: 1,
		}},
		OnUnhealthy: func(kind ProbeKind, message string) { said = append(said, string(kind)+": "+message) },
		OnFailed:    func(f Failed) { failed <- f },
	})
	ctx, cancel := context.WithCancel(within(t))
	ended := make(chan struct{})
	go func() { p.Run(ctx); close(ended) }()
	select {
	case f := <-failed:
		if f.Probe != Liveness || f.Err == nil || !strings.HasPrefix(f.Message, "Liveness probe failed: the container could not be asked") {
			t.Errorf("got %+v", f)
		}
	case <-time.After(patience):
		t.Error("an agent that hangs does not fail its probe")
	}
	cancel()
	<-ended
	if len(said) != 1 {
		t.Errorf("unhealthy was said %d times: %q", len(said), said)
	}
}
