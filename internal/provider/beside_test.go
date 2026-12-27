package provider

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/virtual-kubelet/virtual-kubelet/node/api"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/internal/inside"
	"github.com/Manuel-dev01/vxlet/internal/mapping"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

// script plays the part of the agent that runs the containers besides the main one: the test says when they start
// and end.
type script struct {
	mu      sync.Mutex
	names   []string
	runs    map[string][]*agentv1.Run // the main container's have no name
	held    map[string]bool
	calls   []string
	changes int
}

func (r *rig) plays(names ...string) *script {
	r.script = &script{names: names, runs: map[string][]*agentv1.Run{}, held: map[string]bool{}}
	return r.script
}

func (s *script) begin(names ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.changes++
	for _, name := range names {
		at := time.Now().Add(time.Duration(len(s.runs[name])) * time.Second) // no two in the same second
		s.runs[name] = append(s.runs[name], &agentv1.Run{StartedUnixMs: at.UnixMilli()})
	}
}

func (s *script) end(name string, code int32, held bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ends(name, code, held)
}

func (s *script) ends(name string, code int32, held bool) {
	if all := s.runs[name]; len(all) > 0 && all[len(all)-1].EndedUnixMs == 0 {
		last := all[len(all)-1]
		all[len(all)-1] = &agentv1.Run{StartedUnixMs: last.StartedUnixMs, EndedUnixMs: last.StartedUnixMs + 1, ExitCode: code}
		s.held[name] = held
		s.changes++
	}
}

func (s *script) called(what string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, call := range s.calls {
		if call == what {
			n++
		}
	}
	return n
}

func (s *script) digest() string { return fmt.Sprint("change ", s.changes) }

func (s *script) tell(status *agentv1.PodStatus) {
	s.mu.Lock()
	defer s.mu.Unlock()
	status.Runs, status.MainHeld, status.MainRestarts = slices.Clone(s.runs[""]), s.held[""], uint32(max(len(s.runs[""]), 1)-1)
	status.NotReady, status.RunsDigest = "", s.digest()
	if len(status.Runs) == 0 {
		status.NotReady = "the init containers are not through"
	}
	status.Containers = nil // the agent itself runs them as well, and nobody asks it
	for _, name := range s.names {
		status.Containers = append(status.Containers, &agentv1.Container{
			Name: name, Runs: slices.Clone(s.runs[name]), Held: s.held[name], Restarts: uint32(max(len(s.runs[name]), 1) - 1),
		})
	}
}

var errUnscripted = errors.New("the test has no containers")

func (g inGuest) AwaitRun(ctx context.Context, r *agentv1.AwaitRunRequest) (*agentv1.AwaitRunAnswer, error) {
	s := g.r.script
	if s == nil {
		return g.Machine.AwaitRun(ctx, r)
	}
	for {
		s.mu.Lock()
		now := s.digest()
		s.mu.Unlock()
		if now != r.GetRunsDigest() {
			return &agentv1.AwaitRunAnswer{Changed: true}, nil
		}
		if !sleep(ctx, 5*time.Millisecond) {
			return nil, ctx.Err()
		}
	}
}

func (g inGuest) Started(ctx context.Context, r *agentv1.ContainerRequest) (*agentv1.ContainerAnswer, error) {
	if g.r.script == nil {
		return g.Machine.Started(ctx, r)
	}
	return g.does("started "+r.GetName(), nil)
}

func (g inGuest) Kill(ctx context.Context, r *agentv1.KillRequest) (*agentv1.ContainerAnswer, error) {
	if g.r.killFails.Add(-1) >= 0 {
		return nil, status.Error(codes.Unavailable, "the machine is on its way")
	}
	if g.r.script == nil {
		return g.Machine.Kill(ctx, r)
	}
	return g.does("kill "+r.GetName(), func(s *script) { s.ends(r.GetName(), 143, false) })
}

func (g inGuest) End(ctx context.Context, r *agentv1.EndRequest) (*agentv1.EndAnswer, error) {
	if g.r.script == nil {
		if g.r.endFails.Add(-1) >= 0 {
			return nil, status.Error(codes.Unavailable, "the agent starts again")
		}
		return g.Machine.End(ctx, r)
	}
	_, err := g.does("end", func(s *script) {
		for _, name := range append([]string{""}, s.names...) {
			s.ends(name, 143, true)
		}
	})
	return &agentv1.EndAnswer{}, err
}

func (g inGuest) does(what string, act func(*script)) (*agentv1.ContainerAnswer, error) {
	s := g.r.script
	if s == nil {
		return nil, errUnscripted
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, what)
	if act != nil {
		act(s)
	}
	return &agentv1.ContainerAnswer{}, nil
}

// withOthers gives a pod an init container, a sidecar and a second container.
func withOthers(p *corev1.Pod) {
	always := corev1.ContainerRestartPolicyAlways
	p.Spec.InitContainers = []corev1.Container{{Name: "migrate", Image: "nginx"}, {Name: "proxy", Image: "nginx", RestartPolicy: &always}}
	p.Spec.Containers = append(p.Spec.Containers, corev1.Container{Name: "log", Image: "nginx"})
}

// states is each container's state in short, the init containers first.
func (r *rig) states(pod *corev1.Pod) string {
	var all []string
	status := r.status(pod)
	for _, one := range slices.Concat(status.InitContainerStatuses, status.ContainerStatuses) {
		text := one.Name + " "
		switch {
		case one.State.Running != nil:
			text += "runs"
		case one.State.Terminated != nil:
			text += fmt.Sprint("ended ", one.State.Terminated.ExitCode)
		case one.State.Waiting != nil:
			text += one.State.Waiting.Reason
		}
		if one.Ready {
			text += " ready"
		}
		if one.RestartCount > 0 {
			text += fmt.Sprint(" again ", one.RestartCount)
		}
		all = append(all, text)
	}
	return string(status.Phase) + ": " + strings.Join(all, ", ")
}

func (r *rig) shows(pod *corev1.Pod, want string) {
	r.t.Helper()
	last := ""
	for end := time.Now().Add(10 * time.Second); last != want; time.Sleep(2 * time.Millisecond) {
		if last = r.states(pod); time.Now().After(end) {
			r.t.Fatalf("the pod is\n%s\nwant\n%s", last, want)
		}
	}
}

func TestPodWithSeveralContainers(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	s := r.plays("migrate", "proxy", "log")
	pod := podOf("web", withOthers)
	r.create(pod)
	r.shows(pod, "Pending: migrate PodInitializing, proxy PodInitializing, main PodInitializing, log PodInitializing")
	r.until("the machine is there", func() bool { return len(r.machines()) == 1 })
	disks := map[string]bool{}
	for _, device := range r.machines()[0].GetShape().GetDevices() {
		if block := device.GetBlock(); block != nil {
			disks[block.GetDisk()] = true
		}
	}
	if len(disks) != 4 { // the main container's and three more
		t.Errorf("the machine has %d disks of its own", len(disks))
	}

	s.begin("migrate")
	r.shows(pod, "Pending: migrate runs, proxy PodInitializing, main PodInitializing, log PodInitializing")
	s.end("migrate", 1, false)
	r.shows(pod, "Pending: migrate CrashLoopBackOff, proxy PodInitializing, main PodInitializing, log PodInitializing")
	s.begin("migrate")
	r.shows(pod, "Pending: migrate runs again 1, proxy PodInitializing, main PodInitializing, log PodInitializing")
	s.end("migrate", 0, true)
	s.begin("proxy")
	r.until("the agent knows that the sidecar has started", func() bool { return s.called("started proxy") == 1 })
	r.shows(pod, "Pending: migrate ended 0 ready again 1, proxy runs ready, main PodInitializing, log PodInitializing")
	if status := r.status(pod); !is(status, corev1.PodInitialized) || is(status, corev1.PodReady) {
		t.Errorf("conditions %+v", status.Conditions)
	}
	s.begin("", "log")
	all := "Running: migrate ended 0 ready again 1, proxy runs ready, main runs ready, log runs ready"
	r.shows(pod, all)
	r.ready(pod)

	r.restart()
	r.until("the pod is taken up", func() bool { _, err := r.Machine("default", "web"); return err == nil })
	r.until("the sidecar is told of again", func() bool { return s.called("started proxy") == 2 })
	r.shows(pod, all)
	r.ready(pod)

	s.end("log", 3, false)
	r.shows(pod, "Running: migrate ended 0 ready again 1, proxy runs ready, main runs ready, log CrashLoopBackOff")
	if is(r.status(pod), corev1.PodReady) {
		t.Error("the pod is ready without one of its containers")
	}
	s.begin("log")
	r.shows(pod, all+" again 1")
	if last := statusOf(new(r.status(pod)), "log").LastTerminationState.Terminated; last == nil || last.ExitCode != 3 {
		t.Errorf("the run before ended as %+v", last)
	}

	if err := r.DeletePod(t.Context(), pod); err != nil {
		t.Fatal(err)
	}
	r.nothingLeft()
	if s.called("end") != 1 {
		t.Errorf("the agent was called for %q", s.calls)
	}
}

func TestJobWithASidecar(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name string
		code int32
		want string
	}{
		{"done", 0, "Succeeded: migrate ended 0 ready, proxy ended 143, main ended 0, log ended 0"},
		{"failed", 2, "Failed: migrate ended 0 ready, proxy ended 143, main ended 0, log ended 2"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			r := newRig(t)
			s := r.plays("migrate", "proxy", "log")
			pod := podOf("job", policy(corev1.RestartPolicyNever), withOthers)
			r.create(pod)
			s.begin("migrate")
			s.end("migrate", 0, true)
			s.begin("proxy", "", "log")
			r.ready(pod)
			s.end("", 0, true)
			r.shows(pod, "Running: migrate ended 0 ready, proxy runs ready, main ended 0, log runs ready")
			if s.called("end") != 0 {
				t.Error("the sidecar was told to end while a container goes on")
			}
			s.end("log", c.code, true)
			r.shows(pod, c.want)
			r.until("the machine is stopped", func() bool { return r.machines()[0].GetPhase() == modelpb.Phase_PHASE_STOPPED })
			r.restart()
			r.until("the pod is taken up", func() bool { _, err := r.Machine("default", "job"); return err == nil })
			r.shows(pod, c.want)
		})
	}
}

func TestInitContainerThatFailsForGood(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	s := r.plays("migrate", "proxy", "log")
	pod := podOf("job", policy(corev1.RestartPolicyNever), withOthers)
	r.create(pod)
	s.begin("migrate")
	s.end("migrate", 4, true)
	r.shows(pod, "Failed: migrate ended 4, proxy PodInitializing, main PodInitializing, log PodInitializing")
	r.until("the machine is stopped", func() bool { return r.machines()[0].GetPhase() == modelpb.Phase_PHASE_STOPPED })
}

// A container whose liveness probe fails is started again by itself.
func TestLivenessOfOneOfSeveral(t *testing.T) {
	t.Parallel()
	for _, c := range []struct{ name, kill, want string }{
		{"main", "kill ", "Running: migrate ended 0 ready, proxy runs ready, main runs ready again 1, log runs ready"},
		{"log", "kill log", "Running: migrate ended 0 ready, proxy runs ready, main runs ready, log runs ready again 1"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			r := newRig(t)
			s := r.plays("migrate", "proxy", "log")
			var mu sync.Mutex
			alive, asked := true, []string(nil)
			r.cluster.OnExec(func(_ context.Context, command fakecontrol.Command) (fakecontrol.Ran, error) {
				mu.Lock()
				defer mu.Unlock()
				asked = command.Args
				if alive {
					return fakecontrol.Ran{}, nil
				}
				return fakecontrol.Ran{Code: 1}, nil
			})
			pod := podOf("web", withOthers, func(p *corev1.Pod) {
				probe := probeBy("alive")
				probe.FailureThreshold = 1
				if c.name == "main" {
					p.Spec.Containers[0].LivenessProbe = probe
				} else {
					p.Spec.Containers[1].LivenessProbe = probe
				}
			})
			r.create(pod)
			s.begin("migrate")
			s.end("migrate", 0, true)
			s.begin("proxy", "", "log")
			r.ready(pod)
			mu.Lock()
			alive = false
			mu.Unlock()
			r.until("it is killed", func() bool { return s.called(c.kill) == 1 })
			mu.Lock()
			alive = true
			through := slices.Contains(asked, "--container=log")
			mu.Unlock()
			if through != (c.name == "log") {
				t.Errorf("the probe ran as %q", asked)
			}
			s.begin(strings.TrimPrefix(c.name, "main"))
			r.shows(pod, c.want)
			if n := len(r.cluster.Calls("Machine.Stop")); n != 0 {
				t.Errorf("the machine was stopped %d times", n)
			}
		})
	}
}

func TestImageOfOneContainerThatFails(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	r.plays("migrate", "proxy", "log")
	image := r.Provider.Config.Image
	r.Provider.Config.Image = func(ctx context.Context, pod *corev1.Pod, container *corev1.Container) (*modelpb.Disk, error) {
		if container.Name == "log" {
			return nil, &Waiting{Reason: "ErrImagePull", Message: "no such image"}
		}
		return image(ctx, pod, container)
	}
	pod := podOf("web", withOthers)
	r.create(pod)
	r.shows(pod, "Pending: migrate PodInitializing, proxy PodInitializing, main PodInitializing, log ErrImagePull")
}

func TestKubectlWithOneOfSeveral(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	s := r.plays("migrate", "proxy", "log")
	r.cluster.OnExec(func(_ context.Context, command fakecontrol.Command) (fakecontrol.Ran, error) {
		if command.User != "0:0" || command.Args[0] != mapping.AgentPath {
			return fakecontrol.Ran{Output: []byte("in the main one: " + strings.Join(command.Args, " "))}, nil
		}
		if command.Args[1] == agentv1.CommandLogs {
			if slices.Contains(command.Args, "--tail=0") {
				return fakecontrol.Ran{}, nil
			}
			lines := "2026-12-24T01:02:03.000000004Z stdout P one \n2026-12-24T01:02:03.000000005Z stdout F line\n2026-12-24T01:02:04Z stderr F two\n"
			return fakecontrol.Ran{Output: []byte(lines)}, nil
		}
		return fakecontrol.Ran{Output: []byte(strings.Join(command.Args[1:], " "))}, nil
	})
	pod := podOf("web", withOthers)
	r.create(pod)
	s.begin("migrate")
	s.end("migrate", 0, true)
	s.begin("proxy", "", "log")
	r.ready(pod)

	for container, want := range map[string]string{"log": "enter --container=log -- ls -l", "main": "in the main one: ls -l", "": "in the main one: ls -l"} {
		attach := &session{}
		if err := r.RunInContainer(t.Context(), "default", "web", container, []string{"ls", "-l"}, attach); err != nil || attach.out.String() != want {
			t.Errorf("exec in %q gives %q, %v", container, attach.out.String(), err)
		}
	}
	reads := func(opts api.ContainerLogOpts) string {
		log, err := r.GetContainerLogs(t.Context(), "default", "web", "log", opts)
		if err != nil {
			t.Fatal(err)
		}
		defer log.Close()
		text, err := io.ReadAll(log)
		if err != nil {
			t.Error(err)
		}
		return string(text)
	}
	if got := reads(api.ContainerLogOpts{}); got != "one line\ntwo\n" {
		t.Errorf("the log is %q", got)
	}
	if got := reads(api.ContainerLogOpts{Timestamps: true, SinceTime: time.Date(2026, 12, 24, 1, 2, 4, 0, time.UTC)}); got != "2026-12-24T01:02:04.000000000Z two\n" {
		t.Errorf("the end of the log is %q", got)
	}
	served, none := inside.KeepTail(api.PodHandler(api.PodHandlerConfig{GetContainerLogs: r.GetContainerLogs}, false)), httptest.NewRecorder()
	served.ServeHTTP(none, httptest.NewRequest(http.MethodGet, "/containerLogs/default/web/log?tailLines=0", nil))
	if none.Code != http.StatusOK || none.Body.Len() != 0 {
		t.Errorf("--tail=0 gives %d and %q", none.Code, none.Body)
	}
	if _, err := r.GetContainerLogs(t.Context(), "default", "web", "other", api.ContainerLogOpts{}); err == nil {
		t.Error("a container that is not there has a log")
	}
}

func TestReasonOfAnEnd(t *testing.T) {
	t.Parallel()
	for want, run := range map[string]*agentv1.Run{
		"Completed": {OomKilled: true}, // a child of its was, and it went on
		"Error":     {ExitCode: 137, Signal: 9},
		"OOMKilled": {ExitCode: 137, Signal: 9, OomKilled: true},
	} {
		if got := terminated(run, "").Reason; got != want {
			t.Errorf("%v: %q, want %q", run, got, want)
		}
	}
}

func TestNewer(t *testing.T) {
	t.Parallel()
	at := func(s int64) metav1.Time { return metav1.Unix(s, 0) }
	running := func(s int64, count int32) corev1.ContainerStatus {
		return corev1.ContainerStatus{RestartCount: count, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: at(s)}}}
	}
	for _, c := range []struct {
		name   string
		was    corev1.ContainerStatus
		before int
		starts []int64
		want   int32
	}{
		{"the first", corev1.ContainerStatus{}, 0, []int64{10}, 0},
		{"the third, and nothing was known", corev1.ContainerStatus{}, 1, []int64{10, 20}, 2},
		{"nothing new", running(20, 1), 0, []int64{10, 20}, 0},
		{"one more", running(20, 1), 1, []int64{20, 30}, 1},
		{"many more than are told of", running(20, 1), 7, []int64{50, 60}, 7},
		{"two in the same second", running(20, 0), 0, []int64{20, 20}, 1},
		{"after the machine started again", running(20, 5), 0, []int64{40}, 1},
		{"between two runs", corev1.ContainerStatus{LastTerminationState: corev1.ContainerState{
			Terminated: &corev1.ContainerStateTerminated{StartedAt: at(10)}}}, 0, []int64{10, 20}, 1},
	} {
		r := runs{before: c.before}
		for _, start := range c.starts {
			r.last = append(r.last, &agentv1.Run{StartedUnixMs: start * 1000})
		}
		if got := r.newer(c.was); got != c.want {
			t.Errorf("%s: %d, want %d", c.name, got, c.want)
		}
	}
}
