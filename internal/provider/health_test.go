package provider

import (
	"bytes"
	"context"
	"errors"
	"io"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/virtual-kubelet/virtual-kubelet/errdefs"
	"github.com/virtual-kubelet/virtual-kubelet/node/api"
	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	utilexec "k8s.io/client-go/util/exec"

	insidepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/inside"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

// probeBy is a probe each second that runs a command, for the test to answer.
func probeBy(command string) *corev1.Probe {
	return &corev1.Probe{
		ProbeHandler:  corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: []string{command}}},
		PeriodSeconds: 1, FailureThreshold: 1,
	}
}

func hookBy(command string) *corev1.LifecycleHandler {
	return &corev1.LifecycleHandler{Exec: &corev1.ExecAction{Command: []string{command}}}
}

// commands answers what the pods run: by exit code for each command, and 0 for the others.
type commands struct{ codes map[string]*atomic.Int32 }

func (r *rig) commands(names ...string) commands {
	c := commands{map[string]*atomic.Int32{}}
	for _, name := range names {
		c.codes[name] = &atomic.Int32{}
	}
	r.cluster.OnExec(func(_ context.Context, command fakecontrol.Command) (fakecontrol.Ran, error) {
		if code := c.codes[command.Args[0]]; code != nil {
			return fakecontrol.Ran{Code: code.Load()}, nil
		}
		return fakecontrol.Ran{}, nil
	})
	return c
}

func (r *rig) container(pod *corev1.Pod) corev1.ContainerStatus {
	if status := r.status(pod); len(status.ContainerStatuses) > 0 {
		return status.ContainerStatuses[0]
	}
	return corev1.ContainerStatus{}
}

// happened waits for an event that begins so.
func (r *rig) happened(event string) {
	r.t.Helper()
	for end := time.After(10 * time.Second); ; {
		select {
		case got := <-r.events.Events:
			if strings.HasPrefix(got, event) {
				return
			}
		case <-end:
			r.t.Fatalf("no event %q", event)
		}
	}
}

func TestReadinessProbe(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	ask := r.commands("ready")
	ask.codes["ready"].Store(1)
	pod := podOf("web", func(p *corev1.Pod) { p.Spec.Containers[0].ReadinessProbe = probeBy("ready") })
	r.create(pod)
	r.happened("Warning Unhealthy Readiness probe failed")
	r.until("it runs", func() bool {
		return r.status(pod).Phase == corev1.PodRunning && r.container(pod).Started != nil && *r.container(pod).Started
	})
	if is(r.status(pod), corev1.PodReady) {
		t.Error("ready before its probe has succeeded")
	}
	ask.codes["ready"].Store(0)
	r.ready(pod)

	// Another controller takes the pod over, and it stays ready.
	r.restart()
	r.mu.Lock()
	before := len(r.told)
	r.mu.Unlock()
	now, _, _ := r.pods.GetByKey("default/web")
	_ = r.CreatePod(t.Context(), now.(*corev1.Pod))
	r.until("the probe goes on", func() bool {
		calls := len(r.cluster.Calls("Inside.Exec"))
		time.Sleep(1200 * time.Millisecond)
		return len(r.cluster.Calls("Inside.Exec")) > calls
	})
	r.mu.Lock()
	for _, told := range r.told[before:] {
		if !is(told.Status, corev1.PodReady) {
			t.Errorf("not ready after the controller restarted: %+v", told.Status)
		}
	}
	r.mu.Unlock()

	ask.codes["ready"].Store(1)
	r.until("it is not ready", func() bool { return !is(r.status(pod), corev1.PodReady) })
	if got := r.container(pod); got.RestartCount != 0 || got.State.Running == nil {
		t.Errorf("a readiness probe restarted it: %+v", got)
	}
}

// A machine whose agent was taken away is looked at when its probes get no answer, and not only a minute later.
func TestReadinessWithoutTheAgent(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	pod := podOf("web", func(p *corev1.Pod) {
		p.Spec.Containers[0].ReadinessProbe = &corev1.Probe{PeriodSeconds: 1, FailureThreshold: 2, ProbeHandler: corev1.ProbeHandler{
			TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromInt32(8080)}}}
	})
	r.create(pod)
	r.ready(pod)
	if _, err := r.api.Inside.Services(t.Context(), &insidepb.ServicesRequest{Machine: r.machineOf(pod).GetId()}); err != nil {
		t.Fatal(err)
	}
	r.until("it is not ready", func() bool { return !is(r.status(pod), corev1.PodReady) })
	if got := r.container(pod); got.RestartCount != 0 || got.State.Running == nil {
		t.Errorf("the container was disturbed: %+v", got)
	}
}

func TestLivenessProbe(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	ask := r.commands("live")
	pod := podOf("web", func(p *corev1.Pod) {
		p.Spec.TerminationGracePeriodSeconds = proto.Int64(9)
		p.Spec.Containers[0].LivenessProbe = probeBy("live")
		p.Spec.Containers[0].LivenessProbe.TerminationGracePeriodSeconds = proto.Int64(4)
	})
	r.create(pod)
	r.ready(pod)
	id := r.machines()[0].Id

	ask.codes["live"].Store(1)
	r.happened("Normal Killing Container main will be restarted: Liveness probe failed: the command exited with code 1")
	r.until("it was started again", func() bool { return r.container(pod).RestartCount == 1 })
	if got := r.cluster.Calls("Machine.Stop")[0].Request.(*machinepb.StopRequest); got.GetGrace() != 4 || got.GetForce() {
		t.Errorf("stopped with %v, and the probe gives it 4 s", got)
	}
	end := r.container(pod).LastTerminationState.Terminated
	if end == nil || end.ExitCode != 137 || end.Reason != "Error" || !strings.Contains(end.Message, "Liveness probe failed") ||
		end.StartedAt.IsZero() || end.FinishedAt.IsZero() {
		t.Errorf("its last run ended as %+v", end)
	}
	// It fails again, and has to wait this time.
	r.happened("Warning BackOff Back-off restarting failed container main in pod web_default")
	r.until("it waits", func() bool { return waits(r.status(pod)) == reasonCrashLoop })
	if status := r.status(pod); status.Phase != corev1.PodRunning || is(status, corev1.PodReady) {
		t.Errorf("status while it waits: %+v", status)
	}
	ask.codes["live"].Store(0)
	r.until("it runs well", func() bool { return is(r.status(pod), corev1.PodReady) && r.container(pod).RestartCount == 2 })
	if left := r.machines(); len(left) != 1 || left[0].Id != id {
		t.Errorf("%d machines, and not the first alone", len(left))
	}
	if r.gone(pod); r.DeletePod(t.Context(), pod) != nil {
		t.Error("it is not deleted")
	}
	r.nothingLeft()
}

func TestLivenessProbeOfAPodThatIsNeverRestarted(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	ask := r.commands("live")
	ask.codes["live"].Store(1)
	pod := podOf("job", func(p *corev1.Pod) {
		p.Spec.RestartPolicy = corev1.RestartPolicyNever
		p.Spec.Containers[0].LivenessProbe = probeBy("live")
	})
	r.create(pod)
	r.until("it is Failed", func() bool { return r.status(pod).Phase == corev1.PodFailed })
	if end := r.container(pod).State.Terminated; end == nil || end.Reason != "Error" || !strings.Contains(end.Message, "Liveness probe failed") {
		t.Errorf("ended as %+v", end)
	}
	if starts := r.cluster.Calls("Machine.Start"); len(starts) != 0 {
		t.Errorf("%d starts", len(starts))
	}
}

// Nobody but the cluster itself knows of these ends, also when no controller ran meanwhile.
func TestAMachineStoppedBySomebody(t *testing.T) {
	for _, c := range []struct {
		name   string
		policy corev1.RestartPolicy
		end    func(*rig, string)
		again  bool
	}{
		{"always", corev1.RestartPolicyAlways, nil, true},
		{"on failure", corev1.RestartPolicyOnFailure, nil, true},
		{"on failure, and it ended well", corev1.RestartPolicyOnFailure, func(r *rig, id string) { r.cluster.EndCommand(id, 0) }, false},
		{"never", corev1.RestartPolicyNever, nil, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			r := newRig(t)
			pod := podOf("web", func(p *corev1.Pod) { p.Spec.RestartPolicy = c.policy })
			r.create(pod)
			r.ready(pod)
			id, _ := r.Machine("default", "web")
			r.stopNow()
			if c.end != nil {
				c.end(r, id)
			} else if _, err := r.api.Machine.Stop(t.Context(), &machinepb.StopRequest{Machine: id, Force: proto.Bool(true)}); err != nil {
				t.Fatal(err)
			}
			r.restart()
			if !c.again {
				r.until("it ended", func() bool {
					return r.status(pod).Phase == corev1.PodFailed || r.status(pod).Phase == corev1.PodSucceeded
				})
				return
			}
			r.until("it was started again", func() bool { return is(r.status(pod), corev1.PodReady) && r.container(pod).RestartCount == 1 })
		})
	}
}

// A start that the cluster calls off is tried again, and later each time.
func TestAStartThatFails(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	pod := podOf("web")
	r.create(pod)
	r.ready(pod)
	r.cluster.FailNext("Machine.Start", fakecontrol.NoRoom("no worker has 1 GiB"), 2)
	if _, err := r.api.Machine.Stop(t.Context(), &machinepb.StopRequest{Machine: r.machines()[0].Id, Force: proto.Bool(true)}); err != nil {
		t.Fatal(err)
	}
	r.until("it was started again", func() bool { return is(r.status(pod), corev1.PodReady) && r.container(pod).RestartCount == 1 })
}

func TestAnAgentThatHangs(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	pod := podOf("web", func(p *corev1.Pod) {
		p.Spec.Containers[0].LivenessProbe = &corev1.Probe{
			ProbeHandler:  corev1.ProbeHandler{TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromInt32(80)}},
			PeriodSeconds: 1, FailureThreshold: 1,
		}
	})
	r.create(pod)
	r.ready(pod)
	r.probeHangs.Store(true) // and it answers other calls
	r.happened("Warning Unhealthy Liveness probe failed: the container could not be asked")
	r.happened("Warning Unhealthy Liveness probe failed: the container could not be asked") // it was probed anew
	if stops := r.cluster.Calls("Machine.Stop"); len(stops) != 0 {
		t.Fatalf("%d stops of a machine whose agent answers", len(stops))
	}
	r.hangs.Store(true)
	r.happened("Normal Killing Container main will be restarted")
	r.hangs.Store(false)
	r.probeHangs.Store(false)
	r.until("it was started again", func() bool { return is(r.status(pod), corev1.PodReady) && r.container(pod).RestartCount >= 1 })
}

func TestHooks(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	begin, stop := make(chan struct{}), make(chan struct{})
	r.cluster.OnExec(func(ctx context.Context, command fakecontrol.Command) (fakecontrol.Ran, error) {
		for name, wait := range map[string]chan struct{}{"begin": begin, "stop": stop} {
			if command.Args[0] == name {
				select {
				case <-wait:
				case <-ctx.Done():
				}
			}
		}
		return fakecontrol.Ran{}, nil
	})
	ran := func(name string) bool {
		return slices.ContainsFunc(r.cluster.Calls("Inside.Exec"), func(c fakecontrol.Call) bool {
			start, ok := c.Request.(*insidepb.ExecRequest)
			return ok && slices.Equal(start.GetStart().GetExec().GetCommand(), []string{name})
		})
	}
	pod := podOf("web", func(p *corev1.Pod) {
		p.Spec.Containers[0].Lifecycle = &corev1.Lifecycle{PostStart: hookBy("begin"), PreStop: hookBy("stop")}
	})
	r.create(pod)
	r.until("its first hook runs", func() bool { return ran("begin") && r.status(pod).Phase == corev1.PodRunning })
	if is(r.status(pod), corev1.PodReady) {
		t.Error("ready before its postStart hook has ended")
	}
	close(begin)
	r.ready(pod)
	r.gone(pod)
	_ = r.DeletePod(t.Context(), pod)
	r.until("its last hook runs", func() bool { return ran("stop") })
	time.Sleep(20 * time.Millisecond)
	if stops := r.cluster.Calls("Machine.Stop"); len(stops) != 0 {
		t.Errorf("%d stops before the hook has ended", len(stops))
	}
	if !is(r.status(pod), corev1.PodReady) {
		t.Error("not ready any more while it still serves")
	}
	close(stop)
	r.nothingLeft()
}

func TestHooksThatFail(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	ask := r.commands("begin")
	ask.codes["begin"].Store(1)
	pod := podOf("web", func(p *corev1.Pod) {
		p.Spec.TerminationGracePeriodSeconds = proto.Int64(1)
		p.Spec.Containers[0].Lifecycle = &corev1.Lifecycle{
			PostStart: hookBy("begin"), PreStop: &corev1.LifecycleHandler{Sleep: &corev1.SleepAction{Seconds: 60}},
		}
	})
	r.create(pod)
	r.happened("Warning FailedPostStartHook PostStartHook failed: the command exited with code 1")
	ask.codes["begin"].Store(0)
	r.happened("Warning FailedPreStopHook")
	r.ready(pod)
	if got := r.container(pod).RestartCount; got != 1 {
		t.Errorf("%d restarts", got)
	}
	// The hook took all of the grace, and the command still gets a moment to stop.
	if stop := r.cluster.Calls("Machine.Stop")[0].Request.(*machinepb.StopRequest); stop.GetForce() || stop.GetGrace() != uint64(leastGrace.Seconds()) {
		t.Errorf("stopped with %v", stop)
	}
}

func TestCrashes(t *testing.T) {
	at := time.Unix(1000, 0)
	var c crashes
	for i, step := range []struct{ ran, want time.Duration }{
		{0, 0}, {time.Second, 10 * time.Second}, {time.Second, 20 * time.Second}, {9 * time.Minute, 40 * time.Second},
		{time.Second, 80 * time.Second}, {time.Second, 160 * time.Second}, {time.Second, 5 * time.Minute}, {time.Second, 5 * time.Minute},
		{10*time.Minute + time.Second, 0}, {time.Second, 10 * time.Second},
	} {
		at = at.Add(step.ran)
		if got := c.next(at, crashFirst, crashMost); got != step.want {
			t.Errorf("end %d: it waits %s, want %s", i, got, step.want)
		}
		at = at.Add(step.want)
	}
}

type session struct {
	in       io.Reader
	out, err bytes.Buffer
}

type sink struct{ *bytes.Buffer }

func (sink) Close() error { return nil }

func (s *session) TTY() bool                   { return false }
func (s *session) Stdin() io.Reader            { return s.in }
func (s *session) Stdout() io.WriteCloser      { return sink{&s.out} }
func (s *session) Stderr() io.WriteCloser      { return sink{&s.err} }
func (s *session) Resize() <-chan api.TermSize { return nil }

func TestKubeletCalls(t *testing.T) {
	r := newRig(t)
	var command fakecontrol.Command
	r.cluster.OnExec(func(_ context.Context, given fakecontrol.Command) (fakecontrol.Ran, error) {
		command = given
		return fakecontrol.Ran{Output: []byte("out"), Code: 7}, nil
	})
	pod := podOf("web", func(p *corev1.Pod) {
		p.Spec.Containers[0].WorkingDir = "/srv"
		p.Spec.SecurityContext = &corev1.PodSecurityContext{RunAsUser: proto.Int64(1000)}
	})
	r.create(pod)
	r.ready(pod)
	id := r.machines()[0].Id

	attach := &session{}
	err := r.RunInContainer(t.Context(), "default", "web", "main", []string{"ls"}, attach)
	if code, ok := err.(utilexec.CodeExitError); !ok || code.Code != 7 || attach.out.String() != "out" {
		t.Errorf("exec gives %#v and %q", err, attach.out.String())
	}
	if command.Machine != id || command.Cwd != "/srv" || command.User != "1000" {
		t.Errorf("it ran %+v", command)
	}
	r.cluster.Log(id, insidepb.Line_STREAM_OUTPUT, "hello")
	logs, err := r.GetContainerLogs(t.Context(), "default", "web", "main", api.ContainerLogOpts{})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := io.ReadAll(logs); err != nil || string(got) != "hello\n" {
		t.Errorf("logs %q, %v", got, err)
	}
	for what, err := range map[string]error{
		"exec in another container": r.RunInContainer(t.Context(), "default", "web", "other", []string{"ls"}, attach),
		"exec in another pod":       r.RunInContainer(t.Context(), "default", "none", "main", []string{"ls"}, attach),
		"forward to another pod":    r.PortForward(t.Context(), "default", "none", 80, nil),
	} {
		if !errdefs.IsNotFound(err) {
			t.Errorf("%s: %v", what, err)
		}
	}
	watching, enough := context.WithTimeout(t.Context(), 100*time.Millisecond) // the container goes on
	defer enough()
	if err := r.AttachToContainer(watching, "default", "web", "main", attach); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("attach: %v", err)
	}

	r.cluster.Override("Machine.Start", func(context.Context, proto.Message) (proto.Message, error) { return nil, fakecontrol.NoRoom("full") })
	if _, err := r.api.Machine.Stop(t.Context(), &machinepb.StopRequest{Machine: id, Force: proto.Bool(true)}); err != nil {
		t.Fatal(err)
	}
	r.until("it stopped", func() bool { return r.container(pod).State.Running == nil })
	if err := r.RunInContainer(t.Context(), "default", "web", "main", []string{"ls"}, attach); !errdefs.IsInvalidInput(err) {
		t.Errorf("exec in a container that does not run: %v", err)
	}
	if _, err := r.GetContainerLogs(t.Context(), "default", "web", "main", api.ContainerLogOpts{}); !errdefs.IsNotFound(err) {
		t.Errorf("the logs of a container that waits to be started again: %v", err)
	}
}
