package provider

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/virtual-kubelet/virtual-kubelet/node/api"
	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"

	"github.com/Manuel-dev01/vxlet/agent/guest"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	insidepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/inside"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

// While the command waits for its next start, a look that gets no answer of the agent (a move, a capture, a
// hibernation, a slow agent) must not be taken for a restart.
func TestNoAnswerDuringTheBackOffIsNoRestart(t *testing.T) {
	t.Parallel()
	for name, silent := range map[string]func(*rig, string) func(){
		"paused": func(r *rig, id string) func() {
			if _, err := r.api.Machine.Pause(t.Context(), &machinepb.PauseRequest{Machine: id}); err != nil {
				t.Fatal(err)
			}
			return func() { _, _ = r.api.Machine.Resume(t.Context(), &machinepb.ResumeRequest{Machine: id}) }
		},
		"the agent is slow once": func(r *rig, _ string) func() {
			r.hangs.Store(true)
			r.Wake()
			time.Sleep(agentTime + time.Second)
			return func() { r.hangs.Store(false) }
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := newRig(t)
			pod := podOf("web")
			r.create(pod)
			r.runs(func(runs *guest.Runs) { runs.Begin(time.Now()) })
			r.ready(pod)
			r.runs(func(runs *guest.Runs) { runs.End(time.Now().Add(2*time.Second), 1, 0, "") })
			r.until("it waits", func() bool { return waits(r.status(pod)) == reasonCrashLoop })
			over := silent(r, r.machines()[0].GetId())
			time.Sleep(300 * time.Millisecond)
			if got := r.container(pod); got.RestartCount != 0 || got.State.Running != nil {
				t.Errorf("in the back-off, with no answer: restarts %d, state %+v", got.RestartCount, got.State)
			}
			over()
			r.until("it waits", func() bool { return waits(r.status(pod)) == reasonCrashLoop })
			r.runs(func(runs *guest.Runs) { runs.Begin(time.Now().Add(20 * time.Second)) })
			r.ready(pod)
			if got := r.container(pod); got.RestartCount != 1 {
				t.Errorf("after one restart the count is %d", got.RestartCount)
			}
		})
	}
}

// More restarts than the agent tells of, while no controller runs, after some that were counted.
func TestManyRestartsWhileNoControllerRuns(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	pod := podOf("web")
	r.create(pod)
	r.runs(func(runs *guest.Runs) { runs.Begin(time.Now()) })
	r.ready(pod)
	at := 2
	again := func(n int) {
		r.runs(func(runs *guest.Runs) {
			for range n {
				runs.End(time.Now().Add(time.Duration(at)*time.Second), 1, 0, "")
				runs.Begin(time.Now().Add(time.Duration(at+2) * time.Second))
				at += 4
			}
		})
	}
	for n := range 4 {
		again(1)
		r.until("the restart is counted", func() bool { return r.container(pod).RestartCount == int32(n+1) })
	}
	r.stopNow()
	again(20)
	r.restart()
	r.until("the restarts are counted", func() bool { return r.container(pod).RestartCount > 4 })
	time.Sleep(200 * time.Millisecond)
	if got := r.container(pod).RestartCount; got != 24 {
		t.Errorf("after 24 restarts the count is %d", got)
	}
}

func (r *rig) logOf(name string) (string, error) {
	log, err := r.GetContainerLogs(r.t.Context(), "default", name, "main", api.ContainerLogOpts{})
	if err != nil {
		return "", err
	}
	defer log.Close()
	text, err := io.ReadAll(log)
	return string(text), err
}

// The log of a pod that vxlet itself stops for good, for a liveness probe.
func TestLogOfAPodKilledByItsProbe(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	ask := r.commands("live")
	pod := podOf("job", policy(corev1.RestartPolicyNever), func(p *corev1.Pod) { p.Spec.Containers[0].LivenessProbe = probeBy("live") })
	r.create(pod)
	r.ready(pod)
	r.cluster.Log(r.machines()[0].GetId(), insidepb.Line_STREAM_OUTPUT, "why it hangs")
	ask.codes["live"].Store(1)
	r.until("it is Failed", func() bool { return r.status(pod).Phase == corev1.PodFailed })
	if text, err := r.logOf("job"); err != nil || text != "why it hangs\n" {
		t.Errorf("its log is %q, %v", text, err)
	}
}

// One call that fails must not cost a Job its log.
func TestLogWhenOneCallFails(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	pod := podOf("job", policy(corev1.RestartPolicyNever))
	r.create(pod)
	r.runs(func(runs *guest.Runs) { runs.Begin(time.Now()) })
	r.ready(pod)
	r.cluster.Log(r.machines()[0].GetId(), insidepb.Line_STREAM_OUTPUT, "the result")
	r.cluster.FailNext("Inside.Logs", fakecontrol.OutcomeUnknown("the leader changed"), 1)
	r.runs(func(runs *guest.Runs) { runs.End(time.Now(), 0, 0, ""); runs.Held = true })
	r.until("the machine is stopped", func() bool { return r.machines()[0].GetPhase() == modelpb.Phase_PHASE_STOPPED })
	if text, err := r.logOf("job"); err != nil || text != "the result\n" {
		t.Errorf("its log is %q, %v", text, err)
	}
}

// The command has ended well, and the agent says so, but the pod is deleted before a controller has told.
func TestExitCodeOfAPodThatIsDeleted(t *testing.T) {
	t.Parallel()
	for _, away := range []bool{true, false} {
		t.Run(map[bool]string{true: "ended while no controller ran", false: "ends when it is told to"}[away], func(t *testing.T) {
			t.Parallel()
			r := newRig(t)
			pod := podOf("job", policy(corev1.RestartPolicyNever))
			r.create(pod)
			r.runs(func(runs *guest.Runs) { runs.Begin(time.Now()) })
			r.ready(pod)
			ends := func() { r.runs(func(runs *guest.Runs) { runs.End(time.Now(), 0, 0, ""); runs.Held = true }) }
			id := r.machines()[0].GetId()
			if away {
				r.stopNow()
				ends()
				r.restart()
			} else {
				// As the shim: the command ends at the signal, and the machine is held a second longer.
				r.cluster.Override("Machine.Stop", func(context.Context, proto.Message) (proto.Message, error) {
					ends()
					r.cluster.Override("Machine.Stop", nil)
					time.AfterFunc(time.Second, func() {
						_, _ = r.api.Machine.Stop(context.Background(), &machinepb.StopRequest{Machine: id})
					})
					return &clusterpb.Wanted{Machine: id}, nil
				})
			}
			now, _, _ := r.pods.GetByKey("default/job")
			_ = r.DeletePod(t.Context(), now.(*corev1.Pod))
			r.until("the pod ended", func() bool { return r.container(pod).State.Terminated != nil })
			if end, phase := r.container(pod).State.Terminated, r.status(pod).Phase; end.ExitCode != 0 || phase != corev1.PodSucceeded {
				t.Errorf("a command that ended with 0 is %s with %+v", phase, end)
			}
		})
	}
}

// The machine boots anew, as after the loss of its worker, and the first run ends before anyone looks.
func TestRebootIsCounted(t *testing.T) {
	t.Parallel()
	for _, quick := range []bool{false, true} {
		t.Run(map[bool]string{false: "no controller", true: "no controller, and the command ends at once"}[quick], func(t *testing.T) {
			t.Parallel()
			r := newRig(t)
			pod := podOf("web")
			r.create(pod)
			r.runs(func(runs *guest.Runs) { runs.Begin(time.Now()) })
			r.ready(pod)
			r.stopNow()
			id := r.machines()[0].GetId()
			if _, err := r.api.Machine.Stop(t.Context(), &machinepb.StopRequest{Machine: id, Force: proto.Bool(true)}); err != nil {
				t.Fatal(err)
			}
			r.until("it stopped", func() bool { return r.machines()[0].GetPhase() == modelpb.Phase_PHASE_STOPPED })
			if _, err := r.api.Machine.Start(t.Context(), &machinepb.StartRequest{Machine: id}); err != nil {
				t.Fatal(err)
			}
			r.until("it runs", func() bool { return r.machines()[0].GetPhase() == modelpb.Phase_PHASE_RUNNING })
			r.runs(func(runs *guest.Runs) { runs.Begin(time.Now().Add(5 * time.Second)) })
			if quick {
				r.runs(func(runs *guest.Runs) {
					runs.End(time.Now().Add(6*time.Second), 1, 0, "")
					runs.Begin(time.Now().Add(8 * time.Second))
				})
			}
			want := int32(1)
			if quick {
				want = 2
			}
			r.restart()
			time.Sleep(time.Second)
			if got := r.container(pod); got.RestartCount != want {
				t.Errorf("the count is %d, want %d", got.RestartCount, want)
			}
		})
	}
}

// What a controller that was killed while it kept a log leaves behind.
func TestDraftsOfLogsAreRemoved(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	r.stopNow() // it looks for drafts too, and could take this one before its time is set
	r.workers.Wait()
	draft := filepath.Join(r.LogDir, ".log-123")
	if err := os.WriteFile(draft, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-time.Minute) // a clock may not tell now from the restart
	if err := os.Chtimes(draft, old, old); err != nil {
		t.Fatal(err)
	}
	r.restart()
	r.until("it is removed", func() bool { _, err := os.Stat(draft); return os.IsNotExist(err) })
}

// The pod's own start script empties /run, as many do. The command goes on, and so must the pod.
func TestRunsFileRemovedByThePod(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	pod := podOf("web")
	r.create(pod)
	r.runs(func(runs *guest.Runs) { runs.Begin(time.Now()) })
	r.ready(pod)
	r.runs(func(runs *guest.Runs) { *runs = guest.Runs{Boot: "none"} }) // which reads as no file at all
	r.Wake()
	time.Sleep(3 * time.Second)
	if !is(r.status(pod), corev1.PodReady) {
		t.Errorf("not ready any more, though its command runs: %+v", r.status(pod).Conditions)
	}
}

// The agent says when the command ended. A controller that was away meanwhile must tell that, and not when it looked.
func TestTimesOfARunThatEndedWhileNoControllerRan(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	pod := podOf("job", policy(corev1.RestartPolicyNever))
	r.create(pod)
	r.runs(func(runs *guest.Runs) { runs.Begin(time.Now()) })
	r.ready(pod)
	r.stopNow()
	ended := time.Now()
	r.runs(func(runs *guest.Runs) { runs.End(ended, 0, 0, ""); runs.Held = true })
	time.Sleep(4 * time.Second)
	r.restart()
	r.until("it has ended", func() bool { return r.status(pod).Phase == corev1.PodSucceeded })
	if end := r.container(pod).State.Terminated; end.FinishedAt.Sub(ended) > 2*time.Second {
		t.Errorf("it ended at %v, and Kubernetes is told %v", ended, end.FinishedAt)
	}
}

// A command that fails without a last word has the end of its log for one, when the pod asks for it.
func TestTheLogAsALastWord(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name   string
		policy corev1.TerminationMessagePolicy
		code   int32
		want   string
	}{
		{"failed", corev1.TerminationMessageFallbackToLogsOnError, 1, "no such table"},
		{"done", corev1.TerminationMessageFallbackToLogsOnError, 0, ""},
		{"not asked for", corev1.TerminationMessageReadFile, 1, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			r := newRig(t)
			pod := podOf("job", policy(corev1.RestartPolicyNever), func(p *corev1.Pod) { p.Spec.Containers[0].TerminationMessagePolicy = c.policy })
			r.create(pod)
			r.until("there is a machine", func() bool { return len(r.machines()) == 1 })
			r.cluster.Log(r.machines()[0].GetId(), insidepb.Line_STREAM_OUTPUT, "no such table")
			r.runs(func(runs *guest.Runs) { ran(-1, 0, c.code, 0)(runs); runs.Held = true })
			r.until("the pod has ended", func() bool { return r.container(pod).State.Terminated != nil })
			if got := r.container(pod).State.Terminated.Message; got != c.want {
				t.Errorf("its last word is %q, want %q", got, c.want)
			}
		})
	}
}
