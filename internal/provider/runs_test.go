package provider

import (
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/virtual-kubelet/virtual-kubelet/node/api"
	corev1 "k8s.io/api/core/v1"

	"github.com/Manuel-dev01/vxlet/agent/guest"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"

	insidepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/inside"
)

func policy(is corev1.RestartPolicy) func(*corev1.Pod) {
	return func(p *corev1.Pod) { p.Spec.RestartPolicy = is }
}

// runs has the shim of the only machine say something of its command.
func (r *rig) runs(change func(*guest.Runs)) {
	r.t.Helper()
	var of any
	r.until("the machine has an agent", func() (ok bool) {
		if all := r.machines(); len(all) > 0 {
			of, ok = r.agents.Load(all[0].GetId())
		}
		return ok
	})
	of.(inGuest).Runs(change)
}

// ran is a run that began and ended some seconds from now.
func ran(began, ended int, code, signal int32) func(*guest.Runs) {
	return func(runs *guest.Runs) {
		runs.Begin(time.Now().Add(time.Duration(began) * time.Second))
		runs.End(time.Now().Add(time.Duration(ended)*time.Second), code, signal, "")
	}
}

func TestExitCodeOfAPodThatIsNotStartedAgain(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name         string
		policy       corev1.RestartPolicy
		code, signal int32
		phase        corev1.PodPhase
		reason       string
	}{
		{"done", corev1.RestartPolicyNever, 0, 0, corev1.PodSucceeded, "Completed"},
		{"failed", corev1.RestartPolicyNever, 3, 0, corev1.PodFailed, "Error"},
		{"killed", corev1.RestartPolicyNever, 137, 9, corev1.PodFailed, "Error"},
		{"job", corev1.RestartPolicyOnFailure, 0, 0, corev1.PodSucceeded, "Completed"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			r := newRig(t)
			pod := podOf("job", policy(c.policy))
			r.create(pod)
			r.runs(func(runs *guest.Runs) { runs.Begin(time.Now()) })
			r.ready(pod)
			r.cluster.Log(r.machines()[0].GetId(), insidepb.Line_STREAM_OUTPUT, "the last words")

			r.runs(func(runs *guest.Runs) {
				runs.End(time.Now(), c.code, c.signal, "")
				runs.Held = true
			})
			r.until("it has ended", func() bool { return r.status(pod).Phase == c.phase })
			got := r.container(pod)
			if end := got.State.Terminated; end == nil || end.ExitCode != c.code || end.Reason != c.reason || end.FinishedAt.IsZero() || got.RestartCount != 0 {
				t.Errorf("ended as %+v", got)
			}
			r.until("the machine is stopped", func() bool { return r.machines()[0].GetPhase() == modelpb.Phase_PHASE_STOPPED })

			// Another controller takes it over. It keeps its end, and its log.
			r.restart()
			r.until("the pod is taken up", func() bool { _, err := r.Machine("default", "job"); return err == nil })
			if got := r.container(pod).State.Terminated; got == nil || got.ExitCode != c.code {
				t.Errorf("after a restart it ended as %+v", got)
			}
			log, err := r.GetContainerLogs(t.Context(), "default", "job", "main", api.ContainerLogOpts{})
			if err != nil {
				t.Fatal(err)
			}
			if text, err := io.ReadAll(log); err != nil || string(text) != "the last words\n" {
				t.Errorf("its log is %q, %v", text, err)
			}

			now, _, _ := r.pods.GetByKey("default/job")
			_ = r.DeletePod(t.Context(), now.(*corev1.Pod))
			r.gone(pod)
			r.until("its log is gone", func() bool { left, _ := os.ReadDir(r.LogDir); return len(left) == 0 })
		})
	}
}

// The end is known to the machine alone until Kubernetes has it.
func TestExitCodeWhileNoControllerRuns(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	pod := podOf("job", policy(corev1.RestartPolicyNever))
	r.create(pod)
	r.runs(func(runs *guest.Runs) { runs.Begin(time.Now()) })
	r.ready(pod)
	r.stopNow()
	r.runs(func(runs *guest.Runs) { runs.End(time.Now(), 5, 0, ""); runs.Held = true })
	time.Sleep(100 * time.Millisecond)
	if phase := r.machines()[0].GetPhase(); phase != modelpb.Phase_PHASE_RUNNING {
		t.Fatalf("the machine is %v", phase)
	}
	r.restart()
	r.until("it has failed", func() bool { return r.status(pod).Phase == corev1.PodFailed })
	if end := r.container(pod).State.Terminated; end == nil || end.ExitCode != 5 {
		t.Errorf("ended as %+v", end)
	}
}

func TestRestartsOfTheCommandAreCounted(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	pod := podOf("web")
	r.create(pod)
	r.runs(func(runs *guest.Runs) { runs.Begin(time.Now()) })
	r.ready(pod)
	if got := r.container(pod); got.RestartCount != 0 {
		t.Fatalf("the first run counts as a restart: %+v", got)
	}

	r.runs(func(runs *guest.Runs) { runs.End(time.Now().Add(2*time.Second), 1, 0, "") })
	r.until("it waits", func() bool { return waits(r.status(pod)) == reasonCrashLoop })
	if status := r.status(pod); is(status, corev1.PodReady) || status.Phase != corev1.PodRunning || r.container(pod).RestartCount != 0 {
		t.Errorf("while it waits: %+v", status)
	}
	if end := r.container(pod).LastTerminationState.Terminated; end == nil || end.ExitCode != 1 {
		t.Errorf("the last run ended as %+v", end)
	}

	r.runs(func(runs *guest.Runs) { runs.Begin(time.Now().Add(4 * time.Second)) })
	r.ready(pod)
	r.until("it runs again", func() bool { return r.container(pod).State.Running != nil })
	if got := r.container(pod); got.RestartCount != 1 {
		t.Errorf("after one restart: %+v", got)
	}

	// Two more while no controller is there, and none is counted twice.
	r.stopNow()
	r.runs(func(runs *guest.Runs) { runs.End(time.Now().Add(6*time.Second), 2, 0, "") })
	r.runs(ran(8, 10, 9, 0))
	r.runs(func(runs *guest.Runs) { runs.Begin(time.Now().Add(12 * time.Second)) })
	for range 2 {
		r.restart()
		now, _, _ := r.pods.GetByKey("default/web")
		_ = r.CreatePod(t.Context(), now.(*corev1.Pod))
		r.until("the restarts are counted", func() bool { return r.container(pod).RestartCount == 3 })
		time.Sleep(300 * time.Millisecond)
		if got := r.container(pod); got.RestartCount != 3 || got.LastTerminationState.Terminated.ExitCode != 9 {
			t.Errorf("after three restarts: %+v", got)
		}
	}
}

// A command can end before anybody has asked the agent for the first time.
func TestRestartsBeforeTheFirstLook(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	r.hangs.Store(true)
	pod := podOf("web")
	r.create(pod)
	r.runs(ran(1, 2, 7, 0))
	r.runs(func(runs *guest.Runs) { runs.Begin(time.Now().Add(3 * time.Second)) })
	r.hangs.Store(false)
	r.ready(pod)
	if got := r.container(pod); got.RestartCount != 1 || got.LastTerminationState.Terminated == nil || got.LastTerminationState.Terminated.ExitCode != 7 {
		t.Errorf("got %+v", got)
	}
}

// The machine runs, and the agent has not said a word. As with the kubelet, the pod does not count as running before its
// command has started: whoever sees it run without a readiness probe takes it for ready.
func TestRestartsWhileTheAgentIsSilent(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	r.hangs.Store(true)
	pod := podOf("web")
	r.create(pod)
	r.until("the machine runs", func() bool { return r.status(pod).PodIP != "" })
	time.Sleep(300 * time.Millisecond)
	if got := r.status(pod); got.Phase != corev1.PodPending || got.ContainerStatuses[0].State.Waiting == nil || got.ContainerStatuses[0].State.Waiting.Reason != "ContainerCreating" {
		t.Errorf("told before anything is known of its command: %+v", got)
	}
	r.runs(ran(1, 2, 7, 0))
	r.runs(func(runs *guest.Runs) { runs.Begin(time.Now().Add(3 * time.Second)) })
	r.hangs.Store(false)
	r.ready(pod)
	r.until("the restart is told", func() bool { return r.container(pod).RestartCount == 1 })
	if last := r.container(pod).LastTerminationState.Terminated; last == nil || last.ExitCode != 7 {
		t.Errorf("the run before ended as %+v", last)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, told := range r.told {
		if is := told.Status; is.Phase == corev1.PodRunning && is.ContainerStatuses[0].State.Running != nil && !is.ContainerStatuses[0].Ready {
			t.Errorf("without a readiness probe it was told to run and not to be ready: %+v", is)
		}
	}
}

func TestLogOfAStoppedMachineThatWasNotKept(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	pod := podOf("job", policy(corev1.RestartPolicyNever))
	r.create(pod)
	r.ready(pod)
	r.cluster.EndCommand(r.machines()[0].GetId(), 1) // the agent was not asked
	r.until("it has failed", func() bool { return r.status(pod).Phase == corev1.PodFailed })
	if _, err := r.GetContainerLogs(t.Context(), "default", "job", "main", api.ContainerLogOpts{}); err == nil || !strings.Contains(err.Error(), "not kept") {
		t.Errorf("its log: %v", err)
	}
}
