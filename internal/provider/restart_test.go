package provider

import (
	"context"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"

	"github.com/Manuel-dev01/vxlet/agent/guest"
	"github.com/Manuel-dev01/vxlet/agent/guest/guesttest"
	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

// newInPlaceRig has shims that can start their command again in the machine, and an init that starts the shims again a
// second after they ended.
func newInPlaceRig(t *testing.T) *rig {
	r := newRig(t)
	r.boots = func(m *guesttest.Machine) {
		begin := func() { m.Runs(func(runs *guest.Runs) { runs.InPlace, runs.Left = true, ""; runs.Begin(time.Now()) }) }
		begin()
		go func() {
			for sleep(t.Context(), 5*time.Millisecond) {
				status, err := m.Status(t.Context(), &agentv1.StatusRequest{})
				if err != nil {
					continue
				}
				if runs := status.GetRuns(); len(runs) > 0 && runs[len(runs)-1].GetEndedUnixMs() != 0 && !status.GetMainHeld() {
					if ended := time.UnixMilli(runs[len(runs)-1].GetEndedUnixMs()); time.Since(ended) > 1100*time.Millisecond {
						begin()
					}
				}
			}
		}()
	}
	return r
}

// machineRestarts gives how often a machine was told to stop and to start.
func (r *rig) machineRestarts() (stops, starts int) {
	return len(r.cluster.Calls("Machine.Stop")), len(r.cluster.Calls("Machine.Start"))
}

func TestLivenessProbeRestartsInTheMachine(t *testing.T) {
	t.Parallel()
	for _, policy := range []corev1.RestartPolicy{corev1.RestartPolicyAlways, corev1.RestartPolicyOnFailure} {
		t.Run(string(policy), func(t *testing.T) {
			t.Parallel()
			r := newInPlaceRig(t)
			var sick atomic.Bool
			var goodbyes, hellos atomic.Int32
			r.cluster.OnExec(func(_ context.Context, command fakecontrol.Command) (fakecontrol.Ran, error) {
				switch {
				case slices.Contains(command.Args, "alive") && sick.Load():
					return fakecontrol.Ran{Code: 1}, nil
				case slices.Contains(command.Args, "goodbye"):
					goodbyes.Add(1)
					sleep(t.Context(), 300*time.Millisecond) // the run goes on meanwhile, and nothing is begun with it
					r.Wake()
				case slices.Contains(command.Args, "hello"):
					hellos.Add(1)
				}
				return fakecontrol.Ran{}, nil
			})
			pod := podOf("web", func(p *corev1.Pod) {
				p.Spec.RestartPolicy = policy
				p.Spec.Containers[0].LivenessProbe = probeBy("alive")
				p.Spec.Containers[0].Lifecycle = &corev1.Lifecycle{PreStop: hookBy("goodbye"), PostStart: hookBy("hello")}
			})
			r.create(pod)
			r.ready(pod)
			id, address := r.machines()[0].GetId(), r.status(pod).PodIP

			r.killFails.Store(1) // the way to the agent is cut for a moment
			sick.Store(true)
			r.happened("Normal Killing Container main will be restarted: Liveness probe failed")
			r.until("it ends", func() bool { return waits(r.status(pod)) == reasonCrashLoop })
			if status := r.status(pod); is(status, corev1.PodReady) || status.Phase != corev1.PodRunning {
				t.Errorf("between two runs: %+v", status)
			}
			sick.Store(false)
			r.until("it runs again", func() bool { return r.container(pod).RestartCount == 1 && is(r.status(pod), corev1.PodReady) })
			if end := r.container(pod).LastTerminationState.Terminated; end == nil || end.ExitCode != 143 || end.Reason != "Error" {
				t.Errorf("its last run ended as %+v", end)
			}
			if stops, starts := r.machineRestarts(); stops+starts > 0 {
				t.Errorf("the machine was stopped %d times and started %d times", stops, starts)
			}
			if got := r.machines(); len(got) != 1 || got[0].GetId() != id || r.status(pod).PodIP != address {
				t.Errorf("it is another machine: %v", got)
			}
			if goodbyes.Load() != 1 || hellos.Load() != 2 {
				t.Errorf("the preStop hook ran %d times and the postStart hook %d times", goodbyes.Load(), hellos.Load())
			}

			// Again, and an event tells that it waits. A controller that starts meanwhile counts nothing twice.
			sick.Store(true)
			r.happened("Warning BackOff Back-off restarting failed container main in pod web_default")
			sick.Store(false)
			r.restart()
			now, _, _ := r.pods.GetByKey("default/web")
			_ = r.CreatePod(t.Context(), now.(*corev1.Pod))
			r.until("it runs again", func() bool { return r.container(pod).RestartCount == 2 && is(r.status(pod), corev1.PodReady) })
			if stops, starts := r.machineRestarts(); stops+starts > 0 {
				t.Errorf("the machine was stopped %d times and started %d times", stops, starts)
			}
		})
	}
}

// A postStart hook that fails has the container started again in its machine as well.
func TestPostStartFailsInTheMachine(t *testing.T) {
	t.Parallel()
	r := newInPlaceRig(t)
	ask := r.commands("hello")
	ask.codes["hello"].Store(1)
	pod := podOf("web", func(p *corev1.Pod) { p.Spec.Containers[0].Lifecycle = &corev1.Lifecycle{PostStart: hookBy("hello")} })
	r.create(pod)
	r.happened("Normal Killing Container main will be restarted: its postStart hook failed")
	ask.codes["hello"].Store(0)
	r.until("it runs again", func() bool { return r.container(pod).RestartCount == 1 && is(r.status(pod), corev1.PodReady) })
	if stops, starts := r.machineRestarts(); stops+starts > 0 {
		t.Errorf("the machine was stopped %d times and started %d times", stops, starts)
	}
}

// When something of the run is left, the machine is started again, and the container has had its preStop hook by then.
func TestMachineRestartsWhenSomethingIsLeft(t *testing.T) {
	t.Parallel()
	r := newInPlaceRig(t)
	boots := r.boots
	r.boots = func(m *guesttest.Machine) { m.Leaves("2 processes do not end"); boots(m) }
	var sick atomic.Bool
	var goodbyes atomic.Int32
	r.cluster.OnExec(func(_ context.Context, command fakecontrol.Command) (fakecontrol.Ran, error) {
		if slices.Contains(command.Args, "alive") && sick.Load() {
			return fakecontrol.Ran{Code: 1}, nil
		} else if slices.Contains(command.Args, "goodbye") {
			goodbyes.Add(1)
			sick.Store(false)
		}
		return fakecontrol.Ran{}, nil
	})
	pod := podOf("web", func(p *corev1.Pod) {
		p.Spec.Containers[0].LivenessProbe = probeBy("alive")
		p.Spec.Containers[0].Lifecycle = &corev1.Lifecycle{PreStop: hookBy("goodbye")}
	})
	r.create(pod)
	r.ready(pod)
	sick.Store(true)
	r.until("the machine was started again", func() bool { _, starts := r.machineRestarts(); return starts == 1 })
	r.until("it runs again", func() bool { return r.container(pod).RestartCount == 1 && is(r.status(pod), corev1.PodReady) })
	if goodbyes.Load() != 1 {
		t.Errorf("the preStop hook ran %d times", goodbyes.Load())
	}
	time.Sleep(300 * time.Millisecond)
	if got := r.container(pod); got.RestartCount != 1 {
		t.Errorf("one restart counts as %d", got.RestartCount)
	}
}

// A pod that is never restarted has its machine stopped, whatever its agent can do.
func TestNeverRestartedInTheMachine(t *testing.T) {
	t.Parallel()
	r := newInPlaceRig(t)
	ask := r.commands("alive")
	pod := podOf("job", policy(corev1.RestartPolicyNever), func(p *corev1.Pod) { p.Spec.Containers[0].LivenessProbe = probeBy("alive") })
	r.create(pod)
	r.ready(pod)
	ask.codes["alive"].Store(1)
	r.until("it is Failed", func() bool { return r.status(pod).Phase == corev1.PodFailed })
	if end := r.container(pod).State.Terminated; end == nil || !strings.Contains(end.Message, "Liveness probe failed") {
		t.Errorf("ended as %+v", end)
	}
	if _, starts := r.machineRestarts(); starts > 0 {
		t.Error("it was started again")
	}
}

// The agent of a pod that was made before says nothing of it, and the configuration of one does not have the stop signal.
func TestRestartsInPlaceOnlyWhereItIsKnown(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name    string
		says    bool
		config  agentv1.Config
		machine *string
		want    bool
	}{
		{"all is known", true, agentv1.Config{StopSignal: "SIGQUIT"}, proto.String("SIGQUIT"), true},
		{"no signal of its own", true, agentv1.Config{}, nil, true},
		{"the shim does its own cleaning", true, agentv1.Config{Main: &agentv1.ConfigContainer{StopSignal: "SIGQUIT"}}, proto.String("SIGQUIT"), true},
		{"an old agent", false, agentv1.Config{StopSignal: "SIGQUIT"}, proto.String("SIGQUIT"), false},
		{"an old configuration", true, agentv1.Config{}, proto.String("SIGQUIT"), false},
	} {
		machine := &clusterpb.Placed{Inside: &modelpb.Inside{Run: &modelpb.Run{StopSignal: c.machine}}}
		if got := restartsInPlace(&agentv1.PodStatus{RestartsInPlace: c.says}, c.config, machine); got != c.want {
			t.Errorf("%s: %v", c.name, got)
		}
	}
}
