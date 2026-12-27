package provider

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/Manuel-dev01/vxlet/agent/guest"
	"github.com/Manuel-dev01/vxlet/agent/guest/guesttest"
	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/internal/mapping"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	secretpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/secret"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

// The tests here have no script: the containers besides the main one are run by the agent's own code, with only the
// kernel made up. The main command's shim is played by shims.

// newRealRig is a rig in which the main command of each machine that boots begins once the agent lets it, as with the
// real shim. ready is called with each agent before it is configured.
func newRealRig(t *testing.T, ready ...func(*guesttest.Machine)) *rig {
	r := newRig(t)
	var shims sync.WaitGroup
	t.Cleanup(shims.Wait)
	r.boots = func(m *guesttest.Machine) {
		m.Runs(func(*guest.Runs) {}) // the command has not begun
		for _, one := range ready {
			one(m)
		}
		shims.Go(func() {
			for sleep(t.Context(), 2*time.Millisecond) {
				status, err := m.Status(t.Context(), &agentv1.StatusRequest{})
				if err != nil || len(status.GetRuns()) > 0 || m.Awaits() {
					continue
				}
				if why := status.GetNotReady(); why == "" || why == "the main command has not started" {
					m.Runs(func(runs *guest.Runs) { runs.Begin(time.Now()) })
					return
				}
			}
		})
	}
	return r
}

func ends(container string, codes ...int32) func(*guesttest.Machine) {
	return func(m *guesttest.Machine) { m.ContainerEnds(container, codes...) }
}

// agent is that of the only machine.
func (r *rig) agent() *guesttest.Machine {
	r.t.Helper()
	of, ok := r.agents.Load(r.machines()[0].GetId())
	if !ok {
		r.t.Fatal("the machine has no agent")
	}
	return of.(inGuest).Machine
}

func (r *rig) mainEnds(code int32, held bool) {
	r.agent().Runs(func(runs *guest.Runs) {
		runs.End(time.Now(), code, 0, "")
		runs.Held = held
	})
}

const allRun = "Running: migrate ended 0 ready, proxy runs ready, main runs ready, log runs ready"

func TestRealAgentWithSeveralContainers(t *testing.T) {
	t.Parallel()
	r := newRealRig(t, ends("migrate", 1, 0))
	pod := podOf("web", withOthers)
	r.create(pod)
	all := "Running: migrate ended 0 ready again 1, proxy runs ready, main runs ready, log runs ready"
	r.shows(pod, all)
	r.ready(pod)

	r.agent().EndContainer("log", 3)
	r.shows(pod, all+" again 1")
	if last := statusOf(new(r.status(pod)), "log").LastTerminationState.Terminated; last == nil || last.ExitCode != 3 {
		t.Errorf("the run before ended as %+v", last)
	}
	r.restart()
	r.until("the pod is taken up", func() bool { _, err := r.Machine("default", "web"); return err == nil })
	r.shows(pod, all+" again 1")
	r.ready(pod)

	if err := r.DeletePod(t.Context(), pod); err != nil {
		t.Fatal(err)
	}
	r.nothingLeft()
	r.until("the end is told", func() bool { return r.container(pod).State.Terminated != nil })
	for _, name := range []string{"proxy", "main", "log"} {
		if end := statusOf(new(r.status(pod)), name).State.Terminated; end == nil || end.ExitCode != 143 {
			t.Errorf("%s ended as %+v", name, end)
		}
	}
	if end := statusOf(new(r.status(pod)), "migrate").State.Terminated; end == nil || end.ExitCode != 0 {
		t.Errorf("the init container ended as %+v", end)
	}
}

func TestRealAgentJob(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name      string
		migrate   int32
		main, log int32
		want      string
	}{
		{"done", 0, 0, 0, "Succeeded: migrate ended 0 ready, proxy ended 143, main ended 0, log ended 0"},
		{"failed", 0, 0, 2, "Failed: migrate ended 0 ready, proxy ended 143, main ended 0, log ended 2"},
		{"init failed", 4, 0, 0, "Failed: migrate ended 4, proxy PodInitializing, main PodInitializing, log PodInitializing"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			r := newRealRig(t, ends("migrate", c.migrate))
			pod := podOf("job", policy(corev1.RestartPolicyNever), withOthers)
			r.create(pod)
			if c.migrate == 0 {
				r.shows(pod, allRun)
				r.mainEnds(c.main, true)
				r.shows(pod, "Running: migrate ended 0 ready, proxy runs ready, main ended 0, log runs ready")
				r.agent().EndContainer("log", c.log)
			}
			r.shows(pod, c.want)
			r.until("the machine is stopped", func() bool { return r.machines()[0].GetPhase() == modelpb.Phase_PHASE_STOPPED })
			r.restart()
			r.until("the pod is taken up", func() bool { _, err := r.Machine("default", "job"); return err == nil })
			r.shows(pod, c.want)
			r.gone(pod)
			_ = r.DeletePod(t.Context(), pod)
			r.nothingLeft()
		})
	}
}

// The init containers run while the agent is silent. Nobody may be told that they are through, or that the main
// container runs.
func TestInitContainersWhileTheAgentIsSilent(t *testing.T) {
	t.Parallel()
	r := newRealRig(t) // the init container goes on
	r.hangs.Store(true)
	pod := podOf("web", withOthers)
	r.create(pod)
	r.until("the machine runs", func() bool {
		all := r.machines()
		return len(all) == 1 && all[0].GetPhase() == modelpb.Phase_PHASE_RUNNING
	})
	time.Sleep(300 * time.Millisecond)
	r.hangs.Store(false)
	r.shows(pod, "Pending: migrate runs, proxy PodInitializing, main PodInitializing, log PodInitializing")
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, told := range r.told {
		if main := statusOf(&told.Status, "main"); main != nil && main.State.Running != nil {
			t.Error("told that the main container runs, before the init container has ended")
			break
		}
	}
	for _, told := range r.told {
		if is(told.Status, corev1.PodInitialized) {
			t.Error("told that the pod is initialized, before the init container has ended")
			break
		}
	}
}

// Somebody stops the machine, or its worker is lost, and it starts again: every container was started again.
func TestRestartsOfAllContainersWithTheMachine(t *testing.T) {
	t.Parallel()
	r := newRealRig(t, ends("migrate", 0))
	pod := podOf("web", withOthers)
	r.create(pod)
	r.shows(pod, allRun)
	r.ready(pod)
	time.Sleep(1100 * time.Millisecond) // the times in a status are in seconds
	if _, err := r.api.Machine.Stop(t.Context(), &machinepb.StopRequest{Machine: r.machines()[0].Id, Force: proto.Bool(true)}); err != nil {
		t.Fatal(err)
	}
	r.until("the main container was started again", func() bool {
		main := statusOf(new(r.status(pod)), "main")
		return main != nil && main.RestartCount == 1 && main.State.Running != nil && is(r.status(pod), corev1.PodReady)
	})
	for _, name := range []string{"migrate", "proxy", "log"} {
		if one := statusOf(new(r.status(pod)), name); one.RestartCount != 1 || one.LastTerminationState.Terminated == nil {
			t.Errorf("%s was started again %d times, and ended before as %+v", name, one.RestartCount, one.LastTerminationState.Terminated)
		}
	}
}

// The agent keeps a log for each run, and starts a container that failed at once. The last word is that of the run
// that failed.
func TestLastWordOfAContainerThatRunsAgain(t *testing.T) {
	t.Parallel()
	r := newRealRig(t, ends("migrate", 0), ends("log", 3))
	r.cluster.OnExec(func(ctx context.Context, command fakecontrol.Command) (fakecontrol.Ran, error) {
		if !slices.Contains(command.Args, "logs") || !slices.Contains(command.Args, "--container=log") {
			return fakecontrol.Ran{}, nil
		}
		of, _ := r.agents.Load(command.Machine)
		status, err := of.(inGuest).Machine.Status(ctx, &agentv1.StatusRequest{})
		if err != nil {
			return fakecontrol.Ran{}, err
		}
		for _, one := range status.GetContainers() { // as agent/logs.go has it: one run's lines, by its place from the newest
			if at := len(one.GetRuns()) - 1; one.GetName() == "log" && at >= 0 {
				for _, arg := range command.Args {
					if back, is := strings.CutPrefix(arg, "--run=-"); is {
						var n int
						_, _ = fmt.Sscan(back, &n)
						at -= n
					}
				}
				if at < 0 {
					return fakecontrol.Ran{Code: 1}, nil
				}
				line := fmt.Sprintf("%s stdout F words of run %d\n", time.UnixMilli(one.GetRuns()[at].GetStartedUnixMs()).UTC().Format(time.RFC3339Nano), at)
				return fakecontrol.Ran{Output: []byte(line)}, nil
			}
		}
		return fakecontrol.Ran{}, nil
	})
	pod := podOf("web", withOthers, func(p *corev1.Pod) {
		p.Spec.Containers[1].TerminationMessagePolicy = corev1.TerminationMessageFallbackToLogsOnError
	})
	r.create(pod)
	r.shows(pod, allRun+" again 1")
	r.ready(pod)
	if last := statusOf(new(r.status(pod)), "log").LastTerminationState.Terminated; last == nil || last.Message != "words of run 0" {
		t.Errorf("the run that failed ended as %+v", last)
	}
}

// The agent stops the main command of a pod with several containers, so it has to know with what.
func TestStopSignalOfTheMainContainerOfSeveral(t *testing.T) {
	t.Parallel()
	r := newRealRig(t, ends("migrate", 0))
	pod := podOf("web", withOthers, func(p *corev1.Pod) {
		p.Spec.OS = &corev1.PodOS{Name: corev1.Linux}
		p.Spec.Containers[0].Lifecycle = &corev1.Lifecycle{StopSignal: new(corev1.SIGQUIT)}
	})
	r.create(pod)
	r.shows(pod, allRun)
	config, _ := mapping.AgentConfig(r.machines()[0])
	if config.StopSignal != "SIGQUIT" {
		t.Errorf("the agent is told to stop the main container with %q", config.StopSignal)
	}
}

// Labels and tokens in files change also while an init container runs, which can take hours.
func TestFilesAreRenewedWhileAnInitContainerRuns(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name string
		ends []func(*guesttest.Machine)
		want string
	}{
		{"all run", []func(*guesttest.Machine){ends("migrate", 0)}, allRun},
		{"init container runs", nil, "Pending: migrate runs, proxy PodInitializing, main PodInitializing, log PodInitializing"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			r := newRealRig(t, c.ends...)
			pod := podOf("web", withOthers, func(p *corev1.Pod) {
				p.Labels = map[string]string{"team": "first"}
				p.Spec.Volumes = append(p.Spec.Volumes, corev1.Volume{Name: "about", VolumeSource: corev1.VolumeSource{DownwardAPI: &corev1.DownwardAPIVolumeSource{
					Items: []corev1.DownwardAPIVolumeFile{{Path: "labels", FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.labels"}}},
				}}})
				p.Spec.InitContainers[0].VolumeMounts = []corev1.VolumeMount{{Name: "about", MountPath: "/about"}}
			})
			r.create(pod)
			r.shows(pod, c.want)
			now := pod.DeepCopy()
			now.Labels["team"], now.Status = "second", r.status(pod)
			if _, err := r.kube.CoreV1().Pods("default").Update(t.Context(), now, metav1.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
			_ = r.pods.Update(now)
			if err := r.UpdatePod(t.Context(), now); err != nil {
				t.Fatal(err)
			}
			r.until("the file has the new label", func() bool {
				return slices.ContainsFunc(r.cluster.Calls("Secret.Set"), func(call fakecontrol.Call) bool {
					return strings.Contains(string(call.Request.(*secretpb.SetRequest).GetValue()), "second")
				})
			})
		})
	}
}

// goodbyes counts the runs of a preStop hook.
func (r *rig) goodbyes() *atomic.Int32 {
	n := &atomic.Int32{}
	r.cluster.OnExec(func(_ context.Context, command fakecontrol.Command) (fakecontrol.Ran, error) {
		if slices.Contains(command.Args, "goodbye") {
			n.Add(1)
		}
		return fakecontrol.Ran{}, nil
	})
	return n
}

// The kubelet stops the sidecars of a Job that is done as it stops any container: with their preStop hooks.
func TestPreStopOfASidecarWhenTheJobIsDone(t *testing.T) {
	t.Parallel()
	r := newRealRig(t, ends("migrate", 0))
	said := r.goodbyes()
	pod := podOf("job", policy(corev1.RestartPolicyNever), withOthers, func(p *corev1.Pod) {
		p.Spec.InitContainers[1].Lifecycle = &corev1.Lifecycle{PreStop: hookBy("goodbye")}
	})
	r.create(pod)
	r.shows(pod, allRun)
	r.agent().EndContainer("log", 0)
	r.mainEnds(0, true)
	r.shows(pod, "Succeeded: migrate ended 0 ready, proxy ended 143, main ended 0, log ended 0")
	if said.Load() != 1 {
		t.Errorf("the sidecar's preStop hook ran %d times", said.Load())
	}
}

// The hook goes through the machine's init, which can do without the agent.
func TestPreStopWhileTheAgentIsSilent(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name   string
		others func(*corev1.Pod)
	}{{"one container", func(*corev1.Pod) {}}, {"several containers", withOthers}} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			r := newRealRig(t, ends("migrate", 0))
			said := r.goodbyes()
			pod := podOf("web", c.others, func(p *corev1.Pod) {
				p.Spec.Containers[0].Lifecycle = &corev1.Lifecycle{PreStop: hookBy("goodbye")}
				p.Spec.TerminationGracePeriodSeconds = proto.Int64(3)
			})
			r.create(pod)
			r.ready(pod)
			r.hangs.Store(true) // longer than the second that it is given
			if err := r.DeletePod(t.Context(), pod); err != nil {
				t.Fatal(err)
			}
			r.nothingLeft()
			if said.Load() != 1 {
				t.Errorf("the preStop hook ran %d times", said.Load())
			}
		})
	}
}

// The agent can be started again at the very moment in which the pod ends. Its containers keep their grace.
func TestEndIsAskedAgainWhenTheAgentWasAway(t *testing.T) {
	t.Parallel()
	r := newRealRig(t, ends("migrate", 0))
	pod := podOf("web", withOthers)
	r.create(pod)
	r.shows(pod, allRun)
	agent := r.agent()
	r.endFails.Store(1)
	if err := r.DeletePod(t.Context(), pod); err != nil {
		t.Fatal(err)
	}
	r.until("the machine is told to stop", func() bool { return len(r.cluster.Calls("Machine.Stop")) > 0 })
	status, err := agent.Status(context.Background(), &agentv1.StatusRequest{})
	if err != nil {
		t.Fatal(err)
	}
	for _, one := range status.GetContainers() {
		if runs := one.GetRuns(); len(runs) > 0 && runs[len(runs)-1].GetEndedUnixMs() == 0 {
			t.Errorf("the machine was told to stop while %s ran, which nobody had told to end", one.GetName())
		}
	}
}

// A container can end by itself while its preStop hook runs, as many do because of the hook, and the agent starts it again
// at once. The end that was for the run before is not for this one.
func TestKillIsForTheRunWhoseProbeFailed(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"main", "log"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := newRealRig(t, ends("migrate", 0))
			var healed atomic.Bool
			runsOf := func(machine string) (n int) {
				of, _ := r.agents.Load(machine)
				status, err := of.(inGuest).Machine.Status(t.Context(), &agentv1.StatusRequest{})
				if err != nil {
					return 0
				}
				if name == "main" {
					return len(status.GetRuns())
				}
				for _, one := range status.GetContainers() {
					if one.GetName() == name {
						n = len(one.GetRuns())
					}
				}
				return n
			}
			r.cluster.OnExec(func(ctx context.Context, command fakecontrol.Command) (fakecontrol.Ran, error) {
				switch {
				case slices.Contains(command.Args, "alive") && !healed.Load():
					return fakecontrol.Ran{Code: 1}, nil
				case slices.Contains(command.Args, "goodbye"):
					healed.Store(true)
					of, _ := r.agents.Load(command.Machine)
					sleep(ctx, 1100*time.Millisecond)              // the times in a status are in seconds
					if m := of.(inGuest).Machine; name == "main" { // as its shim does when init starts it again
						m.Runs(func(runs *guest.Runs) { runs.End(time.Now(), 0, 0, ""); runs.Begin(time.Now()) })
					} else {
						m.EndContainer(name, 0)
					}
					for runsOf(command.Machine) < 2 && sleep(ctx, time.Millisecond) {
					}
				}
				return fakecontrol.Ran{}, nil
			})
			pod := podOf("web", withOthers, func(p *corev1.Pod) {
				for i := range p.Spec.Containers {
					if one := &p.Spec.Containers[i]; one.Name == name {
						one.LivenessProbe = probeBy("alive")
						one.Lifecycle = &corev1.Lifecycle{PreStop: hookBy("goodbye")}
					}
				}
			})
			r.create(pod)
			r.until("the container was started again", func() bool {
				one := statusOf(new(r.status(pod)), name)
				return one != nil && one.RestartCount == 1
			})
			time.Sleep(time.Second)
			if one := statusOf(new(r.status(pod)), name); one.State.Running == nil || one.RestartCount != 1 {
				t.Errorf("the new run was ended for the one before: %+v", one)
			}
		})
	}
}

// A pod is deleted while a container besides its main one is probed. Nobody asks for that container once the pod is gone.
func TestProbesEndWithThePod(t *testing.T) {
	t.Parallel()
	r := newRealRig(t, ends("migrate", 0))
	var asked atomic.Int64
	r.cluster.OnExec(func(_ context.Context, command fakecontrol.Command) (fakecontrol.Ran, error) {
		if slices.Contains(command.Args, "alive") {
			asked.Add(1)
		}
		return fakecontrol.Ran{}, nil
	})
	pod := podOf("web", withOthers, func(p *corev1.Pod) {
		for i := range p.Spec.Containers {
			if one := &p.Spec.Containers[i]; one.Name == "log" {
				one.LivenessProbe = probeBy("alive")
			}
		}
	})
	r.create(pod)
	r.until("the container is probed", func() bool { return asked.Load() > 0 })
	if err := r.DeletePod(t.Context(), pod); err != nil {
		t.Fatal(err)
	}
	r.nothingLeft()
	r.until("the pod's worker is done", func() bool { r.Provider.mu.Lock(); defer r.Provider.mu.Unlock(); return len(r.Provider.pods) == 0 })
	calls := len(r.cluster.Calls("Inside.Exec"))
	time.Sleep(2500 * time.Millisecond) // it was probed every second
	if more := len(r.cluster.Calls("Inside.Exec")) - calls; more > 0 {
		t.Errorf("%d more calls for a pod that is gone", more)
	}
}

// A run of a container that the controller sees is told of once, as by a kubelet, also when the controller restarts.
func TestStartsAreTold(t *testing.T) {
	t.Parallel()
	r := newRealRig(t, ends("migrate", 1, 0))
	pod := podOf("web", withOthers)
	started := func() map[string]int {
		count := map[string]int{}
		for {
			select {
			case got := <-r.events.Events:
				if of, ok := strings.CutPrefix(got, "Normal Started Started container "); ok {
					count[strings.Fields(of)[0]]++
				}
			case <-time.After(300 * time.Millisecond):
				return count
			}
		}
	}
	r.create(pod)
	r.ready(pod)
	got := started()
	if got["migrate"] == 0 || got["migrate"] > 2 { // the first of its two runs can be over before anybody looks
		t.Errorf("it told of %d runs of the init container", got["migrate"])
	}
	delete(got, "migrate")
	if want := map[string]int{"proxy": 1, "main": 1, "log": 1}; !maps.Equal(got, want) {
		t.Errorf("it told of %v, and there were %v", got, want)
	}
	r.restart()
	r.until("the pod is taken up", func() bool { _, err := r.Machine("default", "web"); return err == nil })
	r.ready(pod)
	if got := started(); len(got) != 0 {
		t.Errorf("a new controller told of %v again", got)
	}
	r.agent().EndContainer("log", 3)
	r.until("it runs again", func() bool { return statusOf(new(r.status(pod)), "log").RestartCount == 1 })
	if got, want := started(), map[string]int{"log": 1}; !maps.Equal(got, want) {
		t.Errorf("it told of %v, and there were %v", got, want)
	}
}
