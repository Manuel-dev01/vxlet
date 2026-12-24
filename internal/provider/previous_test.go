package provider

import (
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/virtual-kubelet/virtual-kubelet/errdefs"
	"github.com/virtual-kubelet/virtual-kubelet/node/api"
	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/Manuel-dev01/vxlet/agent/guest"
	insidepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/inside"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// between is longer than init waits at the least before it starts a command again.
const between = 1200 * time.Millisecond

// previous reads the log of the run before, and gives its lines with a space between them.
func (r *rig) previous(name string, opts api.ContainerLogOpts) (string, error) {
	opts.Previous = true
	log, err := r.GetContainerLogs(r.t.Context(), "default", name, "main", opts)
	if err != nil {
		return "", err
	}
	text, err := io.ReadAll(log)
	if err := log.Close(); err != nil {
		r.t.Error(err)
	}
	w := r.find(types.NamespacedName{Namespace: "default", Name: name})
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.slumber.open != 0 {
		r.t.Error("the pod is in use after its log was read, and would never sleep")
	}
	return strings.Join(strings.Split(strings.TrimSuffix(string(text), "\n"), "\n"), " "), err
}

func (r *rig) previousIs(name, want string, opts ...api.ContainerLogOpts) {
	r.t.Helper()
	if got, err := r.previous(name, append(opts, api.ContainerLogOpts{})[0]); err != nil || got != want {
		r.t.Errorf("the log of the run before is %q, %v, want %q", got, err, want)
	}
}

func (r *rig) noPrevious(name, want string) {
	r.t.Helper()
	if got, err := r.previous(name, api.ContainerLogOpts{}); !errdefs.IsInvalidInput(err) || !strings.Contains(err.Error(), want) {
		r.t.Errorf("the log of the run before is %q, %v, want an error with %q", got, err, want)
	}
}

// writes has the main command of the only machine write some lines.
func (r *rig) writes(lines ...string) {
	r.t.Helper()
	for _, line := range lines {
		r.cluster.Log(r.machines()[0].GetId(), insidepb.Line_STREAM_OUTPUT, line)
	}
}

func begins(runs *guest.Runs) { runs.Begin(time.Now()) }
func fails(runs *guest.Runs)  { runs.End(time.Now(), 1, 0, "") }

func TestPreviousLog(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	pod := podOf("web")
	r.create(pod)
	r.runs(begins)
	r.ready(pod)
	r.writes("a1", "a2", "a3")
	r.noPrevious("web", `previous terminated container "main" in pod "web" not found`)

	r.runs(fails)
	r.until("it waits", func() bool { return waits(r.status(pod)) == reasonCrashLoop })
	r.previousIs("web", "a1 a2 a3")

	time.Sleep(between)
	r.runs(begins)
	r.writes("b1", "b2")
	r.until("it runs again", func() bool { return r.container(pod).RestartCount == 1 })
	r.previousIs("web", "a1 a2 a3")
	r.previousIs("web", "a2 a3", api.ContainerLogOpts{Tail: 2})
	r.previousIs("web", "", api.ContainerLogOpts{SinceTime: time.Now()})
	if got, err := r.previous("web", api.ContainerLogOpts{Tail: 1, Timestamps: true}); err != nil || !strings.HasSuffix(got, "Z a3") {
		t.Errorf("with its time it is %q, %v", got, err)
	}

	r.restart()
	r.until("the pod is taken up", func() bool { _, err := r.Machine("default", "web"); return err == nil })
	r.previousIs("web", "a1 a2 a3")
	r.hangs.Store(true) // the times in the pod's status will do
	r.previousIs("web", "a1 a2 a3")
	r.hangs.Store(false)

	time.Sleep(between)
	r.runs(fails)
	time.Sleep(between)
	r.runs(begins)
	r.writes("c1")
	r.until("it runs again", func() bool { return r.container(pod).RestartCount == 2 })
	r.previousIs("web", "b1 b2")
	if text, err := r.logOf("web"); err != nil || text != "a1\na2\na3\nb1\nb2\nc1\n" {
		t.Errorf("the whole log is %q, %v", text, err)
	}
}

// The first time a command is started again at once, and what it writes then is not of the run before.
func TestPreviousLogOfARunThatIsFollowedAtOnce(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	pod := podOf("web")
	r.create(pod)
	r.runs(begins)
	r.ready(pod)
	r.writes("a1")
	time.Sleep(between)
	r.runs(func(runs *guest.Runs) {
		runs.End(time.Now(), 1, 0, "")
		runs.Begin(time.Now().Add(2 * time.Millisecond))
	})
	time.Sleep(20 * time.Millisecond)
	r.writes("b1")
	r.until("it runs again", func() bool { return r.container(pod).RestartCount == 1 })
	r.previousIs("web", "a1")
}

// The log of a machine goes when it is stopped, and vxlet stops it for a container that fails its liveness probe.
func TestPreviousLogOfAMachineThatWasStopped(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	ask := r.commands("live")
	pod := podOf("web", func(p *corev1.Pod) { p.Spec.Containers[0].LivenessProbe = probeBy("live") })
	r.create(pod)
	r.runs(begins)
	r.ready(pod)
	r.writes("a1", "a2")
	time.Sleep(between)
	ask.codes["live"].Store(1)
	r.until("it is stopped", func() bool { return r.container(pod).LastTerminationState.Terminated != nil })
	ask.codes["live"].Store(0)
	r.until("it was started again", func() bool { return r.container(pod).RestartCount >= 1 && is(r.status(pod), corev1.PodReady) })
	time.Sleep(between)
	r.runs(begins)
	r.writes("b1")
	r.previousIs("web", "a1 a2")
	r.previousIs("web", "a2", api.ContainerLogOpts{Tail: 1})

	r.restart()
	r.until("the pod is taken up", func() bool { _, err := r.Machine("default", "web"); return err == nil })
	r.ready(pod)
	r.previousIs("web", "a1 a2")

	// From now on the run before is one of this boot.
	count := r.container(pod).RestartCount
	r.runs(fails)
	time.Sleep(between)
	r.runs(begins)
	r.until("it runs again", func() bool { return r.container(pod).RestartCount > count })
	r.previousIs("web", "b1")
	r.hangs.Store(true)
	r.previousIs("web", "b1")
	r.hangs.Store(false)

	if r.gone(pod); r.DeletePod(t.Context(), pod) != nil {
		t.Error("it is not deleted")
	}
	r.nothingLeft()
	r.until("its logs are gone", func() bool { left, _ := os.ReadDir(r.LogDir); return len(left) == 0 })
}

// Somebody else stops the machine, and so nobody kept its log.
func TestPreviousLogThatWasNotKept(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	pod := podOf("web")
	r.create(pod)
	r.runs(begins)
	r.ready(pod)
	r.writes("a1")
	id := r.machines()[0].GetId()
	time.Sleep(between)
	if _, err := r.api.Machine.Stop(t.Context(), &machinepb.StopRequest{Machine: id, Force: proto.Bool(true)}); err != nil {
		t.Fatal(err)
	}
	r.until("it was started again", func() bool {
		return r.container(pod).RestartCount == 1 && r.machines()[0].GetPhase() == modelpb.Phase_PHASE_RUNNING
	})
	time.Sleep(between)
	r.runs(begins)
	r.ready(pod)
	r.noPrevious("web", "was not kept")
}

// The pod has ended, and its machine is stopped. The run before the last one is in the log that was kept.
func TestPreviousLogOfAPodThatHasEnded(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	pod := podOf("job", policy(corev1.RestartPolicyOnFailure))
	r.create(pod)
	r.runs(begins)
	r.ready(pod)
	r.writes("a1")
	r.runs(fails)
	time.Sleep(between)
	r.runs(begins)
	r.writes("b1")
	r.until("it runs again", func() bool { return r.container(pod).RestartCount == 1 })
	r.runs(func(runs *guest.Runs) { runs.End(time.Now(), 0, 0, ""); runs.Held = true })
	r.until("the machine is stopped", func() bool { return r.machines()[0].GetPhase() == modelpb.Phase_PHASE_STOPPED })
	r.previousIs("job", "a1")
}

func TestPreviousLogWithOthers(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	s := r.plays("migrate", "proxy", "log")
	pod := podOf("web", withOthers)
	r.create(pod)
	s.begin("migrate")
	s.end("migrate", 0, true)
	s.begin("proxy", "", "log")
	r.ready(pod)
	r.writes("a1")
	r.noPrevious("web", `previous terminated container "main" in pod "web" not found`)
	s.end("", 1, false)
	time.Sleep(between)
	s.begin("")
	r.writes("b1")
	r.until("it runs again", func() bool { return statusOf(new(r.status(pod)), "main").RestartCount == 1 })
	r.previousIs("web", "a1")
}

func TestSpanOf(t *testing.T) {
	t.Parallel()
	at := func(s int64) metav1.Time { return metav1.Unix(s, 0) }
	last := &corev1.ContainerStateTerminated{StartedAt: at(10), FinishedAt: at(20)}
	for _, c := range []struct {
		name string
		now  corev1.ContainerState
		to   time.Time
	}{
		{"it waits", corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{}}, at(21).Add(lateLine)},
		{"it runs since long after", corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: at(30)}}, at(21).Add(lateLine)},
		{"it runs since soon after", corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: at(21)}}, at(21).Add(-1)},
		{"it ran soon after", corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{StartedAt: at(21), FinishedAt: at(22)}}, at(21).Add(-1)},
		{"it runs since the same second", corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: at(20)}}, at(21).Add(lateLine)},
	} {
		if got := spanOf(last, c.now); !got.From.Equal(at(10).Time) || !got.To.Equal(c.to) {
			t.Errorf("%s: from %v to %v, want to %v", c.name, got.From, got.To, c.to)
		}
	}
}
