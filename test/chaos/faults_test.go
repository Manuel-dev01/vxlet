package chaos

import (
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"

	"github.com/Manuel-dev01/vxlet/internal/state"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// away is how long something is not there in the tests that have it come back.
const away = 4 * time.Second

// restarts is how often the containers of the namespace's pods were started again.
func (w *world) restarts() (n int32) {
	w.Helper()
	for _, machine := range w.machines() {
		if pod := w.get(machine.GetLabels()[state.LabelPod]); pod != nil && len(pod.Status.ContainerStatuses) == 1 {
			n += pod.Status.ContainerStatuses[0].RestartCount
		}
	}
	return n
}

// An agent that is killed comes back with nothing but its files. It takes the next table all the same, in a pod
// that started from its image and in a fork, and the workload is let be.
func TestAgentRestarts(t *testing.T) {
	w := newWorld(t)
	w.start()
	w.deploy("api", 1)
	w.service("api")
	w.converges()
	w.scale("api", 2)
	w.converges()
	before := w.vxlet.table.Load()
	for _, machine := range w.machines() {
		w.guests.restart(t, machine.GetId())
	}
	w.converges()
	w.endpoint("api", "10.44.0.200")
	w.until("there is a newer table", func() bool { return w.vxlet.table.Load() > before })
	w.converges()
	if n := w.restarts(); n != 0 {
		t.Errorf("the restart of the agents counts as %d restarts of containers", n)
	}
}

// The control plane is away while there is work to do. The pods that run go on, and what was asked for is made
// once when it is back.
func TestControlPlaneAway(t *testing.T) {
	w := newWorld(t)
	w.start()
	w.service("api") // before the pods: a later one gives them other variables, and with that needs another point
	w.deploy("api", 1)
	w.pod("gone")
	w.ready("gone")
	w.converges()
	w.fake.Latency("Machine.Create", 200*time.Millisecond) // so that the cut comes in the middle of them
	w.scale("api", 6)
	time.Sleep(300 * time.Millisecond)
	w.link.down()
	w.remove("gone")
	w.endpoint("api", "10.44.0.200")
	time.Sleep(away)
	for _, machine := range w.machines() {
		if machine.GetLabels()[state.LabelForkedFrom] == "" && machine.GetLabels()[state.LabelPod] != "gone" {
			if pod := w.get(machine.GetLabels()[state.LabelPod]); pod == nil || !isReady(pod) {
				t.Errorf("a pod that ran is not ready because virtax does not answer: %+v", pod)
			}
		}
	}
	w.link.up()
	w.converges()
	if forks := w.forks(); forks != 5 {
		t.Errorf("%d of 6 replicas were forked, want 5", forks)
	}
	if n := w.restarts(); n != 0 {
		t.Errorf("the containers were started again %d times", n)
	}
}

// While vxlet is cut off more happens than virtax keeps, and what happened to its own pod is among what is lost.
func TestEventsAreLost(t *testing.T) {
	w := newWorld(t)
	w.fake.EventsRing(4)
	w.start()
	w.pod("job", func(pod *corev1.Pod) { pod.Spec.RestartPolicy = corev1.RestartPolicyNever })
	w.ready("job")
	w.pod("web")
	w.ready("web")
	w.converges()

	w.link.down()
	w.fake.EndCommand(w.machineOf("job").GetId(), 3)
	for range 20 { // each is an event of another's
		disk, err := w.virtax.Disk.Create(w.Context(), &diskpb.CreateRequest{Size: 1 << 20, Described: &modelpb.Described{Name: proto.String("other")}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.virtax.Disk.Remove(w.Context(), &diskpb.RemoveRequest{Disk: disk.GetId()}); err != nil {
			t.Fatal(err)
		}
	}
	w.link.up()

	w.until("the pod that ended has failed", func() bool { pod := w.get("job"); return pod != nil && pod.Status.Phase == corev1.PodFailed })
	if end := w.get("job").Status.ContainerStatuses[0].State.Terminated; end == nil || end.ExitCode != 3 {
		t.Errorf("the container's end is %+v, want the exit code 3", end)
	}
	w.converges()
}
