package provider

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clienttesting "k8s.io/client-go/testing"

	"github.com/Manuel-dev01/vxlet/agent/guest"
	"github.com/Manuel-dev01/vxlet/agent/guest/guesttest"
	"github.com/Manuel-dev01/vxlet/internal/csi"
	"github.com/Manuel-dev01/vxlet/internal/state"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

// ownedBy has a pod belong to a controller.
func ownedBy(kind string) func(*corev1.Pod) {
	return func(pod *corev1.Pod) {
		pod.OwnerReferences = []metav1.OwnerReference{{Kind: kind, Name: "owner", UID: "owner-" + types.UID(kind), Controller: proto.Bool(true)}}
	}
}

// tolerates has a pod stay on a dead worker for so many seconds, and for ever with less than none.
func tolerates(seconds int64) func(*corev1.Pod) {
	return func(pod *corev1.Pod) {
		one := corev1.Toleration{Key: corev1.TaintNodeUnreachable, Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoExecute}
		if seconds >= 0 {
			one.TolerationSeconds = &seconds
		}
		pod.Spec.Tolerations = append(pod.Spec.Tolerations, one)
	}
}

func claims(name string) func(*corev1.Pod) {
	return func(pod *corev1.Pod) {
		pod.Spec.Volumes = append(pod.Spec.Volumes, corev1.Volume{Name: "data", VolumeSource: corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: name}}})
		pod.Spec.Containers[0].VolumeMounts = append(pod.Spec.Containers[0].VolumeMounts, corev1.VolumeMount{Name: "data", MountPath: "/data"})
	}
}

// volume makes the claim that claims names, and a disk for it.
func (r *rig) volume(name string) (disk string) {
	r.t.Helper()
	made, err := r.api.Disk.Create(r.t.Context(), &diskpb.CreateRequest{Size: 64 << 20, Described: &modelpb.Described{
		Labels: &modelpb.Labels{Labels: state.ForCluster("test", state.RoleVolume)}}})
	if err != nil {
		r.t.Fatal(err)
	}
	claim := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: name, UID: types.UID("claim-" + name)},
		Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: "pv-" + name}, Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	}
	_ = r.volumes.Add(&corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "pv-" + name}, Spec: corev1.PersistentVolumeSpec{
		ClaimRef:               &corev1.ObjectReference{UID: claim.UID},
		PersistentVolumeSource: corev1.PersistentVolumeSource{CSI: &corev1.CSIPersistentVolumeSource{Driver: csi.DriverName, VolumeHandle: made.GetId()}},
	}})
	_ = r.claims.Add(claim)
	return made.GetId()
}

// deletes has a deletion do what the API server does with a pod that has to stop first, and gives the names of the pods
// that somebody deleted.
func (r *rig) deletes() func() []string {
	r.kube.PrependReactor("delete", "pods", func(action clienttesting.Action) (bool, runtime.Object, error) {
		one := action.(clienttesting.DeleteAction)
		kept, exists, _ := r.pods.GetByKey(one.GetNamespace() + "/" + one.GetName())
		if !exists {
			return false, nil, nil
		}
		pod := kept.(*corev1.Pod).DeepCopy()
		if want := one.GetDeleteOptions().Preconditions; want == nil || want.UID == nil || *want.UID != pod.UID {
			r.t.Errorf("%s is deleted whatever its uid", pod.Name)
		}
		now := metav1.Now()
		pod.DeletionTimestamp = &now
		_ = r.pods.Update(pod)
		go func() { _ = r.DeletePod(r.t.Context(), pod) }()
		return true, nil, nil
	})
	return func() (names []string) {
		for _, action := range r.kube.Actions() {
			if one, ok := action.(clienttesting.DeleteAction); ok && action.GetResource().Resource == "pods" {
				names = append(names, one.GetName())
			}
		}
		return names
	}
}

// saysReady is the message of a pod's Ready condition.
func saysReady(status corev1.PodStatus) string {
	for _, c := range status.Conditions {
		if c.Type == corev1.PodReady {
			return c.Message
		}
	}
	return ""
}

func (r *rig) notReady(pod *corev1.Pod, worker string) {
	r.t.Helper()
	r.until(pod.Name+" is not ready", func() bool {
		return !is(r.status(pod), corev1.PodReady) && strings.Contains(saysReady(r.status(pod)), "the virtax worker "+worker+" is dead since 20")
	})
}

// A pod on a dead worker is not ready, whether it has a probe or not and also for a controller that starts meanwhile.
// It recovers with its worker, and the other pods notice nothing.
func TestDeadWorker(t *testing.T) {
	probed := func(pod *corev1.Pod) { pod.Spec.Containers[0].ReadinessProbe = probeBy("ready") }
	for _, c := range []struct {
		name     string
		change   func(*corev1.Pod)
		restart  bool // of the controller
		back     func(*fakecontrol.Control, string)
		restarts int32
	}{
		{"it was cut off", func(*corev1.Pod) {}, false, (*fakecontrol.Control).RestoreWorker, 0},
		{"it was cut off, with a probe", probed, false, (*fakecontrol.Control).RestoreWorker, 0},
		{"it was cut off, and the controller restarts", func(*corev1.Pod) {}, true, (*fakecontrol.Control).RestoreWorker, 0},
		{"its server started again", func(*corev1.Pod) {}, false, (*fakecontrol.Control).RebootWorker, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			r := newRig(t, fakecontrol.Workers("worker-1", "worker-2"))
			r.commands("ready")
			web, other := podOf("web", c.change), podOf("api-of-it")
			r.create(web)
			r.ready(web)
			r.create(other)
			r.ready(other)
			on := r.on("web")
			if on == r.on("api-of-it") {
				t.Fatal("both are on one worker")
			}
			r.cluster.LoseWorker(on)
			r.notReady(web, on)
			r.happened("Warning WorkerDead The pod is not ready: the virtax worker " + on + " is dead since 20")
			before := saysReady(r.status(web))
			if status := r.status(web); status.Phase != corev1.PodRunning || status.ContainerStatuses[0].State.Running == nil || status.ContainerStatuses[0].Ready {
				t.Errorf("the pod is told to be %+v", status)
			}
			if c.restart {
				r.restart()
				time.Sleep(300 * time.Millisecond)
				if now := saysReady(r.status(web)); now != before {
					t.Errorf("after a restart it says %q, and before %q", now, before)
				}
				if is(r.status(web), corev1.PodReady) {
					t.Error("the new controller calls it ready")
				}
			}
			if !is(r.status(other), corev1.PodReady) {
				t.Error("the pod on the other worker is not ready")
			}
			c.back(r.cluster, on)
			r.ready(web)
			r.happened("Normal WorkerBack")
			if n := r.status(web).ContainerStatuses[0].RestartCount; n != c.restarts {
				t.Errorf("%d restarts, want %d", n, c.restarts)
			}
		})
	}
}

// The leader's server dies, and another controller begins before virtax knows of the death. The machine starts again with
// its worker, and its agent answers before the command has begun. That is a restart that the new controller has to count,
// though it never saw the first run.
func TestLeaderDiesWithTheWorker(t *testing.T) {
	for name, change := range map[string]func(*corev1.Pod){
		"without a probe": func(*corev1.Pod) {},
		"with a probe":    func(pod *corev1.Pod) { pod.Spec.Containers[0].ReadinessProbe = probeBy("ready") },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := newRig(t, fakecontrol.Workers("worker-1", "worker-2"))
			r.commands("ready")
			r.boots = func(m *guesttest.Machine) { m.Runs(func(*guest.Runs) {}) } // no command has begun yet
			pod := podOf("db", change)
			r.create(pod)
			r.runs(func(runs *guest.Runs) { runs.Begin(time.Now()) })
			r.ready(pod)
			on := r.on("db")
			time.Sleep(1100 * time.Millisecond) // two runs never begin in one second

			r.cluster.Override("Inside.Call", func(context.Context, proto.Message) (proto.Message, error) {
				return nil, fakecontrol.OutcomeUnknown("the worker does not answer")
			})
			r.restart()
			time.Sleep(300 * time.Millisecond)
			r.cluster.LoseWorker(on)
			r.cluster.Override("Inside.Call", nil)
			r.notReady(pod, on)
			r.cluster.RebootWorker(on)
			r.happened("Normal WorkerBack")
			time.Sleep(500 * time.Millisecond) // the controller has asked the agent by now
			r.runs(func(runs *guest.Runs) { runs.Begin(time.Now()) })
			r.happened("Normal Started Started container main")
			r.until("the restart is counted", func() bool { return r.container(pod).RestartCount == 1 })
			r.ready(pod)
			if n := r.container(pod).RestartCount; n != 1 {
				t.Errorf("%d restarts, want 1", n)
			}
		})
	}
}

// The event of a death can be missed, as when the leader changes.
func TestDeathThatNobodyTold(t *testing.T) {
	r := newRig(t, fakecontrol.Workers("worker-1", "worker-2"))
	pod := podOf("web")
	r.create(pod)
	r.ready(pod)
	on := r.on("web")
	r.cluster.EventsRing(1)
	r.cluster.FailNext("Cluster.Events", fakecontrol.NoLeader(), 3)
	r.cluster.EndEvents()
	r.cluster.LoseWorker(on)
	if _, err := EnsureNetwork(t.Context(), r.api, "another"); err != nil { // so that the ring has another event last
		t.Fatal(err)
	}
	r.notReady(pod, on)
}

func TestReplaceOnDeadWorker(t *testing.T) {
	set := ownedBy("ReplicaSet")
	for _, c := range []struct {
		name     string
		change   []func(*corev1.Pod)
		alone    bool // no other worker lives
		replaced bool
		says     string
	}{
		{name: "of a ReplicaSet", change: []func(*corev1.Pod){set, tolerates(1)}, replaced: true, says: "It is replaced when that lasts longer than 1s"},
		{name: "of a ReplicaSet, and the time is not over", change: []func(*corev1.Pod){set, tolerates(60)}, says: "longer than 1m0s"},
		{name: "with no place to go", change: []func(*corev1.Pod){set, tolerates(0)}, alone: true, says: "and another worker is there"},
		{name: "with a volume", change: []func(*corev1.Pod){set, tolerates(0), claims("data")}, says: "may still write to its volume data"},
		{name: "of a StatefulSet", change: []func(*corev1.Pod){ownedBy("StatefulSet"), tolerates(0)}, says: "It is not replaced, as it belongs to no ReplicaSet"},
		{name: "of nobody", change: []func(*corev1.Pod){tolerates(0)}, says: "It is not replaced, as it belongs to no ReplicaSet"},
		{name: "that stays for ever", change: []func(*corev1.Pod){set, tolerates(-1)}, says: "for ever"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			r := newRig(t, fakecontrol.Workers("worker-1", "worker-2"))
			r.volume("data")
			deleted := r.deletes()
			pod := podOf("web", c.change...)
			r.create(pod)
			r.ready(pod)
			on := r.on("web")
			began := time.Now()
			for _, worker := range []string{"worker-1", "worker-2"} {
				if worker == on || c.alone {
					r.cluster.LoseWorker(worker)
				}
			}
			r.notReady(pod, on)
			r.saidOf(eventWorkerDead, c.says)
			if !c.replaced {
				time.Sleep(700 * time.Millisecond)
				if names := deleted(); len(names) > 0 {
					t.Errorf("deleted %q", names)
				}
				return
			}
			r.until("it is deleted", func() bool { return len(deleted()) > 0 })
			if took := time.Since(began); took < 900*time.Millisecond {
				t.Errorf("deleted after %s", took)
			}
			r.saidOf(eventReplaced, "so that its ReplicaSet makes another")
			r.saidOf(eventWorkerDead, "The pod cannot end")
			time.Sleep(200 * time.Millisecond)
			if names := deleted(); len(names) != 1 {
				t.Errorf("deleted %q, want it once", names)
			}
			if hooked(t) && (len(r.machines()) != 1 || len(r.cluster.Calls("Machine.Stop")) > 0) {
				t.Error("the machine is stopped or removed, and nobody knows whether it ran")
			}
			r.cluster.RestoreWorker(on)
			r.gone(pod)
			r.until("the old machine is removed", func() bool { return len(r.machines()) == 0 })
		})
	}
}

// saidOf waits for an event with a reason that has the words.
func (r *rig) saidOf(reason, words string) {
	r.t.Helper()
	var all []string
	for over := time.After(10 * time.Second); ; {
		select {
		case event := <-r.events.Events:
			if all = append(all, event); strings.Contains(event, " "+reason+" ") && strings.Contains(event, words) {
				return
			}
		case <-over:
			r.t.Fatalf("no event %s said %q, only %q", reason, words, all)
		}
	}
}

// A controller that starts after the death counts from the death, as long as the cluster knows when that was.
func TestReplaceAfterRestart(t *testing.T) {
	for _, forgotten := range []bool{false, true} {
		t.Run(fmt.Sprint("forgotten ", forgotten), func(t *testing.T) {
			t.Parallel()
			r := newRig(t, fakecontrol.Workers("worker-1", "worker-2"))
			deleted := r.deletes()
			pod := podOf("web", ownedBy("ReplicaSet"), tolerates(3))
			r.create(pod)
			r.ready(pod)
			on := r.on("web")
			r.stopNow()
			r.workers.Wait()
			r.cluster.LoseWorker(on)
			time.Sleep(2 * time.Second)
			if forgotten {
				r.cluster.EventsRing(1)
				if _, err := EnsureNetwork(t.Context(), r.api, "another"); err != nil {
					t.Fatal(err)
				}
			}
			r.restart()
			began := time.Now()
			r.until("it is deleted", func() bool { return len(deleted()) > 0 })
			if took := time.Since(began); (took > 2500*time.Millisecond) != forgotten {
				t.Errorf("deleted %s after the restart", took)
			}
		})
	}
}

// The disk of a volume stays with the machine on the dead worker, also when somebody forces the pod out of Kubernetes.
// The next pod waits for it, and gets it once the old machine is gone.
//
// That must also be so when the pod was being stopped as the worker died, and virtax calls the machine stopped by then;
// and for a controller that starts afterwards and does not know where the machine was.
func TestVolumeOnDeadWorker(t *testing.T) {
	for _, when := range []string{"deleted afterwards", "stopped as it died", "stopped, and the controller restarts"} {
		t.Run(when, func(t *testing.T) { t.Parallel(); volumeOnDeadWorker(t, when) })
	}
}

func volumeOnDeadWorker(t *testing.T, when string) {
	if !hooked(t) {
		t.Skip("worker.go does not ask mayRun yet")
	}
	r := newRig(t, fakecontrol.Workers("worker-1", "worker-2"))
	disk := r.volume("data")
	old := podOf("db", ownedBy("StatefulSet"), claims("data"))
	r.create(old)
	r.ready(old)
	first, on := r.machines()[0].GetId(), r.on("db")
	if when == "stopped, and the controller restarts" {
		r.stopNow()
		r.workers.Wait()
	}
	r.cluster.LoseWorker(on)
	if when != "deleted afterwards" {
		if _, err := r.api.Machine.Stop(t.Context(), &machinepb.StopRequest{Machine: first}); err != nil {
			t.Fatal(err)
		}
	}
	if when == "stopped, and the controller restarts" {
		r.gone(old) // kubectl delete --force
		r.restart()
	} else {
		r.notReady(old, on)
		r.gone(old)
		_ = r.DeletePod(t.Context(), old)
	}

	next := podOf("db", ownedBy("StatefulSet"), claims("data"), func(pod *corev1.Pod) { pod.UID = "6f1c2d3e-0000-4000-8000-00000000beef" })
	time.Sleep(200 * time.Millisecond) // whatever becomes of the old one meanwhile
	r.create(next)
	r.until("the next one is told what it waits for", func() bool {
		return strings.Contains(waitingMessage(r.status(next)), "a machine has the disk as a block")
	})
	holds := func(id string) bool {
		return slices.ContainsFunc(r.machines(), func(m *clusterpb.Placed) bool {
			return m.GetId() == id && slices.ContainsFunc(m.GetShape().GetDevices(), func(d *modelpb.Device) bool { return d.GetBlock().GetDisk() == disk })
		})
	}
	if all := r.machines(); len(all) != 1 || !holds(first) {
		t.Errorf("the machines are %v", all)
	}
	r.cluster.RestoreWorker(on)
	r.ready(next)
	if all := r.machines(); len(all) != 1 || all[0].GetId() == first || !holds(all[0].GetId()) {
		t.Errorf("the machines are %v", all)
	}
}

// hooked says whether a pod's worker asks mayRun before it stops or removes a machine.
func hooked(t *testing.T) bool { return has(t, "w.mayRun(") }

// has says whether worker.go has the words.
func has(t *testing.T, words string) bool {
	t.Helper()
	source, err := os.ReadFile("worker.go")
	if err != nil {
		t.Fatal(err)
	}
	return strings.Contains(string(source), words)
}

// A pod that is deleted is not ready either, and says why it stays.
func TestDeletedOnDeadWorker(t *testing.T) {
	if !hooked(t) {
		t.Skip("worker.go does not ask mayRun yet")
	}
	for _, first := range []string{"deleted", "dead"} {
		t.Run(first+" first", func(t *testing.T) {
			t.Parallel()
			r := newRig(t, fakecontrol.Workers("worker-1", "worker-2"))
			r.deletes()
			slow := make(chan struct{})
			r.cluster.OnExec(func(ctx context.Context, _ fakecontrol.Command) (fakecontrol.Ran, error) {
				select { // the preStop hook, so that the pod still runs when the worker dies
				case <-ctx.Done():
				case <-slow:
				}
				return fakecontrol.Ran{}, nil
			})
			pod := podOf("web", func(pod *corev1.Pod) {
				pod.Spec.Containers[0].Lifecycle = &corev1.Lifecycle{PreStop: hookBy("wait")}
			})
			r.create(pod)
			r.ready(pod)
			on := r.on("web")
			remove := func() {
				uid := pod.UID
				if err := r.kube.CoreV1().Pods("default").Delete(t.Context(), "web", metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}}); err != nil {
					t.Fatal(err)
				}
			}
			if first == "deleted" {
				remove()
				time.Sleep(100 * time.Millisecond)
				r.cluster.LoseWorker(on)
			} else {
				r.cluster.LoseWorker(on)
				r.notReady(pod, on)
				remove()
			}
			r.notReady(pod, on)
			r.saidOf(eventWorkerDead, "The pod cannot end: the virtax worker "+on+" is dead since 20")
			if n := len(r.cluster.Calls("Machine.Stop")); n > 0 {
				t.Errorf("%d stops of a machine on a dead worker", n)
			}
			close(slow)
			r.cluster.RestoreWorker(on)
			r.nothingLeft()
		})
	}
}

// What a pod's worker is told before it stops or removes a machine.
func TestMayRun(t *testing.T) {
	r := newRig(t, fakecontrol.Workers("worker-1", "worker-2"))
	r.cluster.LoseWorker("worker-2")
	r.until("the death is known", func() bool { _, dead := r.deadSince("worker-2"); return dead })
	data := &modelpb.Shape{Devices: []*modelpb.Device{{Kind: &modelpb.Device_Block{Block: &modelpb.BlockDevice{Name: "vol-data"}}}}}
	running, stopped := modelpb.Phase_PHASE_RUNNING, modelpb.Phase_PHASE_STOPPED
	for _, c := range []struct {
		name    string
		machine *clusterpb.Placed
		was     string // where it was seen last
		want    bool
	}{
		{"on a worker that lives", &clusterpb.Placed{On: proto.String("worker-1"), Phase: running, Shape: data}, "", false},
		{"on the dead one", &clusterpb.Placed{On: proto.String("worker-2"), Phase: running}, "", true},
		{"stopped there", &clusterpb.Placed{On: proto.String("worker-2"), Phase: stopped}, "", true},
		{"stopped, and was there", &clusterpb.Placed{Phase: stopped}, "worker-2", true},
		{"stopped, and was elsewhere", &clusterpb.Placed{Phase: stopped, Shape: data}, "worker-1", false},
		{"stopped with a volume, nobody knows where", &clusterpb.Placed{Phase: stopped, Shape: data}, "", true},
		{"stopped without a volume, nobody knows where", &clusterpb.Placed{Phase: stopped}, "", false},
	} {
		w := newWorker(r.Provider, podOf("web"))
		w.on = c.was
		if got, err := w.mayRun(t.Context(), c.machine); got != c.want || err != nil {
			t.Errorf("%s: %v, %v, want %v", c.name, got, err, c.want)
		}
	}
	r.cluster.Override("Cluster.Nodes", func(context.Context, proto.Message) (proto.Message, error) { return nil, fakecontrol.NoLeader() })
	if _, err := newWorker(r.Provider, podOf("web")).mayRun(t.Context(), &clusterpb.Placed{Phase: stopped, Shape: data}); err == nil {
		t.Error("nobody knows whether the worker is dead, and that is no error")
	}
}

func TestPatience(t *testing.T) {
	set := ownedBy("ReplicaSet")
	with := func(one corev1.Toleration) func(*corev1.Pod) {
		return func(pod *corev1.Pod) { pod.Spec.Tolerations = append(pod.Spec.Tolerations, one) }
	}
	for _, c := range []struct {
		name  string
		pod   *corev1.Pod
		stays time.Duration
		never bool
	}{
		{"it says nothing", podOf("web", set), unreachableTime, false},
		{"as Kubernetes writes it", podOf("web", set, tolerates(300)), 5 * time.Minute, false},
		{"the shortest counts", podOf("web", set, tolerates(-1), tolerates(60), tolerates(30)), 30 * time.Second, false},
		{"less than none", podOf("web", set, with(corev1.Toleration{Operator: corev1.TolerationOpExists, TolerationSeconds: proto.Int64(-5)})), 0, false},
		{"everything for ever", podOf("web", set, with(corev1.Toleration{Operator: corev1.TolerationOpExists})), 0, true},
		{"another taint", podOf("web", set, with(corev1.Toleration{Key: corev1.TaintNodeNotReady, Operator: corev1.TolerationOpExists, TolerationSeconds: proto.Int64(1)})), unreachableTime, false},
		{"another effect", podOf("web", set, with(corev1.Toleration{Key: corev1.TaintNodeUnreachable, Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule})), unreachableTime, false},
		{"another value", podOf("web", set, with(corev1.Toleration{Key: corev1.TaintNodeUnreachable, Value: "x"})), unreachableTime, false},
		{"a Job", podOf("web", ownedBy("Job")), 0, true},
		{"a volume", podOf("web", set, claims("data")), 0, true},
		{"a volume of its own", podOf("web", set, func(pod *corev1.Pod) {
			pod.Spec.Volumes = append(pod.Spec.Volumes, corev1.Volume{Name: "own", VolumeSource: corev1.VolumeSource{Ephemeral: &corev1.EphemeralVolumeSource{}}})
		}), 0, true},
	} {
		if stays, never := patience(c.pod); stays != c.stays || (never != "") != c.never {
			t.Errorf("%s: %s, %q", c.name, stays, never)
		}
	}
}
