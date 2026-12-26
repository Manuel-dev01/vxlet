package provider

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/internal/forkscale"
	"github.com/Manuel-dev01/vxlet/internal/state"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

func forkPodOf(name, source string) *corev1.Pod {
	return podOf(name, func(p *corev1.Pod) {
		p.Annotations = map[string]string{state.AnnotationForkOf: source}
		p.UID = types.UID(fmt.Sprintf("%08x-0000-4000-8000-000000000000", 0xf0000000+len(name)*4096+int(name[0]))) // names are made of its beginning
	})
}

// from waits until a pod says which one it was forked from.
func (r *rig) from(name, source string) {
	r.t.Helper()
	r.until(name+" says that it was forked from "+source, func() bool {
		pod, err := r.kube.CoreV1().Pods("default").Get(r.t.Context(), name, metav1.GetOptions{})
		return err == nil && pod.Annotations[state.AnnotationForkedFrom] == source
	})
}

func (r *rig) remove(pod *corev1.Pod) {
	r.gone(pod)
	_ = r.DeletePod(r.t.Context(), pod)
}

// A fork of one pod has its memory and an identity of its own, and leaves no point behind. Its fork can be forked.
func TestPodFork(t *testing.T) {
	r := newRig(t, fakecontrol.PointsReadyAtOnce())
	source := podOf("web")
	r.create(source)
	r.ready(source)
	names := []string{"web", "copy", "copy-of-copy"}
	for i, name := range names[1:] {
		fork := forkPodOf(name, names[i])
		r.create(fork)
		r.ready(fork)
		r.from(name, names[i])
		if r.forked(fork) != 1 {
			t.Errorf("%s was not forked", name)
		}
		machine := r.machineOf(fork)
		if has := machine.GetLabels(); has[state.LabelForkedFrom] != names[i] || has[state.LabelDepth] != []string{"1", "2"}[i] {
			t.Errorf("its machine has %v", has)
		}
		agent := agentv1.NewAgentClient(r.api.GuestConn(machine.GetId(), agentv1.ServiceName))
		status, err := agent.Status(t.Context(), &agentv1.StatusRequest{})
		if err != nil || !status.GetReidentified() || status.GetGeneration() != uint64(i)+2 {
			t.Errorf("its agent: %v, %v", status, err)
		}
		if status := r.status(fork); status.PodIP == r.status(source).PodIP || status.PodIP == "" {
			t.Errorf("it has the address %q", status.PodIP)
		}
		r.until("its point is removed", func() bool { return len(r.points()) == 0 })
	}
	if captures := len(r.cluster.Calls("Machine.Capture")); captures != 2 {
		t.Errorf("%d captures", captures)
	}
	r.remove(source) // the forks stay
	r.until("the source is gone", func() bool { return len(r.machines()) == 2 })
	for _, name := range names[1:] {
		pod, err := r.GetPod(t.Context(), "default", name)
		if err != nil {
			t.Fatal(err)
		}
		r.remove(pod)
	}
	r.nothingLeft()
}

// A command of kubectl exec has the pod's hostname in HOSTNAME, and in a fork the fork's.
func TestExecHostname(t *testing.T) {
	r := newRig(t, fakecontrol.PointsReadyAtOnce())
	var got string
	r.cluster.OnExec(func(_ context.Context, command fakecontrol.Command) (fakecontrol.Ran, error) {
		got = command.Env["HOSTNAME"]
		return fakecontrol.Ran{}, nil
	})
	managed := func(p *corev1.Pod) {
		p.Spec.Containers[0].SecurityContext = &corev1.SecurityContext{Capabilities: &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}}}
	}
	own := func(p *corev1.Pod) { p.Spec.Containers[0].Env = []corev1.EnvVar{{Name: "HOSTNAME", Value: "mine"}} }
	named := func(p *corev1.Pod) { p.Spec.Hostname = "other" }
	for _, c := range []struct {
		pod  *corev1.Pod
		want string
	}{{podOf("web"), "web"}, {forkPodOf("copy", "web"), "copy"}, {podOf("managed", managed), "managed"}, {podOf("own", own), "mine"}, {podOf("named", named), "other"}} {
		if c.pod.Annotations == nil {
			c.pod.UID = types.UID(c.pod.Name + "-0000-4000-8000-000000000000")
		}
		r.create(c.pod)
		r.ready(c.pod)
		if err := r.RunInContainer(t.Context(), "default", c.pod.Name, "main", []string{"env"}, &session{}); err != nil || got != c.want {
			t.Errorf("in %s HOSTNAME is %q, want %q (%v)", c.pod.Name, got, c.want, err)
		}
	}
}

func TestPodForkRefused(t *testing.T) {
	r := newRig(t, fakecontrol.PointsReadyAtOnce())
	disk := podOf("has-a-disk", func(p *corev1.Pod) {
		p.Spec.Volumes = append(p.Spec.Volumes, corev1.Volume{Name: "data", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumMemory}}})
	})
	r.create(disk)
	r.ready(disk)
	missing := forkPodOf("a", "nobody")
	itself := forkPodOf("bb", "bb")
	for _, pod := range []*corev1.Pod{missing, itself} {
		r.create(pod)
		r.until("it is refused", func() bool { return waits(r.status(pod)) == reasonCreateFailed })
		if message := r.container(pod).State.Waiting.Message; !strings.Contains(message, "is not on this node") {
			t.Errorf("it waits with %q", message)
		}
	}
	if n := len(r.cluster.Calls("Machine.Capture")); n > 0 {
		t.Errorf("%d captures", n)
	}

	// One that comes later will do.
	late := podOf("nobody")
	r.create(late)
	r.ready(late)
	r.from("a", "nobody")
	r.ready(missing)

	for deep := range mostDepth {
		if got := depth(&clusterpb.Placed{Labels: map[string]string{state.LabelForkedFrom: "x", state.LabelDepth: string(rune('1' + deep))}}); got != deep+1 {
			t.Errorf("depth %d, want %d", got, deep+1)
		}
	}
}

// The source stays until its memory is in the pool, and the fork can be deleted at any moment.
func TestPodForkEnds(t *testing.T) {
	t.Run("the source is deleted meanwhile", func(t *testing.T) {
		r := newRig(t)
		source, fork := podOf("web"), forkPodOf("copy", "web")
		r.create(source)
		r.ready(source)
		r.create(fork)
		r.until("it is captured", func() bool { return len(r.points()) == 1 })
		r.remove(source)
		time.Sleep(100 * time.Millisecond)
		if len(r.machines()) != 1 || r.machines()[0].GetWanted() != modelpb.Phase_PHASE_RUNNING {
			t.Fatal("the source did not wait for its point")
		}
		r.cluster.AdvancePoint(r.points()[0].GetId())
		r.ready(fork)
		r.until("the source is gone", func() bool { return len(r.machines()) == 1 })
		r.until("the point is gone", func() bool { return len(r.points()) == 0 })
		r.remove(fork)
		r.nothingLeft()
	})
	t.Run("the fork is deleted before the point is ready", func(t *testing.T) {
		r := newRig(t)
		source, fork := podOf("web"), forkPodOf("copy", "web")
		r.create(source)
		r.ready(source)
		r.create(fork)
		r.until("it is captured", func() bool { return len(r.points()) == 1 })
		r.remove(fork)
		r.until("the point is gone", func() bool { return len(r.points()) == 0 })
		r.remove(source)
		r.nothingLeft()
	})
	t.Run("the capture fails", func(t *testing.T) {
		r := newRig(t)
		source, fork := podOf("web"), forkPodOf("copy", "web")
		r.create(source)
		r.ready(source)
		r.create(fork)
		r.until("it is captured", func() bool { return len(r.points()) == 1 })
		first := r.points()[0].GetId()
		stop := &machinepb.StopRequest{Machine: r.machineOf(source).GetId(), Force: proto.Bool(true)}
		if _, err := r.api.Machine.Stop(t.Context(), stop); err != nil { // and the point fails with it
			t.Fatal(err)
		}
		r.until("it is captured again", func() bool { all := r.points(); return len(all) == 1 && all[0].GetId() != first })
		r.cluster.AdvancePoint(r.points()[0].GetId())
		r.ready(fork)
	})
	t.Run("the fork does not come to an identity", func(t *testing.T) {
		r := newRig(t, fakecontrol.PointsReadyAtOnce())
		source, fork := podOf("web"), forkPodOf("copy", "web")
		r.create(source)
		r.ready(source)
		tries := 0
		answer := func(*agentv1.Identity) (*agentv1.Reidentified, error) {
			if tries++; tries < 3 {
				return &agentv1.Reidentified{OnForkExit: 3}, nil
			}
			return nil, nil
		}
		r.reidentify.Store(&answer)
		r.create(fork)
		r.ready(fork)
		if creates, captures := len(r.cluster.Calls("Machine.Create")), len(r.cluster.Calls("Machine.Capture")); creates != 4 || captures != 1 {
			t.Errorf("%d creates and %d captures", creates, captures)
		}
		r.until("the point is gone", func() bool { return len(r.points()) == 0 })
	})
}

// A controller that starts anew goes on with the point of the last one, and finds one that nobody needs any more.
func TestPodForkAcrossRestart(t *testing.T) {
	for _, gone := range []bool{false, true} {
		t.Run(map[bool]string{false: "the fork is still wanted", true: "the fork was deleted"}[gone], func(t *testing.T) {
			r := newRig(t)
			source, fork := podOf("web"), forkPodOf("copy", "web")
			r.create(source)
			r.ready(source)
			r.create(fork)
			r.until("it is captured", func() bool { return len(r.points()) == 1 })
			r.stopNow()
			if gone {
				r.gone(fork)
			}
			r.cluster.AdvancePoint(r.points()[0].GetId())
			r.restart()
			for _, name := range []string{"web", "copy"} {
				if pod, err := r.kube.CoreV1().Pods("default").Get(t.Context(), name, metav1.GetOptions{}); err == nil {
					_ = r.CreatePod(t.Context(), pod)
				}
			}
			if !gone {
				r.ready(fork)
				r.from("copy", "web")
			}
			r.until("the point is gone", func() bool { return len(r.points()) == 0 })
			if captures := len(r.cluster.Calls("Machine.Capture")); captures != 1 {
				t.Errorf("%d captures", captures)
			}
		})
	}
}

// The answers that are lost cost neither a second point that stays nor a second machine.
func TestPodForkAnswersThatAreLost(t *testing.T) {
	for _, method := range []string{"Machine.Capture", "Point.Ready", "Point.List", "Point.Remove", "Disk.Copy", "Machine.Create"} {
		t.Run(method, func(t *testing.T) {
			t.Parallel()
			r := newRig(t, fakecontrol.PointsReadyAtOnce())
			source, fork := podOf("web"), forkPodOf("copy", "web")
			r.create(source)
			r.ready(source)
			r.cluster.FailNextAfterChange(method, errors.New("the answer is lost"), 1)
			r.create(fork)
			r.ready(fork)
			r.from("copy", "web")
			r.until("the point is gone", func() bool { return len(r.points()) == 0 })
			if m, d, _ := r.left(); m != 2 || d != 2 {
				t.Errorf("%d machines, %d disks", m, d)
			}
		})
	}
}

// The source is deleted once its memory is in the pool, and the fork has to wait for room.
func TestSourceDeletedBeforeForkIsMade(t *testing.T) {
	r := newRig(t)
	source, fork := podOf("web"), forkPodOf("copy", "web")
	r.create(source)
	r.ready(source)
	r.create(fork)
	r.until("it is captured", func() bool { return len(r.points()) == 1 })
	r.cluster.FailNext("Machine.Create", &client.Failure{Class: client.Exhausted, Message: "no worker has room", Detail: &modelpb.NoRoom{}}, 3)
	r.cluster.AdvancePoint(r.points()[0].GetId())
	r.until("the fork waits for room", func() bool { return len(r.cluster.Calls("Machine.Create")) >= 2 })
	r.remove(source)
	r.until("the source is gone", func() bool { return len(r.machines()) == 0 })
	time.Sleep(3 * time.Second)
	if waits(r.status(fork)) != "" {
		t.Fatalf("the fork waits: %+v", r.container(fork).State.Waiting)
	}
}

// The source is deleted while the cluster is asked for its capture.
func TestSourceDeletedDuringCapture(t *testing.T) {
	r := newRig(t)
	source, fork := podOf("web"), forkPodOf("copy", "web")
	r.create(source)
	r.ready(source)
	time.Sleep(1200 * time.Millisecond)
	r.cluster.Latency("Machine.Capture", 700*time.Millisecond)
	r.create(fork)
	r.until("the capture is asked for", func() bool { return len(r.cluster.Calls("Machine.Capture")) == 1 })
	r.remove(source)
	time.Sleep(300 * time.Millisecond)
	if n := len(r.cluster.Calls("Machine.Stop")); n > 0 {
		t.Errorf("the source was asked to stop while it was being captured")
	}
	time.Sleep(700 * time.Millisecond)
	if all := r.points(); len(all) != 1 || all[0].Failed != nil {
		t.Errorf("the points are %v", all)
	}
}

// The controller starts anew while the point is written, and then the source is deleted.
func TestSourceDeletedAfterRestart(t *testing.T) {
	r := newRig(t)
	source, fork := podOf("web"), forkPodOf("copy", "web")
	r.create(source)
	r.ready(source)
	r.create(fork)
	r.until("it is captured", func() bool { return len(r.points()) == 1 })
	r.restart()
	for _, name := range []string{"web", "copy"} {
		pod, err := r.kube.CoreV1().Pods("default").Get(t.Context(), name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		_ = r.CreatePod(t.Context(), pod)
	}
	time.Sleep(300 * time.Millisecond)
	r.remove(source)
	time.Sleep(500 * time.Millisecond)
	if all := r.points(); len(all) != 1 || all[0].Failed != nil || len(r.machines()) != 1 {
		t.Errorf("the source did not wait for its point: %d machines, points %v", len(r.machines()), all)
	}
}

// One pod is forked again and again. Each capture adds a layer to its memory.
func TestCapturesOfOneSource(t *testing.T) {
	r := newRig(t, fakecontrol.PointsReadyAtOnce())
	source := podOf("web")
	r.create(source)
	r.ready(source)
	for i := range 8 {
		fork := forkPodOf(strings.Repeat("x", i+4), "web")
		r.create(fork)
		r.ready(fork)
		r.from(fork.Name, "web")
		r.remove(fork)
	}
	more := forkPodOf(strings.Repeat("x", 12), "web")
	r.create(more)
	r.until("one more is refused", func() bool { return waits(r.status(more)) == reasonCreateFailed })
	if message := r.container(more).State.Waiting.Message; !strings.Contains(message, "as often as a machine can be") {
		t.Errorf("it waits with %q", message)
	}
	if n := len(r.cluster.Calls("Machine.Capture")); n != 8 || r.machineOf(source).GetLabels()[forkscale.LabelCaptures] != "8" {
		t.Errorf("one machine was captured %d times; its labels: %v", n, r.machineOf(source).GetLabels())
	}
}

// A fork can be forked, but not for ever: each adds a layer.
func TestPodForkOfForks(t *testing.T) {
	r := newRig(t, fakecontrol.PointsReadyAtOnce())
	first := podOf("web")
	r.create(first)
	r.ready(first)
	source := "web"
	for i := range mostDepth {
		fork := forkPodOf(strings.Repeat("y", i+4), source)
		r.create(fork)
		r.ready(fork)
		r.from(fork.Name, source)
		source = fork.Name
		if got := depth(r.machineOf(fork)); got != i+1 {
			t.Fatalf("depth %d, want %d", got, i+1)
		}
	}
	more := forkPodOf(strings.Repeat("y", 14), source)
	r.create(more)
	r.until("one more is refused", func() bool { return waits(r.status(more)) == reasonCreateFailed })
	if message := r.container(more).State.Waiting.Message; !strings.Contains(message, "a fork of a fork, 8 times over") {
		t.Errorf("it waits with %q", message)
	}
}

// The fork runs what its source runs, also when the image's name stands for another by now.
func TestPodForkKeepsImage(t *testing.T) {
	r := newRig(t, fakecontrol.PointsReadyAtOnce())
	source, fork := podOf("web"), forkPodOf("copy", "web")
	r.create(source)
	r.ready(source)
	was := r.container(source).ImageID
	if _, err := r.api.Disk.Update(t.Context(), &diskpb.UpdateRequest{Disk: r.image.GetId(), Described: &modelpb.Described{
		Labels: &modelpb.Labels{Labels: state.Labels(r.image.GetLabels()).With(state.LabelImageDigest, "sha256:ffff")}}}); err != nil {
		t.Fatal(err)
	}
	r.image.Labels = state.Labels(r.image.GetLabels()).With(state.LabelImageDigest, "sha256:ffff")
	r.create(fork)
	r.ready(fork)
	if is := r.container(fork).ImageID; is != was || was == "" {
		t.Errorf("the fork has the image %q, and its source %q", is, was)
	}
}
