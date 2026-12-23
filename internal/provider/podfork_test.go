package provider

import (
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
	"github.com/Manuel-dev01/vxlet/internal/state"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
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
