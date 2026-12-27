package provider

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/internal/mapping"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

// debugWith adds an ephemeral container, as the API server's subresource does.
func debugWith(name string, change ...func(*corev1.EphemeralContainerCommon)) func(*corev1.Pod) {
	return func(p *corev1.Pod) {
		one := corev1.EphemeralContainerCommon{Name: name, Image: "busybox", Command: []string{"sh"}, Stdin: true, TTY: true}
		for _, change := range change {
			change(&one)
		}
		p.Spec.EphemeralContainers = append(p.Spec.EphemeralContainers, corev1.EphemeralContainer{EphemeralContainerCommon: one, TargetContainerName: "main"})
	}
}

// comes changes a pod in Kubernetes. virtual-kubelet does not hand such a change over: it is only seen.
func (r *rig) comes(pod *corev1.Pod, change func(*corev1.Pod)) {
	r.t.Helper()
	now, err := r.kube.CoreV1().Pods(pod.Namespace).Get(r.t.Context(), pod.Name, metav1.GetOptions{})
	if err != nil {
		r.t.Fatal(err)
	}
	change(now)
	if now, err = r.kube.CoreV1().Pods(pod.Namespace).Update(r.t.Context(), now, metav1.UpdateOptions{}); err != nil {
		r.t.Fatal(err)
	}
	_ = r.pods.Update(now)
	r.Seen(now)
}

func (r *rig) ephemeral(pod *corev1.Pod, name string) corev1.ContainerState {
	for _, one := range r.status(pod).EphemeralContainerStatuses {
		if one.Name == name {
			return one.State
		}
	}
	return corev1.ContainerState{}
}

func (r *rig) debugged(pod *corev1.Pod, name string) {
	r.t.Helper()
	r.until(name+" runs", func() bool { return r.ephemeral(pod, name).Running != nil })
}

func TestEphemeralContainers(t *testing.T) {
	t.Parallel()
	for name, change := range map[string]func(*corev1.Pod){"alone": func(*corev1.Pod) {}, "with others": withOthers} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := newRealRig(t, ends("migrate", 0))
			pod := podOf("web", change)
			r.create(pod)
			r.ready(pod)
			before := r.status(pod)
			r.comes(pod, debugWith("debug"))
			r.debugged(pod, "debug")
			r.comes(pod, debugWith("more"))
			r.debugged(pod, "more")
			now := r.status(pod)
			if now.Phase != corev1.PodRunning || !is(now, corev1.PodReady) || len(now.ContainerStatuses) != len(before.ContainerStatuses) || now.ContainerStatuses[0].RestartCount != 0 {
				t.Errorf("the pod is %+v", now)
			}
			var blocks []string
			for _, device := range r.machines()[0].GetShape().GetDevices() {
				if block := device.GetBlock(); strings.HasPrefix(block.GetName(), mapping.EphemeralBlock) {
					blocks = append(blocks, block.GetName()+" "+block.GetMountAt())
				}
			}
			if want := []string{"eph0 " + agentv1.ContainerRoot("debug"), "eph1 " + agentv1.ContainerRoot("more")}; !slices.Equal(blocks, want) {
				t.Errorf("disks %q, want %q", blocks, want)
			}

			// A controller that starts anew leaves them as they are.
			r.restart()
			r.until("the pod is taken up", func() bool { _, err := r.Machine("default", "web"); return err == nil })
			r.agent().EndContainer("debug", 4)
			r.until("it ended", func() bool { return r.ephemeral(pod, "debug").Terminated != nil })
			if end := r.ephemeral(pod, "debug").Terminated; end.ExitCode != 4 || r.ephemeral(pod, "more").Running == nil || !is(r.status(pod), corev1.PodReady) {
				t.Errorf("status %+v", r.status(pod))
			}
			if n := len(r.machines()[0].GetShape().GetDevices()); n != 2+len(mapping.Besides(pod))+len(blocks) { // the net, and a disk each
				t.Errorf("%d devices", n)
			}

			// One whose machine was stopped has ended, and is never started again.
			if _, err := r.api.Machine.Stop(t.Context(), &machinepb.StopRequest{Machine: r.machines()[0].Id, Force: proto.Bool(true)}); err != nil {
				t.Fatal(err)
			}
			r.until("the other ended too", func() bool { return r.ephemeral(pod, "more").Terminated != nil })
			if end := r.ephemeral(pod, "more").Terminated; end.ExitCode != 137 {
				t.Errorf("it ended as %+v", end)
			}
			r.ready(pod)
			if r.ephemeral(pod, "more").Terminated == nil || r.ephemeral(pod, "debug").Terminated.ExitCode != 4 {
				t.Errorf("status %+v", r.status(pod))
			}
			if err := r.DeletePod(t.Context(), pod); err != nil {
				t.Fatal(err)
			}
			r.nothingLeft()
		})
	}
}

// A machine on its way refuses a disk for a moment, and answers can be lost.
func TestEphemeralContainerIsTriedAgain(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	pod := podOf("web")
	r.create(pod)
	r.ready(pod)
	r.cluster.Override("Machine.Plug", func(context.Context, proto.Message) (proto.Message, error) {
		return nil, errors.New("the machine cannot do this in the phase it is in")
	})
	r.comes(pod, debugWith("debug"))
	r.until("it waits with a reason", func() bool {
		waiting := r.ephemeral(pod, "debug").Waiting
		return waiting != nil && strings.Contains(waiting.Message, "the phase it is in")
	})
	r.cluster.Override("Machine.Plug", nil)
	r.debugged(pod, "debug")
	if _, disks, _ := r.left(); disks != 2 { // the pod's and its own
		t.Errorf("%d disks", disks)
	}
}

func TestEphemeralContainerThatCannotBe(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	pod := podOf("web")
	r.create(pod)
	r.ready(pod)
	r.comes(pod, debugWith("bad", func(k *corev1.EphemeralContainerCommon) {
		k.VolumeMounts = []corev1.VolumeMount{{Name: "none", MountPath: "/x"}}
	}))
	r.until("told why", func() bool {
		waiting := r.ephemeral(pod, "bad").Waiting
		return waiting != nil && waiting.Reason == mapping.ReasonConfig && strings.Contains(waiting.Message, `"none"`)
	})
	r.comes(pod, debugWith("good"))
	r.debugged(pod, "good") // the one before it does not hold it up
	if !is(r.status(pod), corev1.PodReady) {
		t.Error("the pod is not ready any more")
	}
}

// An agent of before would take the configuration, and leave the container out.
func TestEphemeralContainerWithAnOldAgent(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	r.oldAgents.Store(true)
	pod := podOf("web")
	r.create(pod)
	r.ready(pod)
	r.comes(pod, debugWith("debug"))
	r.until("told why", func() bool {
		waiting := r.ephemeral(pod, "debug").Waiting
		return waiting != nil && strings.Contains(waiting.Message, "start the pod anew")
	})
	if n := len(r.machines()[0].GetShape().GetDevices()); n != 2 || !is(r.status(pod), corev1.PodReady) {
		t.Errorf("%d devices, status %+v", n, r.status(pod))
	}
}

func TestKubectlWithAnEphemeralContainer(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	r.cluster.OnExec(func(_ context.Context, command fakecontrol.Command) (fakecontrol.Ran, error) {
		return fakecontrol.Ran{Output: []byte(command.User + " " + strings.Join(command.Args[1:], " "))}, nil
	})
	pod := podOf("web")
	r.create(pod)
	r.ready(pod)
	r.comes(pod, debugWith("debug"))
	r.debugged(pod, "debug")
	exec := &session{}
	if err := r.RunInContainer(t.Context(), "default", "web", "debug", []string{"echo", "marco"}, exec); err != nil || exec.out.String() != "0:0 enter --container=debug -- echo marco" {
		t.Errorf("exec gives %q, %v", exec.out.String(), err)
	}
	attached := &session{in: strings.NewReader("typed")}
	if err := r.AttachToContainer(t.Context(), "default", "web", "debug", attached); err != nil || attached.out.String() != "0:0 attach --container=debug --stdin" {
		t.Errorf("attach gives %q, %v", attached.out.String(), err)
	}
}

// The main container's terminal is reached through the agent as well.
func TestAttachToTheMainContainer(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	r.cluster.OnExec(func(_ context.Context, command fakecontrol.Command) (fakecontrol.Ran, error) {
		return fakecontrol.Ran{Output: []byte(strings.Join(command.Args[1:], " "))}, nil
	})
	pod := podOf("web", func(p *corev1.Pod) { p.Spec.Containers[0].Stdin, p.Spec.Containers[0].TTY = true, true })
	r.create(pod)
	r.ready(pod)
	for _, name := range []string{"main", ""} {
		attached := &session{in: strings.NewReader("typed")}
		if err := r.AttachToContainer(t.Context(), "default", "web", name, attached); err != nil || attached.out.String() != "attach --container=main --stdin" {
			t.Errorf("attach to %q gives %q, %v", name, attached.out.String(), err)
		}
	}
}
