package provider

import (
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
)

func TestAPodWithASysctlThatIsNotAllowedFails(t *testing.T) {
	r := newRig(t)
	asks := func(name string) func(*corev1.Pod) {
		return func(pod *corev1.Pod) {
			pod.Spec.SecurityContext = &corev1.PodSecurityContext{Sysctls: []corev1.Sysctl{{Name: name, Value: "1000"}}}
		}
	}
	bad := podOf("bad", asks("kernel.msgmax"))
	r.create(bad)
	r.until("the pod failed", func() bool { return r.status(bad).Phase == corev1.PodFailed })
	status := r.status(bad)
	if status.Reason != "SysctlForbidden" || !strings.Contains(status.Message, "kernel.msgmax") {
		t.Errorf("it failed with %s: %s", status.Reason, status.Message)
	}
	if waiting := status.ContainerStatuses[0].State.Waiting; waiting == nil || waiting.Reason != "SysctlForbidden" {
		t.Errorf("its container is %+v", status.ContainerStatuses[0].State)
	}
	if n := len(r.machines()); n != 0 {
		t.Errorf("there are %d machines", n)
	}

	r.AllowedSysctls = []string{"kernel.msg*"}
	good := podOf("allowed", asks("kernel.msgmax"))
	r.create(good)
	r.ready(good)
}
