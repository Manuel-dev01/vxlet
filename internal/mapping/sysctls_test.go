package mapping

import (
	"errors"
	"reflect"
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
)

func TestParseSysctls(t *testing.T) {
	for list, want := range map[string][]string{
		"": nil, " , ": nil, "net.core.somaxconn": {"net.core.somaxconn"},
		"kernel.msg*, net.*,vm.max_map_count": {"kernel.msg*", "net.*", "vm.max_map_count"},
		"net/ipv4/conf/eth0.1/forwarding":     {"net.ipv4.conf.eth0/1.forwarding"},
		"*":                                   {"*"},
	} {
		if got, err := ParseSysctls(list); err != nil || !slices.Equal(got, want) {
			t.Errorf("%q: %v, %v", list, got, err)
		}
	}
	for _, list := range []string{"net.*.x", "Kernel.sem", "net..core", "net.core.", "a b", "net.core.x=1"} {
		if got, err := ParseSysctls(list); err == nil {
			t.Errorf("%q was taken for %v", list, got)
		}
	}
}

func withSysctls(names ...string) *corev1.Pod {
	context := &corev1.PodSecurityContext{}
	for _, name := range names {
		context.Sysctls = append(context.Sysctls, corev1.Sysctl{Name: name, Value: "1"})
	}
	return &corev1.Pod{Spec: corev1.PodSpec{SecurityContext: context}}
}

func TestSysctlsAllowed(t *testing.T) {
	for _, c := range []struct {
		name, allowed string
		refused       bool
	}{
		{"kernel.shm_rmid_forced", "", false},
		{"kernel/shm_rmid_forced", "", false},
		{"net.ipv4.tcp_rmem", "", false},
		{"kernel.msgmax", "", true},
		{"kernel.msgmax", "kernel.msgmax", false},
		{"kernel/msgmax", "kernel.msg*", false},
		{"kernel.msgmax", "kernel.msgmn", true},
		{"kernel.msgmax", "kernel.msg", true},
		{"kernel.shm_rmid_forced_not", "", true},
	} {
		allowed, err := ParseSysctls(c.allowed)
		if err != nil {
			t.Fatal(err)
		}
		err = SysctlsAllowed(withSysctls("net.ipv4.tcp_syncookies", c.name), allowed)
		var why *Error
		if refused := errors.As(err, &why); refused != c.refused || refused && why.Reason != "SysctlForbidden" {
			t.Errorf("%s with %q allowed: %v", c.name, c.allowed, err)
		}
	}
	if err := SysctlsAllowed(&corev1.Pod{}, nil); err != nil {
		t.Error(err)
	}
}

func TestSysctlsAreForTheAgent(t *testing.T) {
	plan := mustPlan(t, input(func(pod *corev1.Pod, _ *corev1.Container) {
		pod.Spec.SecurityContext = withSysctls("net.ipv4.ip_local_port_range", "kernel/shm_rmid_forced").Spec.SecurityContext
	}))
	want := []agentv1.ConfigSysctl{{Name: "net.ipv4.ip_local_port_range", Value: "1"}, {Name: "kernel.shm_rmid_forced", Value: "1"}}
	if !reflect.DeepEqual(plan.Agent.Sysctls, want) {
		t.Errorf("the agent sets %v", plan.Agent.Sysctls)
	}
	// An agent that does not know them must refuse the pod, and its command must wait for the agent's word.
	if plan.Agent.Version != agentv1.ConfigVersionSysctls || plan.Agent.Main == nil {
		t.Errorf("the configuration has version %d, and the main container is managed: %v", plan.Agent.Version, plan.Agent.Main != nil)
	}
	if len(plan.Warnings) > 0 {
		t.Errorf("it is warned of %q", plan.Warnings)
	}
	if plain := mustPlan(t, input(nil)); plain.Agent.Version != agentv1.ConfigVersion || plain.Agent.Main != nil {
		t.Errorf("a pod without any has the configuration %+v", plain.Agent)
	}
}
