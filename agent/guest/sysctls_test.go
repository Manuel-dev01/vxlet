package guest

import (
	"errors"
	"slices"
	"strings"
	"testing"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	initpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/init"
)

func TestSysctlPath(t *testing.T) {
	for name, want := range map[string]string{
		"kernel.shm_rmid_forced":         "/proc/sys/kernel/shm_rmid_forced",
		"net.ipv4.conf.eth0/1.rp_filter": "/proc/sys/net/ipv4/conf/eth0.1/rp_filter",
		"net.//.//.x":                    "", "": "", "net..x": "", "/.x": "",
	} {
		if got, err := sysctlPath(name); got != want || (err != nil) != (want == "") {
			t.Errorf("%q: %q, %v", name, got, err)
		}
	}
}

func (f *fake) sysctls() (made []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, one := range f.did {
		if name, is := strings.CutPrefix(one, "sysctl "); is {
			made = append(made, name)
		}
	}
	return made
}

func TestSysctlsAreMadeBeforeTheCommandStarts(t *testing.T) {
	p := newPod(t)
	config := configOf("web", sourceUID, "token", 1)
	config.Cluster.ServiceCIDR = "" // no Services to wait for
	config.Sysctls = []agentv1.ConfigSysctl{{Name: "net.ipv4.ip_unprivileged_port_start", Value: "1024"}, {Name: "kernel.shm_rmid_forced", Value: "1"}}
	want := []string{"net.ipv4.ip_unprivileged_port_start=1024", "kernel.shm_rmid_forced=1"}

	p.kernel.sysctl = errors.New("invalid argument")
	p.configure(config)
	if p.isReady() || !Held(p.root, p.kernel.boot) {
		t.Error("the command may start although a setting could not be made")
	}
	if why := p.status().NotReady; !strings.Contains(why, "ip_unprivileged_port_start") || !strings.Contains(why, "invalid argument") {
		t.Errorf("the pod is not ready since %q", why)
	}

	// The machine is started again: the kernel has forgotten them.
	p.kernel.sysctl, p.kernel.did, p.kernel.boot = nil, nil, "boot-2"
	p.restart()
	p.configure(config)
	if got := p.kernel.sysctls(); !slices.Equal(got, want) {
		t.Errorf("after a boot %q were made", got)
	}
	if !p.kernel.lowPorts || !p.isReady() || Held(p.root, p.kernel.boot) {
		t.Error("the command may not start")
	}

	// A fork gets its own, which can be others when it was asked for by name.
	p.kernel.did, p.kernel.address, p.machine = nil, "10.64.0.11", "mch_2"
	p.hook(initpb.Hook_HOOK_AFTER_START_FROM_POINT)
	fork := configOf("fork", forkUID, "other", 2)
	fork.Sysctls = config.Sysctls[1:]
	p.configure(fork)
	if got := p.kernel.sysctls(); !slices.Equal(got, want[1:]) {
		t.Errorf("in a fork %q were made", got)
	}
}
