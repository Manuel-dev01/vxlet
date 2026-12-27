package mapping

import (
	"fmt"
	"regexp"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
)

// ReasonSysctl is the kubelet's reason for a pod that asks for a kernel setting that is not allowed. The pod fails.
const ReasonSysctl = "SysctlForbidden"

// safeSysctls are those that a kubelet lets every pod set. The kernel of virtax's machines has them all.
var safeSysctls = []string{
	"kernel.shm_rmid_forced",
	"net.ipv4.ip_local_port_range",
	"net.ipv4.ip_local_reserved_ports",
	"net.ipv4.ip_unprivileged_port_start",
	"net.ipv4.ping_group_range",
	"net.ipv4.tcp_fin_timeout",
	"net.ipv4.tcp_keepalive_intvl",
	"net.ipv4.tcp_keepalive_probes",
	"net.ipv4.tcp_keepalive_time",
	"net.ipv4.tcp_rmem",
	"net.ipv4.tcp_syncookies",
	"net.ipv4.tcp_wmem",
}

// sysctlPattern is Kubernetes' own: a name, whose last part may end in *.
var sysctlPattern = regexp.MustCompile(`^([a-z0-9]([-_a-z0-9]*[a-z0-9])?[./])*([a-z0-9][-_a-z0-9]*)?[a-z0-9*]$`)

// maxSysctl is the longest that Kubernetes lets a name be.
const maxSysctl = 253

// ParseSysctls reads the list of the settings that pods may have besides the safe ones, such as
// "net.core.somaxconn,kernel.msg*". A kubelet takes only those that Linux keeps for each pod apart. Here a pod has a
// kernel of its own, so any will do.
func ParseSysctls(list string) (allowed []string, err error) {
	for one := range strings.SplitSeq(list, ",") {
		if one = strings.TrimSpace(one); one == "" {
			continue
		}
		if len(one) > maxSysctl || !sysctlPattern.MatchString(one) {
			return nil, fmt.Errorf("%q is neither the name of a kernel setting nor the beginning of one with a * after it", one)
		}
		allowed = append(allowed, sysctlName(one))
	}
	return allowed, nil
}

// sysctlName is a name with dots between its parts, as sysctl prints it. It can be written with slashes too, and a dot
// is part of a part then: net/ipv4/conf/eth0.1/forwarding is net.ipv4.conf.eth0/1.forwarding.
func sysctlName(name string) string {
	if first := strings.IndexAny(name, "./"); first < 0 || name[first] == '.' {
		return name
	}
	return strings.Map(func(r rune) rune {
		switch r {
		case '.':
			return '/'
		case '/':
			return '.'
		}
		return r
	}, name)
}

// SysctlsAllowed refuses a pod that asks for a kernel setting that is neither safe nor among those allowed, which
// ParseSysctls gave.
func SysctlsAllowed(pod *corev1.Pod, allowed []string) error {
	if pod.Spec.SecurityContext == nil {
		return nil
	}
	for _, one := range pod.Spec.SecurityContext.Sysctls {
		name := sysctlName(one.Name)
		if !slices.Contains(safeSysctls, name) && !slices.ContainsFunc(allowed, func(pattern string) bool {
			prefix, is := strings.CutSuffix(pattern, "*")
			return name == pattern || is && strings.HasPrefix(name, prefix)
		}) {
			return &Error{Reason: ReasonSysctl, Event: ReasonSysctl, Message: fmt.Sprintf("forbidden sysctl: %q not allowlisted", name)}
		}
	}
	return nil
}

// sysctls are what the agent is to set. They keep the pod's order, since the kernel takes some only after others.
func sysctls(pod *corev1.Pod) (all []agentv1.ConfigSysctl) {
	if s := pod.Spec.SecurityContext; s != nil {
		for _, one := range s.Sysctls {
			all = append(all, agentv1.ConfigSysctl{Name: sysctlName(one.Name), Value: one.Value})
		}
	}
	return all
}
