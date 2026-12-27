package netsvc

import (
	"fmt"
	"math/rand/v2"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/Manuel-dev01/vxlet/agent/nft"
	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
)

var serviceCIDR = netip.MustParsePrefix("10.43.0.0/16")

func tcp(name string, port int32) corev1.ServicePort {
	return corev1.ServicePort{Name: name, Protocol: corev1.ProtocolTCP, Port: port}
}

func udp(name string, port int32) corev1.ServicePort {
	return corev1.ServicePort{Name: name, Protocol: corev1.ProtocolUDP, Port: port}
}

func service(name, ip string, ports ...corev1.ServicePort) *corev1.Service {
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: name, UID: types.UID(name)},
		Spec:       corev1.ServiceSpec{Type: corev1.ServiceTypeClusterIP, ClusterIP: ip, ClusterIPs: []string{ip}, Ports: ports},
	}
}

func with(s *corev1.Service, change func(*corev1.Service)) *corev1.Service {
	change(s)
	return s
}

// outside makes the Service one of a type, with a node port for each of its ports.
func outside(s *corev1.Service, kind corev1.ServiceType, nodePorts ...int32) *corev1.Service {
	s.Spec.Type = kind
	for i, number := range nodePorts {
		s.Spec.Ports[i].NodePort = number
	}
	return s
}

func slicePort(name string, protocol corev1.Protocol, port int32) discoveryv1.EndpointPort {
	return discoveryv1.EndpointPort{Name: &name, Protocol: &protocol, Port: &port}
}

func slice(of, name string, ports []discoveryv1.EndpointPort, endpoints ...discoveryv1.Endpoint) *discoveryv1.EndpointSlice {
	return &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "default", Name: name, Labels: map[string]string{discoveryv1.LabelServiceName: of},
		},
		AddressType: discoveryv1.AddressTypeIPv4, Ports: ports, Endpoints: endpoints,
	}
}

func ports(p ...discoveryv1.EndpointPort) []discoveryv1.EndpointPort { return p }

// at is an endpoint with its ready, serving and terminating conditions: 't', 'f' or '-' for none.
func at(ip, conditions string) discoveryv1.Endpoint {
	read := func(c byte) *bool {
		if c == '-' {
			return nil
		}
		is := c == 't'
		return &is
	}
	return discoveryv1.Endpoint{Addresses: []string{ip}, Conditions: discoveryv1.EndpointConditions{
		Ready: read(conditions[0]), Serving: read(conditions[1]), Terminating: read(conditions[2]),
	}}
}

const (
	isReady   = "ttf"
	isUnready = "fff"
	isLeaving = "ftt"
	isGone    = "fft"
)

// text writes a table in one line for each port, so that a test can say what it wants in a string.
func text(table *agentv1.ServiceTable) string {
	var lines []string
	for _, s := range table.GetServices() {
		for _, p := range s.GetPorts() {
			line := fmt.Sprintf("%s/%s %s %s:%d/%s ->", s.GetNamespace(), s.GetName(), p.GetName(), s.GetClusterIp(), p.GetPort(), kubernetesName(p.GetProtocol()))
			if t := s.GetAffinitySeconds(); t > 0 {
				line = strings.Replace(line, " ->", fmt.Sprintf(" for %d s ->", t), 1)
			}
			if p.GetEntryPort() > 0 {
				line = strings.Replace(line, " ->", fmt.Sprintf(" and :%d ->", p.GetEntryPort()), 1)
			}
			if p.GetNodePort() > 0 {
				line = strings.Replace(line, " ->", fmt.Sprintf(" at node:%d ->", p.GetNodePort()), 1)
			}
			for _, e := range p.GetEndpoints() {
				line += fmt.Sprintf(" %s:%d", e.GetAddress(), e.GetPort())
			}
			lines = append(lines, line)
		}
	}
	return strings.Join(lines, "\n")
}

func reasons(skipped []Skipped) string {
	var lines []string
	for _, s := range skipped {
		served := "left out"
		if s.Served {
			served = "served"
		}
		lines = append(lines, strings.TrimSpace(fmt.Sprintf("%s %s %s", s.Name, s.Port, s.Reason))+" "+served)
	}
	return strings.Join(lines, "\n")
}

func TestBuildTable(t *testing.T) {
	web := ports(slicePort("", corev1.ProtocolTCP, 8080))
	for _, c := range []struct {
		name     string
		services []*corev1.Service
		slices   []*discoveryv1.EndpointSlice
		want     string
		skipped  string
	}{
		{name: "nothing"},
		{
			name:     "ready endpoints alone while there are any",
			services: []*corev1.Service{service("web", "10.43.0.1", tcp("", 80))},
			slices: []*discoveryv1.EndpointSlice{slice("web", "web-1", web,
				at("10.0.0.3", isReady), at("10.0.0.1", isLeaving), at("10.0.0.2", isUnready), at("10.0.0.10", isReady))},
			want: "default/web  10.43.0.1:80/TCP -> 10.0.0.3:8080 10.0.0.10:8080",
		},
		{
			name:     "none ready: those serving while terminating",
			services: []*corev1.Service{service("web", "10.43.0.1", tcp("", 80))},
			slices: []*discoveryv1.EndpointSlice{slice("web", "web-1", web,
				at("10.0.0.1", isLeaving), at("10.0.0.2", isUnready), at("10.0.0.3", isGone),
				// Serving but neither ready nor terminating is not in kube-proxy's fallback.
				at("10.0.0.4", "ftf"))},
			want: "default/web  10.43.0.1:80/TCP -> 10.0.0.1:8080",
		},
		{
			name:     "conditions that are not given",
			services: []*corev1.Service{service("a", "10.43.0.1", tcp("", 80)), service("b", "10.43.0.2", tcp("", 80))},
			slices: []*discoveryv1.EndpointSlice{
				slice("a", "a-1", web, at("10.0.0.1", "---"), at("10.0.0.2", "f--")),
				slice("b", "b-1", web, at("10.0.0.3", "f-t"), at("10.0.0.4", "ft-")),
			},
			want: "default/a  10.43.0.1:80/TCP -> 10.0.0.1:8080\ndefault/b  10.43.0.2:80/TCP -> 10.0.0.3:8080",
		},
		{
			name:     "ready and terminating is ready, as with publishNotReadyAddresses",
			services: []*corev1.Service{service("web", "10.43.0.1", tcp("", 80))},
			slices:   []*discoveryv1.EndpointSlice{slice("web", "web-1", web, at("10.0.0.1", "tft"))},
			want:     "default/web  10.43.0.1:80/TCP -> 10.0.0.1:8080",
		},
		{
			name:     "no endpoints: still in the table",
			services: []*corev1.Service{service("a", "10.43.0.1", tcp("", 80)), service("b", "10.43.0.2", tcp("", 80))},
			slices:   []*discoveryv1.EndpointSlice{slice("b", "b-1", web, at("10.0.0.1", isUnready))},
			want:     "default/a  10.43.0.1:80/TCP ->\ndefault/b  10.43.0.2:80/TCP ->",
		},
		{
			name:     "a named target port with a number for each slice",
			services: []*corev1.Service{service("web", "10.43.0.1", tcp("http", 80), tcp("admin", 81))},
			slices: []*discoveryv1.EndpointSlice{
				slice("web", "web-1", ports(slicePort("http", corev1.ProtocolTCP, 8080), slicePort("admin", corev1.ProtocolTCP, 9000)), at("10.0.0.1", isReady)),
				slice("web", "web-2", ports(slicePort("http", corev1.ProtocolTCP, 3000)), at("10.0.0.2", isReady)),
			},
			want: "default/web http 10.43.0.1:80/TCP -> 10.0.0.1:8080 10.0.0.2:3000\ndefault/web admin 10.43.0.1:81/TCP -> 10.0.0.1:9000",
		},
		{
			name:     "matched by name and not by number",
			services: []*corev1.Service{service("web", "10.43.0.1", tcp("http", 80))},
			slices:   []*discoveryv1.EndpointSlice{slice("web", "web-1", ports(slicePort("other", corev1.ProtocolTCP, 80)), at("10.0.0.1", isReady))},
			want:     "default/web http 10.43.0.1:80/TCP ->",
		},
		{
			name:     "the fallback is for each port alone",
			services: []*corev1.Service{service("web", "10.43.0.1", tcp("a", 80), tcp("b", 81))},
			slices: []*discoveryv1.EndpointSlice{
				slice("web", "web-1", ports(slicePort("a", corev1.ProtocolTCP, 1), slicePort("b", corev1.ProtocolTCP, 2)), at("10.0.0.1", isLeaving)),
				slice("web", "web-2", ports(slicePort("a", corev1.ProtocolTCP, 1)), at("10.0.0.2", isReady)),
			},
			want: "default/web a 10.43.0.1:80/TCP -> 10.0.0.2:1\ndefault/web b 10.43.0.1:81/TCP -> 10.0.0.1:2",
		},
		{
			name:     "an endpoint in two slices counts once, and ready wins",
			services: []*corev1.Service{service("web", "10.43.0.1", tcp("", 80))},
			slices: []*discoveryv1.EndpointSlice{
				slice("web", "web-1", web, at("10.0.0.1", isReady), at("10.0.0.2", isLeaving)),
				slice("web", "web-2", web, at("10.0.0.1", isReady), at("10.0.0.2", isReady)),
			},
			want: "default/web  10.43.0.1:80/TCP -> 10.0.0.1:8080 10.0.0.2:8080",
		},
		{
			name:     "slices of another Service, namespace or address type, and of none",
			services: []*corev1.Service{service("web", "10.43.0.1", tcp("", 80))},
			slices: []*discoveryv1.EndpointSlice{
				slice("other", "web-1", web, at("10.0.0.1", isReady)),
				func() *discoveryv1.EndpointSlice {
					s := slice("web", "web-2", web, at("10.0.0.2", isReady))
					s.Namespace = "elsewhere"
					return s
				}(),
				func() *discoveryv1.EndpointSlice {
					s := slice("web", "web-3", web, at("fd00::1", isReady))
					s.AddressType = discoveryv1.AddressTypeIPv6
					return s
				}(),
				func() *discoveryv1.EndpointSlice {
					s := slice("web", "web-4", web, at("10.0.0.4", isReady))
					s.Labels = nil
					return s
				}(),
				nil,
			},
			want: "default/web  10.43.0.1:80/TCP ->",
		},
		{
			name: "headless and ExternalName",
			services: []*corev1.Service{
				service("headless", corev1.ClusterIPNone, tcp("", 80)),
				// A Service changed to ExternalName may keep its old cluster IP in the object.
				with(service("external", "10.43.0.9", tcp("", 80)), func(s *corev1.Service) { s.Spec.Type = corev1.ServiceTypeExternalName }),
			},
			slices: []*discoveryv1.EndpointSlice{slice("headless", "h-1", web, at("10.0.0.1", isReady))},
		},
		{
			name:     "one port for TCP and UDP",
			services: []*corev1.Service{service("dns", "10.43.0.10", udp("dns", 53), tcp("dns-tcp", 53))},
			slices: []*discoveryv1.EndpointSlice{slice("dns", "dns-1",
				ports(slicePort("dns", corev1.ProtocolUDP, 53), slicePort("dns-tcp", corev1.ProtocolTCP, 53)), at("10.0.0.1", isReady))},
			want: "default/dns dns-tcp 10.43.0.10:53/TCP -> 10.0.0.1:53\ndefault/dns dns 10.43.0.10:53/UDP -> 10.0.0.1:53",
		},
		{
			name: "SCTP is left out, and the Service's other ports stay",
			services: []*corev1.Service{
				service("mixed", "10.43.0.1", tcp("http", 80), corev1.ServicePort{Name: "sig", Protocol: corev1.ProtocolSCTP, Port: 90}),
				service("only", "10.43.0.2", corev1.ServicePort{Protocol: corev1.ProtocolSCTP, Port: 90}),
			},
			want:    "default/mixed http 10.43.0.1:80/TCP ->",
			skipped: "mixed sig UnsupportedProtocol left out\nonly  UnsupportedProtocol left out",
		},
		{
			name:     "a protocol that is not given is TCP",
			services: []*corev1.Service{service("web", "10.43.0.1", corev1.ServicePort{Port: 80})},
			slices: []*discoveryv1.EndpointSlice{slice("web", "web-1",
				ports(discoveryv1.EndpointPort{Port: new(int32(8080))}), at("10.0.0.1", isReady))},
			want: "default/web  10.43.0.1:80/TCP -> 10.0.0.1:8080",
		},
		{
			name:     "a slice still of the port's old protocol",
			services: []*corev1.Service{service("web", "10.43.0.1", udp("quic", 443))},
			slices:   []*discoveryv1.EndpointSlice{slice("web", "web-1", ports(slicePort("quic", corev1.ProtocolTCP, 443)), at("10.0.0.1", isReady))},
			want:     "default/web quic 10.43.0.1:443/UDP ->",
		},
		{
			name: "served, without what the agent does not do",
			services: []*corev1.Service{
				with(service("affine", "10.43.0.1", tcp("", 80)), func(s *corev1.Service) { s.Spec.SessionAffinity = corev1.ServiceAffinityClientIP }),
				with(service("local", "10.43.0.2", tcp("", 80)), func(s *corev1.Service) {
					s.Spec.InternalTrafficPolicy = new(corev1.ServiceInternalTrafficPolicyLocal)
				}),
				with(service("node", "10.43.0.3", tcp("", 80)), func(s *corev1.Service) { s.Spec.ExternalIPs = []string{"192.0.2.1"} }),
				with(service("plain", "10.43.0.4", tcp("", 80)), func(s *corev1.Service) {
					s.Spec.SessionAffinity = corev1.ServiceAffinityNone
					s.Spec.InternalTrafficPolicy = new(corev1.ServiceInternalTrafficPolicyCluster)
				}),
			},
			want:    "default/affine  10.43.0.1:80/TCP for 10800 s ->\ndefault/local  10.43.0.2:80/TCP ->\ndefault/node  10.43.0.3:80/TCP ->\ndefault/plain  10.43.0.4:80/TCP ->",
			skipped: "local  InternalTrafficPolicyIgnored served\nnode  ExternalIPsIgnored served",
		},
		{
			name: "from outside",
			services: []*corev1.Service{
				outside(service("a", "10.43.0.1", tcp("http", 80), udp("quic", 80), tcp("none", 81)), corev1.ServiceTypeNodePort, 30080, 30080, 0),
				outside(service("b", "10.43.0.2", tcp("", 80)), corev1.ServiceTypeLoadBalancer, 32767),
				// One pod gets all that comes in for this one, straight to its port.
				with(outside(service("c", "10.43.0.3", tcp("", 80)), corev1.ServiceTypeNodePort, 30081), func(s *corev1.Service) {
					s.Spec.ExternalTrafficPolicy = corev1.ServiceExternalTrafficPolicyLocal
				}),
				// Of a time when it was one.
				outside(service("d", "10.43.0.4", tcp("", 80)), corev1.ServiceTypeClusterIP, 30082),
			},
			want: "default/a http 10.43.0.1:80/TCP and :62848 at node:30080 ->\ndefault/a quic 10.43.0.1:80/UDP and :62848 at node:30080 ->\ndefault/a none 10.43.0.1:81/TCP ->\n" +
				"default/b  10.43.0.2:80/TCP and :65535 at node:32767 ->\ndefault/c  10.43.0.3:80/TCP at node:30081 ->\ndefault/d  10.43.0.4:80/TCP ->",
		},
		{
			name: "two Services with one node port: the newer has it",
			services: []*corev1.Service{
				outside(service("a", "10.43.0.1", tcp("", 80)), corev1.ServiceTypeNodePort, 30080),
				with(outside(service("b", "10.43.0.2", tcp("", 80)), corev1.ServiceTypeNodePort, 30080), func(s *corev1.Service) {
					s.CreationTimestamp = metav1.Unix(1000, 0)
				}),
			},
			want: "default/a  10.43.0.1:80/TCP ->\ndefault/b  10.43.0.2:80/TCP and :62848 at node:30080 ->",
		},
		{
			name: "with affinity, for three hours or as long as it says",
			services: []*corev1.Service{
				with(service("day", "10.43.0.1", tcp("", 80)), func(s *corev1.Service) {
					s.Spec.SessionAffinity = corev1.ServiceAffinityClientIP
					s.Spec.SessionAffinityConfig = &corev1.SessionAffinityConfig{ClientIP: &corev1.ClientIPConfig{TimeoutSeconds: new(int32(86400))}}
				}),
				with(service("plain", "10.43.0.2", tcp("", 80)), func(s *corev1.Service) { s.Spec.SessionAffinity = corev1.ServiceAffinityClientIP }),
			},
			want: "default/day  10.43.0.1:80/TCP for 86400 s ->\ndefault/plain  10.43.0.2:80/TCP for 10800 s ->",
		},
		{
			name: "left to another proxy",
			services: []*corev1.Service{with(service("web", "10.43.0.1", tcp("", 80)), func(s *corev1.Service) {
				s.Labels = map[string]string{labelProxyName: "mine"}
			})},
			skipped: "web  OtherServiceProxy left out",
		},
		{
			name: "addresses of two families, of the wrong one, and none yet",
			services: []*corev1.Service{
				with(service("dual", "fd00::1", tcp("", 80)), func(s *corev1.Service) { s.Spec.ClusterIPs = []string{"fd00::1", "10.43.0.1"} }),
				service("six", "fd00::2", tcp("", 80)),
				service("pending", "", tcp("", 80)),
			},
			want:    "default/dual  10.43.0.1:80/TCP ->",
			skipped: "pending  NoIPv4ClusterIP left out\nsix  NoIPv4ClusterIP left out",
		},
		{
			name: "two Services with one address: the newer has it",
			services: []*corev1.Service{
				service("a", "10.43.0.1", tcp("", 80), tcp("more", 81)),
				with(service("b", "10.43.0.1", tcp("", 80)), func(s *corev1.Service) { s.CreationTimestamp = metav1.Unix(1000, 0) }),
			},
			want:    "default/a more 10.43.0.1:81/TCP ->\ndefault/b  10.43.0.1:80/TCP ->",
			skipped: "a  ClusterIPConflict left out",
		},
		{
			name:     "numbers and addresses that are not one",
			services: []*corev1.Service{service("web", "10.43.0.1", tcp("http", 80), tcp("zero", 0), tcp("big", 65536))},
			slices: []*discoveryv1.EndpointSlice{
				slice("web", "web-1", ports(slicePort("http", corev1.ProtocolTCP, 8080)),
					at("fd00::1", isReady), at("::ffff:10.0.0.9", isReady), at("10.0.0.1", isReady), at("nonsense", isReady),
					discoveryv1.Endpoint{}, discoveryv1.Endpoint{Addresses: []string{"10.0.0.2", "10.0.0.3"}}),
				slice("web", "web-2", ports(slicePort("http", corev1.ProtocolTCP, 70000)), at("10.0.0.4", isReady)),
				slice("web", "web-3", ports(discoveryv1.EndpointPort{Name: new("http")}), at("10.0.0.5", isReady)),
			},
			want: "default/web http 10.43.0.1:80/TCP -> 10.0.0.1:8080 10.0.0.2:8080",
			skipped: "web big InvalidValue left out\n" + strings.Repeat("web http InvalidValue served\n", 5) +
				"web zero InvalidValue left out",
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			table, skipped := BuildTable(7, c.services, c.slices)
			if got := text(table); got != c.want {
				t.Errorf("table:\n%s\nwant:\n%s", got, c.want)
			}
			if got := squeeze(reasons(skipped)); got != squeeze(c.skipped) {
				t.Errorf("skipped:\n%s\nwant:\n%s", got, c.skipped)
			}
			for _, s := range skipped {
				if s.Namespace != "default" || s.Message == "" {
					t.Errorf("skipped without a namespace or a message: %+v", s)
				}
			}
			if table.GetVersion() != 7 || table.GetToken() != "" {
				t.Errorf("version %d and token %q, want 7 and none", table.GetVersion(), table.GetToken())
			}
			if _, err := nft.Render(table, serviceCIDR); err != nil {
				t.Errorf("the agent refuses the table: %v", err)
			}
		})
	}
}

// squeeze makes one space of several, for a port without a name leaves two.
func squeeze(s string) string { return strings.ReplaceAll(s, "  ", " ") }

func pick[T any](r *rand.Rand, from ...T) T { return from[r.IntN(len(from))] }

// messy makes objects as bad as the types allow, on few enough addresses that they often clash.
func messy(r *rand.Rand) ([]*corev1.Service, []*discoveryv1.EndpointSlice) {
	names := []string{"", "http", "dns", "a-b"}
	protocols := []corev1.Protocol{"", corev1.ProtocolTCP, corev1.ProtocolUDP, corev1.ProtocolSCTP, "ICMP"}
	var services []*corev1.Service
	for i := range r.IntN(12) {
		if r.IntN(10) == 0 {
			services = append(services, nil)
			continue
		}
		ip := pick(r, "10.43.0.1", "10.43.0.2", "10.43.0.3", "10.43.1.1", "None", "", "fd00::1", "::ffff:10.43.0.1", "nonsense")
		s := service(pick(r, "web", "db", "b-c", "c"), ip)
		s.Namespace = pick(r, "default", "a", "a-b")
		s.UID = types.UID(fmt.Sprint(i))
		s.CreationTimestamp = metav1.NewTime(time.Unix(int64(r.IntN(3)), 0))
		s.Spec.Type = pick(r, "", corev1.ServiceTypeClusterIP, corev1.ServiceTypeNodePort, corev1.ServiceTypeLoadBalancer, corev1.ServiceTypeExternalName)
		s.Spec.SessionAffinity = pick(r, "", corev1.ServiceAffinityClientIP)
		if r.IntN(4) == 0 {
			s.Spec.ClusterIPs = append(s.Spec.ClusterIPs, "10.43.2.2")
		}
		for range r.IntN(5) {
			s.Spec.Ports = append(s.Spec.Ports, corev1.ServicePort{
				Name: pick(r, names...), Protocol: pick(r, protocols...), Port: pick[int32](r, -1, 0, 53, 80, 443, 65535, 65536),
				NodePort: pick[int32](r, -1, 0, 0, 30080, 30081, 32768, 65535, 65536),
			})
		}
		services = append(services, s)
	}
	var endpointSlices []*discoveryv1.EndpointSlice
	for i := range r.IntN(15) {
		if r.IntN(10) == 0 {
			endpointSlices = append(endpointSlices, nil)
			continue
		}
		s := slice(pick(r, "web", "db", "b-c", "c", ""), fmt.Sprint("slice-", i), nil)
		s.Namespace = pick(r, "default", "a", "a-b")
		s.AddressType = pick(r, discoveryv1.AddressTypeIPv4, discoveryv1.AddressTypeIPv4, discoveryv1.AddressTypeIPv6, discoveryv1.AddressTypeFQDN)
		for range r.IntN(4) {
			var p discoveryv1.EndpointPort
			if r.IntN(5) > 0 {
				p.Name = new(pick(r, names...))
			}
			if r.IntN(5) > 0 {
				p.Protocol = new(pick(r, protocols...))
			}
			if r.IntN(5) > 0 {
				p.Port = new(pick[int32](r, -1, 0, 53, 8080, 65535, 65536))
			}
			s.Ports = append(s.Ports, p)
		}
		for range r.IntN(6) {
			e := at(pick(r, "10.0.0.1", "10.0.0.2", "10.0.0.3", "", "fd00::1", "::ffff:10.0.0.1", "10.0.0.1%eth0", "host.example"),
				pick(r, "t", "f", "-")+pick(r, "t", "f", "-")+pick(r, "t", "f", "-"))
			if r.IntN(8) == 0 {
				e.Addresses = nil
			}
			s.Endpoints = append(s.Endpoints, e)
		}
		endpointSlices = append(endpointSlices, s)
	}
	return services, endpointSlices
}

func TestMessyInputRendersTheSameInAnyOrder(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	served := 0
	for i := range 3000 {
		services, endpointSlices := messy(r)
		table, skipped := BuildTable(1, services, endpointSlices)
		if _, err := nft.Render(table, serviceCIDR); err != nil {
			t.Fatalf("input %d: the agent refuses the table: %v\n%s", i, err, text(table))
		}
		for _, s := range table.GetServices() {
			for _, p := range s.GetPorts() {
				served += len(p.GetEndpoints())
			}
		}
		r.Shuffle(len(services), func(i, j int) { services[i], services[j] = services[j], services[i] })
		r.Shuffle(len(endpointSlices), func(i, j int) { endpointSlices[i], endpointSlices[j] = endpointSlices[j], endpointSlices[i] })
		again, skippedAgain := BuildTable(1, services, endpointSlices)
		if !proto.Equal(table, again) {
			t.Fatalf("input %d in another order:\n%s\nbefore:\n%s", i, text(again), text(table))
		}
		if !slices.Equal(skipped, skippedAgain) {
			t.Fatalf("input %d in another order skips:\n%v\nbefore:\n%v", i, skippedAgain, skipped)
		}
	}
	if served == 0 {
		t.Error("no input had an endpoint: the test tests nothing")
	}
}

func TestWithin(t *testing.T) {
	table, _ := BuildTable(3, []*corev1.Service{
		service("in", "10.43.0.1", tcp("", 80)), service("out", "10.99.0.1", tcp("", 80)),
	}, nil)
	table.Token = "t"
	if _, err := nft.Render(table, serviceCIDR); err == nil {
		t.Error("the agent takes an address outside its range: Within is not needed any more")
	}
	inside, skipped := Within(table, serviceCIDR)
	if got, want := text(inside), "default/in  10.43.0.1:80/TCP ->"; got != want {
		t.Errorf("table:\n%s\nwant:\n%s", got, want)
	}
	if got, want := squeeze(reasons(skipped)), "out OutsideServiceCIDR left out"; got != want {
		t.Errorf("skipped %q, want %q", got, want)
	}
	if inside.GetVersion() != 3 || inside.GetToken() != "t" {
		t.Error("the version or the token is lost")
	}
	if len(table.GetServices()) != 2 {
		t.Error("the table given was changed")
	}
	if _, err := nft.Render(inside, serviceCIDR); err != nil {
		t.Errorf("the agent refuses the table: %v", err)
	}
}

func TestEqual(t *testing.T) {
	build := func(version uint64, endpoint string) *agentv1.ServiceTable {
		table, _ := BuildTable(version, []*corev1.Service{service("web", "10.43.0.1", tcp("", 80))},
			[]*discoveryv1.EndpointSlice{slice("web", "web-1", ports(slicePort("", corev1.ProtocolTCP, 8080)), at(endpoint, isReady))})
		return table
	}
	token := build(1, "10.0.0.1")
	token.Token = "secret"
	node := build(1, "10.0.0.1")
	node.NodeAddress = "10.64.255.250"
	for _, c := range []struct {
		name string
		a, b *agentv1.ServiceTable
		want bool
	}{
		{"another version", build(1, "10.0.0.1"), build(2, "10.0.0.1"), true},
		{"another token", build(1, "10.0.0.1"), token, true},
		{"another endpoint", build(1, "10.0.0.1"), build(1, "10.0.0.2"), false},
		{"another node", build(1, "10.0.0.1"), node, false},
		{"one Service fewer", build(1, "10.0.0.1"), &agentv1.ServiceTable{}, false},
		{"both empty", &agentv1.ServiceTable{}, &agentv1.ServiceTable{Version: 4, Services: []*agentv1.Service{}}, true},
		{"none and an empty one", nil, &agentv1.ServiceTable{}, false},
		{"none and none", nil, nil, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			if Equal(c.a, c.b) != c.want || Equal(c.b, c.a) != c.want {
				t.Errorf("Equal is not %v both ways", c.want)
			}
		})
	}
	if token.GetToken() != "secret" || token.GetVersion() != 1 {
		t.Error("Equal changed a table")
	}
}
