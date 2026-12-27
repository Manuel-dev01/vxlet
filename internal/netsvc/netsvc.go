// Package netsvc turns the cluster's Services and EndpointSlices into the table that every pod's
// agent routes by.
//
// The agent refuses a whole table for one bad entry, because half a table would send traffic to
// the wrong place. So nothing goes into a table here that the agent would refuse: what cannot be
// served is left out and reported, and the other Services keep working.
package netsvc

import (
	"cmp"
	"fmt"
	"net/netip"
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/types"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
)

// labelProxyName hands a Service to a proxy other than the cluster's own. kube-proxy leaves such a
// Service alone, and so does vxlet.
const labelProxyName = "service.kubernetes.io/service-proxy-name"

// Reason is a stable code for why something is in Skipped.
type Reason string

// The reasons.
const (
	// ReasonProtocol: the port is neither TCP nor UDP.
	ReasonProtocol Reason = "UnsupportedProtocol"
	// ReasonTrafficPolicy: internalTrafficPolicy Local is not applied.
	ReasonTrafficPolicy Reason = "InternalTrafficPolicyIgnored"
	// ReasonOutside: the external IPs of a Service are not served.
	ReasonOutside Reason = "ExternalIPsIgnored"
	// ReasonNoIPv4: the Service has no IPv4 cluster IP.
	ReasonNoIPv4 Reason = "NoIPv4ClusterIP"
	// ReasonOtherProxy: the Service is labelled for another proxy.
	ReasonOtherProxy Reason = "OtherServiceProxy"
	// ReasonConflict: another Service has the same cluster IP, protocol and port.
	ReasonConflict Reason = "ClusterIPConflict"
	// ReasonInvalid: a port or an endpoint has a number or an address that is not one.
	ReasonInvalid Reason = "InvalidValue"
	// ReasonOutsideRange: the cluster IP is not in the range the agent routes. Only Within says it.
	ReasonOutsideRange Reason = "OutsideServiceCIDR"
)

// Skipped is something a Service asks for that the table does not do.
type Skipped struct {
	Namespace, Name string
	// Port is the name of the port it is about; empty for the whole Service, and for a port that
	// has no name.
	Port    string
	Reason  Reason
	Message string
	// Served is true when the Service or port is in the table all the same, without what the
	// message names.
	Served bool
}

// BuildTable joins Services to their EndpointSlices. The result depends only on what the objects
// say, not on the order they come in. The token is for the caller to fill in: it differs by pod.
//
// It cannot know the range the agent routes. When Services may have addresses outside it, as with
// a second ServiceCIDR object, pass the table through Within.
func BuildTable(version uint64, services []*corev1.Service, endpointSlices []*discoveryv1.EndpointSlice) (*agentv1.ServiceTable, []Skipped) {
	byService := map[types.NamespacedName][]*discoveryv1.EndpointSlice{}
	for _, slice := range endpointSlices {
		if slice == nil || slice.AddressType != discoveryv1.AddressTypeIPv4 {
			continue
		}
		if name := slice.Labels[discoveryv1.LabelServiceName]; name != "" {
			key := types.NamespacedName{Namespace: slice.Namespace, Name: name}
			byService[key] = append(byService[key], slice)
		}
	}

	b := &builder{taken: map[address]string{}, entries: map[entry]string{}, nodePorts: map[entry]bool{}}
	table := &agentv1.ServiceTable{Version: version}
	seen := map[types.NamespacedName]bool{}
	for _, service := range newestFirst(services) {
		key := types.NamespacedName{Namespace: service.Namespace, Name: service.Name}
		if seen[key] {
			continue
		}
		seen[key] = true
		if entry := b.service(service, byService[key]); entry != nil {
			table.Services = append(table.Services, entry)
		}
	}
	slices.SortFunc(table.Services, func(a, b *agentv1.Service) int {
		return cmp.Or(cmp.Compare(a.GetNamespace(), b.GetNamespace()), cmp.Compare(a.GetName(), b.GetName()))
	})
	return table, inOrder(b.skipped)
}

// newestFirst decides who keeps an address that two Services claim. The API server never gives one
// out twice, so the older of the two is one that is already deleted and not yet out of a cache.
func newestFirst(services []*corev1.Service) []*corev1.Service {
	sorted := slices.DeleteFunc(slices.Clone(services), func(s *corev1.Service) bool { return s == nil })
	slices.SortFunc(sorted, func(a, b *corev1.Service) int {
		return cmp.Or(
			b.CreationTimestamp.Compare(a.CreationTimestamp.Time),
			cmp.Compare(a.Namespace, b.Namespace),
			cmp.Compare(a.Name, b.Name),
			cmp.Compare(a.UID, b.UID),
		)
	})
	return sorted
}

// address is what a connection is routed by.
type address struct {
	at       netip.AddrPort
	protocol agentv1.Protocol
}

// entry is what a connection from outside is routed by.
type entry struct {
	port     uint32
	protocol agentv1.Protocol
}

// EntryPort is the port of a pod's machine at which connections from outside come in for a node port, and 0 when the
// Service has none. Every machine routes by the same table, so the number must mean the same in all of them, and be
// one that no container listens on: what comes to it from another pod is taken as well. The node port itself will not
// do, as many manifests give the container and the node port one number. The usual node ports, 30000 to 32767, become
// 62768 to 65535, which is above the ports that Linux gives to clients.
func EntryPort(nodePort int32) uint32 {
	if nodePort < 1 || nodePort > 65535 {
		return 0
	}
	return uint32(nodePort) ^ 0x8000
}

// Outside says whether a Service is to be reached from outside the cluster, and whether one pod gets all that comes in
// there, with the address of the client, as externalTrafficPolicy Local asks for.
func Outside(service *corev1.Service) (is, local bool) {
	is = service.Spec.Type == corev1.ServiceTypeNodePort || service.Spec.Type == corev1.ServiceTypeLoadBalancer
	return is, is && service.Spec.ExternalTrafficPolicy == corev1.ServiceExternalTrafficPolicyLocal
}

type builder struct {
	// taken maps each address in the table to the Service that has it, and entries each entry. nodePorts are those given.
	taken     map[address]string
	entries   map[entry]string
	nodePorts map[entry]bool
	skipped   []Skipped
}

// service is a Service's entry; nil when it gets none.
func (b *builder) service(service *corev1.Service, endpointSlices []*discoveryv1.EndpointSlice) *agentv1.Service {
	skip := func(port string, reason Reason, served bool, format string, args ...any) {
		b.skipped = append(b.skipped, Skipped{
			Namespace: service.Namespace, Name: service.Name, Port: port,
			Reason: reason, Message: fmt.Sprintf(format, args...), Served: served,
		})
	}
	// DNS answers for these two kinds, so there is nothing to route and nothing to report.
	if service.Spec.Type == corev1.ServiceTypeExternalName || headless(service) {
		return nil
	}
	if proxy, there := service.Labels[labelProxyName]; there {
		skip("", ReasonOtherProxy, false, "the label %s leaves this Service to the proxy %q", labelProxyName, proxy)
		return nil
	}
	ip, ok := clusterIPv4(service)
	if !ok {
		skip("", ReasonNoIPv4, false, "the Service has no IPv4 cluster IP, and pods have only IPv4 addresses")
		return nil
	}

	entry := &agentv1.Service{Namespace: service.Namespace, Name: service.Name, ClusterIp: ip.String()}
	for _, port := range service.Spec.Ports {
		protocol, ok := protocolOf(port.Protocol)
		if !ok {
			skip(port.Name, ReasonProtocol, false, "port %d is %s, and only TCP and UDP are served", port.Port, port.Protocol)
			continue
		}
		number, ok := portNumber(port.Port)
		if !ok {
			skip(port.Name, ReasonInvalid, false, "%d is not a port number", port.Port)
			continue
		}
		claim := address{netip.AddrPortFrom(ip, number), protocol}
		if other, there := b.taken[claim]; there {
			skip(port.Name, ReasonConflict, false, "%s port %d of %s is already that of %s", kubernetesName(protocol), number, ip, other)
			continue
		}
		b.taken[claim] = service.Namespace + "/" + service.Name

		to, bad := endpoints(port.Name, protocol, endpointSlices)
		for _, message := range bad {
			skip(port.Name, ReasonInvalid, true, "%s", message)
		}
		served := &agentv1.ServicePort{Name: port.Name, Protocol: protocol, Port: uint32(number), Endpoints: to}
		if outside, local := Outside(service); outside && !local {
			served.EntryPort = b.enter(service, port.NodePort, protocol)
		}
		served.NodePort = b.nodePort(service, port.NodePort, protocol)
		entry.Ports = append(entry.Ports, served)
	}
	if len(entry.Ports) == 0 {
		return nil
	}
	slices.SortFunc(entry.Ports, func(a, b *agentv1.ServicePort) int {
		return cmp.Or(cmp.Compare(a.GetPort(), b.GetPort()), cmp.Compare(a.GetProtocol(), b.GetProtocol()))
	})

	spec := &service.Spec
	if spec.SessionAffinity == corev1.ServiceAffinityClientIP {
		entry.AffinitySeconds = affinitySeconds(spec.SessionAffinityConfig)
	}
	if policy := spec.InternalTrafficPolicy; policy != nil && *policy == corev1.ServiceInternalTrafficPolicyLocal {
		skip("", ReasonTrafficPolicy, true, "internalTrafficPolicy Local is not applied: connections go to the endpoints of every node")
	}
	if len(spec.ExternalIPs) > 0 {
		skip("", ReasonOutside, true, "the external IPs are not served")
	}
	return entry
}

// enter gives a node port its entry. Like a cluster IP, a node port can be in the cache for two Services, of which the
// older is gone. The agents would refuse a table that has it twice.
func (b *builder) enter(service *corev1.Service, nodePort int32, protocol agentv1.Protocol) uint32 {
	at := entry{EntryPort(nodePort), protocol}
	if _, there := b.entries[at]; there || at.port == 0 {
		return 0
	}
	b.entries[at] = service.Namespace + "/" + service.Name
	return at.port
}

// nodePort is the port of the node at which other pods reach the Service. As with kube-proxy, externalTrafficPolicy Local
// is not for them. Of two Services that have it the older is gone, as in enter.
func (b *builder) nodePort(service *corev1.Service, nodePort int32, protocol agentv1.Protocol) uint32 {
	number, ok := portNumber(nodePort)
	if outside, _ := Outside(service); !outside || !ok || b.nodePorts[entry{uint32(number), protocol}] {
		return 0
	}
	b.nodePorts[entry{uint32(number), protocol}] = true
	return uint32(number)
}

// affinitySeconds is how long a client keeps its endpoint. The API server lets in 1 s to a day, and
// fills in three hours for a Service that says nothing.
func affinitySeconds(config *corev1.SessionAffinityConfig) uint32 {
	if config != nil && config.ClientIP != nil {
		if s := value(config.ClientIP.TimeoutSeconds, 0); s > 0 && s <= 86400 {
			return uint32(s)
		}
	}
	return uint32(corev1.DefaultClientIPServiceAffinitySeconds)
}

func headless(service *corev1.Service) bool {
	return service.Spec.ClusterIP == corev1.ClusterIPNone || slices.Contains(service.Spec.ClusterIPs, corev1.ClusterIPNone)
}

// clusterIPv4 is the Service's IPv4 address, which is the second one when a dual-stack Service
// prefers IPv6.
func clusterIPv4(service *corev1.Service) (netip.Addr, bool) {
	for _, text := range append([]string{service.Spec.ClusterIP}, service.Spec.ClusterIPs...) {
		if ip, err := netip.ParseAddr(text); err == nil && ip.Is4() {
			return ip, true
		}
	}
	return netip.Addr{}, false
}

// endpoints are where a Service port's connections go: the ready endpoints, or those that still
// serve while they terminate when no endpoint is ready. This is kube-proxy's rule, and it keeps a
// Service up while its last pods are replaced. An endpoint in two slices, as when the controller
// moves it between them, counts once, and as ready when either slice says so.
//
// Slices name the Service's port and give the number to use, which may differ from slice to slice
// when pods give a named targetPort different numbers. The protocol has to match as well, as in
// kube-proxy: a port whose protocol was just changed has no endpoints until its slices follow.
func endpoints(name string, protocol agentv1.Protocol, endpointSlices []*discoveryv1.EndpointSlice) (to []*agentv1.Endpoint, bad []string) {
	ready, leaving := map[netip.AddrPort]bool{}, map[netip.AddrPort]bool{}
	for _, slice := range endpointSlices {
		for _, port := range slice.Ports {
			if value(port.Name, "") != name {
				continue
			}
			if its, ok := protocolOf(value(port.Protocol, corev1.ProtocolTCP)); !ok || its != protocol {
				continue
			}
			number, ok := portNumber(value(port.Port, 0))
			if !ok {
				bad = append(bad, fmt.Sprintf("EndpointSlice %s gives no usable port number, so its endpoints are left out", slice.Name))
				continue
			}
			for i := range slice.Endpoints {
				endpoint := &slice.Endpoints[i]
				if len(endpoint.Addresses) == 0 {
					continue
				}
				// The API gives no meaning to addresses after the first.
				ip, err := netip.ParseAddr(endpoint.Addresses[0])
				if err != nil || !ip.Is4() {
					bad = append(bad, fmt.Sprintf("the endpoint %q of EndpointSlice %s is not an IPv4 address and is left out", endpoint.Addresses[0], slice.Name))
					continue
				}
				at := netip.AddrPortFrom(ip, number)
				// The API says what a condition that is not given means.
				conditions := endpoint.Conditions
				switch {
				case value(conditions.Ready, true):
					ready[at] = true
				case value(conditions.Serving, true) && value(conditions.Terminating, false):
					leaving[at] = true
				}
			}
		}
	}
	chosen := ready
	if len(ready) == 0 {
		chosen = leaving
	}
	sorted := make([]netip.AddrPort, 0, len(chosen))
	for at := range chosen {
		sorted = append(sorted, at)
	}
	slices.SortFunc(sorted, netip.AddrPort.Compare)
	for _, at := range sorted {
		to = append(to, &agentv1.Endpoint{Address: at.Addr().String(), Port: uint32(at.Port())})
	}
	return to, bad
}

func value[T any](given *T, otherwise T) T {
	if given == nil {
		return otherwise
	}
	return *given
}

func protocolOf(protocol corev1.Protocol) (agentv1.Protocol, bool) {
	switch protocol {
	case corev1.ProtocolTCP, "":
		return agentv1.Protocol_PROTOCOL_TCP, true
	case corev1.ProtocolUDP:
		return agentv1.Protocol_PROTOCOL_UDP, true
	}
	return 0, false
}

func kubernetesName(protocol agentv1.Protocol) string {
	return strings.TrimPrefix(protocol.String(), "PROTOCOL_")
}

func portNumber(number int32) (uint16, bool) {
	if number < 1 || number > 65535 {
		return 0, false
	}
	return uint16(number), true
}

// inOrder sorts what was skipped and drops repeats, so that two builds of the same objects report
// the same.
func inOrder(skipped []Skipped) []Skipped {
	slices.SortFunc(skipped, func(a, b Skipped) int {
		return cmp.Or(
			cmp.Compare(a.Namespace, b.Namespace),
			cmp.Compare(a.Name, b.Name),
			cmp.Compare(a.Port, b.Port),
			cmp.Compare(a.Reason, b.Reason),
			cmp.Compare(a.Message, b.Message),
		)
	})
	return slices.Compact(skipped)
}

// Within leaves out the Services whose cluster IP is outside the range the agent routes. The agent
// refuses a table that has one, so a single such Service would stop updates for every pod. The
// table given stays as it is; the new one shares its entries.
func Within(table *agentv1.ServiceTable, serviceCIDR netip.Prefix) (*agentv1.ServiceTable, []Skipped) {
	inside := &agentv1.ServiceTable{Token: table.GetToken(), Version: table.GetVersion(), NodeAddress: table.GetNodeAddress()}
	var skipped []Skipped
	for _, service := range table.GetServices() {
		if ip, err := netip.ParseAddr(service.GetClusterIp()); err == nil && serviceCIDR.Contains(ip) {
			inside.Services = append(inside.Services, service)
			continue
		}
		skipped = append(skipped, Skipped{
			Namespace: service.GetNamespace(), Name: service.GetName(), Reason: ReasonOutsideRange,
			Message: fmt.Sprintf("the cluster IP %s is outside %s, the range that pods route", service.GetClusterIp(), serviceCIDR),
		})
	}
	return inside, inOrder(skipped)
}

// Equal says whether two tables from BuildTable route the same, whatever their versions and
// tokens. No table at all is not equal to an empty one: a pod that was sent nothing does not yet
// reject connections to Services that are not there.
func Equal(a, b *agentv1.ServiceTable) bool {
	if a == nil || b == nil {
		return a == b
	}
	return proto.Equal(&agentv1.ServiceTable{Services: a.GetServices(), NodeAddress: a.GetNodeAddress()},
		&agentv1.ServiceTable{Services: b.GetServices(), NodeAddress: b.GetNodeAddress()})
}
