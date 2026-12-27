package expose

import (
	"cmp"
	"hash/fnv"
	"net/netip"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/internal/idle"
	"github.com/Manuel-dev01/vxlet/internal/mapping"
	"github.com/Manuel-dev01/vxlet/internal/netsvc"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
)

// labelProxyName leaves a Service to another proxy, here as in the pods' table.
const labelProxyName = "service.kubernetes.io/service-proxy-name"

// annotationSources is what loadBalancerSourceRanges was before it was a field. kube-proxy still reads it.
const annotationSources = "service.beta.kubernetes.io/load-balancer-source-ranges"

// want is a public port that a Service is to have.
type want struct {
	service  *corev1.Service
	port     corev1.ServicePort
	protocol clusterpb.Protocol
	number   uint32
	node     bool // it is the node port
	front    bool // it is the port of the Service itself, for which status.loadBalancer names the address
}

func protocolOf(protocol corev1.Protocol) (clusterpb.Protocol, bool) {
	switch protocol {
	case corev1.ProtocolTCP, "":
		return clusterpb.Protocol_PROTOCOL_TCP, true
	case corev1.ProtocolUDP:
		return clusterpb.Protocol_PROTOCOL_UDP, true
	}
	return 0, false
}

// balances says whether a Service is a load balancer that is vxlet's to make.
func balances(service *corev1.Service) bool {
	class := service.Spec.LoadBalancerClass
	return service.Spec.Type == corev1.ServiceTypeLoadBalancer && (class == nil || *class == Class)
}

// wanted is the public ports that a Service is to have.
func wanted(service *corev1.Service) []want {
	outside, _ := netsvc.Outside(service)
	if _, other := service.Labels[labelProxyName]; !outside || other || service.Spec.ClusterIP == corev1.ClusterIPNone {
		return nil
	}
	if _, ok := sources(service); !ok {
		return nil
	}
	var all []want
	for _, port := range service.Spec.Ports {
		protocol, known := protocolOf(port.Protocol)
		if !known {
			continue // netsvc tells of it
		}
		one := want{service: service, port: port, protocol: protocol}
		if port.NodePort > 0 && port.NodePort <= 65535 {
			one.number, one.node, one.front = uint32(port.NodePort), true, balances(service) && port.Port == port.NodePort
			all = append(all, one)
		}
		if balances(service) && !one.front && port.Port > 0 && port.Port <= 65535 {
			one.number, one.node, one.front = uint32(port.Port), false, true
			all = append(all, one)
		}
	}
	return all
}

// sources is who may connect to a Service from outside: nobody named is everybody. It is false when the Service names
// some, but none that virtax knows, as with IPv6 alone. Everybody would be let in then who was to be kept out.
func sources(service *corev1.Service) ([]string, bool) {
	if service.Spec.Type != corev1.ServiceTypeLoadBalancer {
		return nil, true
	}
	named := service.Spec.LoadBalancerSourceRanges
	if text := strings.TrimSpace(service.Annotations[annotationSources]); len(named) == 0 && text != "" {
		named = strings.Split(text, ",")
	}
	if len(named) == 0 {
		return nil, true
	}
	blocks := blocksOf(named)
	return blocks, len(blocks) > 0
}

// blocksOf is the IPv4 blocks of a list, each once and in one way of writing them.
func blocksOf(named []string) []string {
	var blocks []string
	for _, one := range named {
		if block, err := netip.ParsePrefix(strings.TrimSpace(one)); err == nil && block.Addr().Is4() {
			blocks = append(blocks, block.Masked().String())
		}
	}
	slices.Sort(blocks)
	return slices.Compact(blocks)
}

// aim is where a public port is to lead.
type aim struct {
	to *clusterpb.Target // nil is nowhere
	// stay leaves a port that is there as it is: there is no better place for it.
	stay bool
	// wait says that this cannot be told yet, and is to be looked at again soon. The port stays as it is too.
	wait bool
	// answers says that a connection which comes in gets to a pod, or to what wakes one.
	answers bool

	reason, message string // of an Event, when there is something to be told
}

var waits = aim{stay: true, wait: true}

// candidate is a pod that a port could lead to.
type candidate struct {
	pod     *corev1.Pod
	machine Machine
	known   bool   // the machine is. All are not when vxlet has just started
	direct  uint32 // the container's port, when it is an endpoint
	able    bool   // it takes connections now, as Kubernetes has it
}

type candidates []candidate

func (all candidates) which(is func(candidate) bool) candidates {
	return slices.DeleteFunc(slices.Clone(all), func(c candidate) bool { return !is(c) })
}

func (all candidates) has(is func(candidate) bool) bool { return slices.ContainsFunc(all, is) }

func able(c candidate) bool    { return c.able && c.known }
func unknown(c candidate) bool { return c.able && !c.known }

func target(machine string, port uint32) *clusterpb.Target {
	return &clusterpb.Target{Machine: machine, Net: mapping.NetName, Port: port}
}

func same(a, b *clusterpb.Target) bool {
	return a.GetMachine() == b.GetMachine() && a.GetNet() == b.GetNet() && a.GetPort() == b.GetPort()
}

// find decides where a port of a Service is to lead, which leads to now. table is what the pods have of it.
func (m *Manager) find(service *corev1.Service, port corev1.ServicePort, table *agentv1.ServicePort, now *clusterpb.Target) aim {
	own := m.endpoints(service, port)
	_, local := netsvc.Outside(service)
	entry := netsvc.EntryPort(port.NodePort)
	if local || entry == 0 {
		found := straight(service, own, now)
		if !local && found.answers {
			found.reason, found.message = reasonOnePod, "one pod gets all connections from outside, as this port of the Service has no node port"
		}
		return found
	}
	if table.GetEntryPort() != entry {
		return waits // for the table to follow the Service
	}

	some := len(table.GetEndpoints()) > 0
	since := m.since[entryKey{table.GetProtocol(), entry}]
	enters := func(c candidate) bool { return able(c) && c.machine.Entries }
	fresh := func(c candidate) bool { return enters(c) && c.machine.Table >= since }
	namespaces := slices.Compact([]string{service.Namespace, metav1.NamespaceSystem})

	// The entry stays for as long as it can be one, whether or not it has the newest table: also a pod that is not the
	// Service's, once the Service is awake. The connection that woke it goes through that one.
	if now.GetPort() == entry {
		all := own
		for _, namespace := range namespaces {
			all = append(all, m.others(namespace)...)
		}
		if all.has(func(c candidate) bool { return enters(c) && c.machine.ID == now.GetMachine() }) {
			return aim{to: now, answers: some}
		}
		if all.has(unknown) {
			return waits
		}
	}
	// among looks for a new one, and is false when there will be none.
	among := func(these candidates) (aim, bool) {
		if best := choose(service, these.which(fresh)); best != nil {
			return aim{to: target(best.machine.ID, entry), answers: some}, true
		}
		return waits, these.has(enters) || these.has(unknown)
	}
	if found, ok := among(own); ok {
		return found
	}
	if found := straight(service, own, now); found.answers {
		found.reason, found.message = reasonOnePod, "one pod gets all connections from outside, as the agent in the pods is from before it could spread them. New pods can once virtax's configuration has a newer vxlet-agent"
		return found
	}
	if elsewhere(table, own) {
		for _, namespace := range namespaces {
			if found, ok := among(m.others(namespace)); ok {
				return found
			}
		}
		return aim{stay: now.GetPort() == entry, reason: reasonNoEntry,
			message: "no pod can take the connections from outside: the Service's own sleep or are not on this node, and its namespace and kube-system have none that is ready and never sleeps"}
	}
	// It has no endpoint. The entry that it had refuses connections then, which is better than to drop them.
	return aim{stay: now.GetPort() == entry}
}

// straight has a port lead to the container's port of one pod.
func straight(service *corev1.Service, own candidates, now *clusterpb.Target) aim {
	leads := func(c candidate) bool { return c.known && same(now, target(c.machine.ID, c.direct)) }
	if own.which(able).has(leads) {
		return aim{to: now, answers: true}
	}
	best := choose(service, own.which(able))
	if own.has(unknown) && (now != nil || best == nil) {
		return waits
	}
	if best != nil {
		return aim{to: target(best.machine.ID, best.direct), answers: true}
	}
	found := aim{stay: own.has(leads)} // and not when it leads to a pod that is not the Service's any more
	if own.has(func(c candidate) bool { return idle.Asleep(c.pod) }) {
		found.reason, found.message = reasonNoEntry, "the pods sleep, and a connection from outside does not wake them: it goes straight to one pod, and not by the table that leads to vxlet"
	}
	return found
}

// choose takes one, the same one from the same ones, and spreads the Services over the pods.
func choose(service *corev1.Service, among candidates) *candidate {
	if len(among) == 0 {
		return nil
	}
	weight := func(c candidate) uint64 {
		sum := fnv.New64a()
		_, _ = sum.Write([]byte(string(c.pod.UID) + " " + string(service.UID)))
		return sum.Sum64()
	}
	best := slices.MaxFunc(among, func(a, b candidate) int {
		return cmp.Or(cmp.Compare(weight(a), weight(b)), cmp.Compare(a.pod.UID, b.pod.UID))
	})
	return &best
}

// elsewhere says whether a port has an endpoint that is none of the Service's own pods on this node: what wakes them,
// or a pod of another node.
func elsewhere(table *agentv1.ServicePort, own candidates) bool {
	return slices.ContainsFunc(table.GetEndpoints(), func(e *agentv1.Endpoint) bool {
		return !own.has(func(c candidate) bool { return c.pod.Status.PodIP == e.GetAddress() })
	})
}

func ready(pod *corev1.Pod) bool {
	return slices.ContainsFunc(pod.Status.Conditions, func(c corev1.PodCondition) bool {
		return c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue
	})
}

func (m *Manager) candidate(pod *corev1.Pod, unready bool) candidate {
	machine, known := m.Machine(pod.UID)
	return candidate{pod: pod, machine: machine, known: known, able: pod.DeletionTimestamp == nil && pod.Status.Phase == corev1.PodRunning &&
		!idle.Asleep(pod) && (unready || ready(pod))}
}

// endpoints are the pods of this node that a port of a Service leads to, also those that take no connections now.
// Kubernetes tells of a pod before it does of its endpoint, so the pod says whether it is ready.
func (m *Manager) endpoints(service *corev1.Service, port corev1.ServicePort) candidates {
	of, err := m.Slices.EndpointSlices(service.Namespace).List(labels.SelectorFromSet(labels.Set{discoveryv1.LabelServiceName: service.Name}))
	if err != nil {
		return nil // the lister of a cache has no errors
	}
	var found candidates
	for _, slice := range of {
		if slice.AddressType != discoveryv1.AddressTypeIPv4 {
			continue
		}
		for _, one := range slice.Ports {
			if one.Port == nil || *one.Port < 1 || *one.Port > 65535 || value(one.Name) != port.Name ||
				cmp.Or(value(one.Protocol), corev1.ProtocolTCP) != cmp.Or(port.Protocol, corev1.ProtocolTCP) {
				continue
			}
			for _, endpoint := range slice.Endpoints {
				to := endpoint.TargetRef
				if to == nil || to.Kind != "Pod" {
					continue
				}
				pod, err := m.Pods.Pods(service.Namespace).Get(to.Name)
				if err != nil || pod.UID != to.UID || slices.ContainsFunc(found, func(c candidate) bool { return c.pod.UID == pod.UID }) {
					continue
				}
				c := m.candidate(pod, service.Spec.PublishNotReadyAddresses)
				c.direct = uint32(*one.Port)
				found = append(found, c)
			}
		}
	}
	return found
}

// others are the pods of a namespace that are there to stay awake.
func (m *Manager) others(namespace string) candidates {
	pods, err := m.Pods.Pods(namespace).List(labels.Everything())
	if err != nil {
		return nil
	}
	var found candidates
	for _, pod := range pods {
		if !idle.Sleeps(pod) {
			found = append(found, m.candidate(pod, false))
		}
	}
	return found
}

func value[T any](p *T) (v T) {
	if p != nil {
		v = *p
	}
	return v
}
