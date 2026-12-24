// Package nft renders the pod's Service table as an nftables ruleset.
//
// Each pod does its own kube-proxy work for the connections it opens: the output hook translates a
// ClusterIP to one of the Service's endpoints before the packet leaves the pod. The endpoint sees
// the pod's own address, so no masquerade is needed, and a pod that reaches itself through its
// own Service goes over lo.
package nft

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"strings"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
)

// Table is the name of the nftables table, of family ip. The agent owns the whole of it.
const Table = "vxlet"

// maxName keeps chain names well under the kernel's limit, and readable in nft's output.
const maxName = 63

// ErrRefused says that the table holds something that cannot be rendered. Nothing of such a table
// is applied: half a table would send traffic to the wrong place without a word.
var ErrRefused = errors.New("service table refused")

type endpoint struct {
	protocol string
	at       netip.AddrPort
}

// servicePort is one port of one Service, with where its connections go.
type servicePort struct {
	chain     string
	protocol  string
	at        netip.AddrPort
	endpoints []endpoint
	// affinity is for how many seconds a client keeps its endpoint; 0 for a port without that.
	affinity uint32
}

// memory is a set of the kernel's with the clients that were last sent to one endpoint of one port.
type memory struct {
	name    string
	seconds uint32
}

// Render writes the whole ruleset for a table, for nft -f, whatever is in force before it. It is for
// an agent that starts, or that does not know what the kernel has. A table that changes goes through
// Update: replacing the whole table is one transaction for the ruleset but not for a packet. While
// the old chains and the new are both hooked, a packet can pass the new one before it counts and the
// old one after it no longer does. It is then not translated, and the connection is refused.
//
// The output depends only on what the table says, not on the order it says it in.
func Render(table *agentv1.ServiceTable, serviceCIDR netip.Prefix) (string, error) {
	if !serviceCIDR.IsValid() || !serviceCIDR.Addr().Is4() {
		return "", fmt.Errorf("%w: the service range %v is not an IPv4 block", ErrRefused, serviceCIDR)
	}
	ports, err := collect(table, serviceCIDR)
	if err != nil {
		return "", err
	}
	var w writer
	// The first line makes the table if it is not there, so that the delete cannot fail.
	w.line("table ip %s", Table)
	w.line("delete table ip %s", Table)
	w.line("table ip %s {", Table)
	w.line("  map service-ips {")
	w.line("    type ipv4_addr . inet_proto . inet_service : verdict")
	w.line("  }")
	w.line("  chain nat-output {")
	// The number and not "dstnat", which some versions of nft take only for prerouting.
	w.line("    type nat hook output priority -100; policy accept;")
	w.line("    ip daddr %s ip daddr . meta l4proto . th dport vmap @service-ips", serviceCIDR.Masked())
	w.line("  }")
	// A port with no endpoints is not in the map. Its packets keep the ClusterIP as their
	// destination, and are rejected here.
	w.line("  chain filter-output {")
	w.line("    type filter hook output priority 0; policy accept;")
	w.line("    ip daddr %s meta l4proto tcp reject with tcp reset", serviceCIDR.Masked())
	w.line("    ip daddr %s reject with icmp type port-unreachable", serviceCIDR.Masked())
	w.line("  }")
	w.line("}")
	w.change(nil, ports)
	return w.String(), nil
}

// Update writes what turns the ruleset of one table into that of another, for nft -f. It changes the
// chains in place and leaves alone every service that stays as it is, so that no connection fails
// while it is applied. It is empty when nothing changes. The kernel must hold exactly the old
// table's ruleset; if nft refuses the update, it does not, and the agent applies Render instead.
func Update(old, new *agentv1.ServiceTable, serviceCIDR netip.Prefix) (string, error) {
	before, err := collect(old, serviceCIDR)
	if err != nil {
		return "", err
	}
	after, err := collect(new, serviceCIDR)
	if err != nil {
		return "", err
	}
	var w writer
	w.change(before, after)
	return w.String(), nil
}

type writer struct{ strings.Builder }

func (w *writer) line(format string, args ...any) { fmt.Fprintf(w, format+"\n", args...) }

// change writes the difference between two sets of ports. What is referred to is made before what
// refers to it, and removed after.
func (w *writer) change(before, after []servicePort) {
	oldChains, newChains := served(before), served(after)
	oldEndpoints, hadEndpoint := endpointsOf(before)
	newEndpoints, hasEndpoint := endpointsOf(after)
	oldMemories, hadMemory := memoriesOf(before)
	newMemories, hasMemory := memoriesOf(after)

	for _, m := range newMemories {
		if !hadMemory[m] {
			w.line("add set ip %s %s { type ipv4_addr; size 65535; flags dynamic,timeout; timeout %ds; }", Table, m.name, m.seconds)
		}
	}
	for _, to := range newEndpoints {
		if hadEndpoint[to] {
			continue
		}
		w.line("add chain ip %s %s", Table, endpointChain(to))
		w.line("add rule ip %s %s meta l4proto %s dnat to %s", Table, endpointChain(to), to.protocol, to.at)
	}
	for _, port := range after {
		if len(port.endpoints) == 0 {
			continue
		}
		old, there := oldChains[port.chain]
		switch {
		case !there:
			w.line("add chain ip %s %s", Table, port.chain)
		case slices.Equal(old.endpoints, port.endpoints) && old.affinity == port.affinity:
			continue
		default:
			w.line("flush chain ip %s %s", Table, port.chain)
		}
		w.choose(port)
	}
	for _, port := range before {
		if now, stays := newChains[port.chain]; len(port.endpoints) > 0 && (!stays || now.at != port.at) {
			w.line("delete element ip %s service-ips { %s }", Table, port.key())
		}
	}
	for _, port := range after {
		if old, there := oldChains[port.chain]; len(port.endpoints) > 0 && (!there || old.at != port.at) {
			w.line("add element ip %s service-ips { %s : goto %s }", Table, port.key(), port.chain)
		}
	}
	for _, port := range before {
		if _, stays := newChains[port.chain]; len(port.endpoints) > 0 && !stays {
			w.line("delete chain ip %s %s", Table, port.chain)
		}
	}
	for _, to := range oldEndpoints {
		if !hasEndpoint[to] {
			w.line("delete chain ip %s %s", Table, endpointChain(to))
		}
	}
	for _, m := range oldMemories {
		if !hasMemory[m] {
			w.line("delete set ip %s %s", Table, m.name)
		}
	}
}

// choose writes the rules that send a connection to one of a port's endpoints, each as likely as
// the others: the first of n takes one in n, the next one in n-1 of the rest, the last all that is
// left. A verdict map would do it in one rule, but a rule's own map is retired with the rule, and a
// packet still on the old rule then finds nothing in it.
//
// With affinity, a client that an endpoint's set still has goes there again, and each connection
// starts its time anew. The sets of the endpoints that stay are kept over an update.
func (w *writer) choose(port servicePort) {
	remember := func(endpoint) string { return "" }
	if port.affinity > 0 {
		remember = func(to endpoint) string {
			return fmt.Sprintf("update @%s { ip saddr } ", port.memory(to).name)
		}
		for _, to := range port.endpoints {
			w.line("add rule ip %s %s ip saddr @%s %sgoto %s", Table, port.chain, port.memory(to).name, remember(to), endpointChain(to))
		}
	}
	for i, to := range port.endpoints {
		if left := len(port.endpoints) - i; left > 1 {
			w.line("add rule ip %s %s numgen random mod %d == 0 %sgoto %s", Table, port.chain, left, remember(to), endpointChain(to))
		} else {
			w.line("add rule ip %s %s %sgoto %s", Table, port.chain, remember(to), endpointChain(to))
		}
	}
}

// memory is the set of an endpoint's clients. The time is in its name, since a set's time cannot be
// changed: with another time it is another set.
func (p servicePort) memory(to endpoint) memory {
	hash := p.chain[strings.LastIndexByte(p.chain, '-')+1:]
	return memory{fmt.Sprintf("aff-%s-%s-%d", hash, strings.TrimPrefix(endpointChain(to), "ep-"), p.affinity), p.affinity}
}

// memoriesOf are the sets of all ports, in order and as a set.
func memoriesOf(ports []servicePort) (all []memory, seen map[memory]bool) {
	seen = map[memory]bool{}
	for _, port := range ports {
		if port.affinity == 0 {
			continue
		}
		for _, to := range port.endpoints {
			m := port.memory(to)
			seen[m] = true
			all = append(all, m)
		}
	}
	return all, seen
}

// key is the port's key in the service-ips map.
func (p servicePort) key() string {
	return fmt.Sprintf("%s . %s . %d", p.at.Addr(), p.protocol, p.at.Port())
}

// served are the ports that have endpoints, by the name of their chain.
func served(ports []servicePort) map[string]servicePort {
	byChain := map[string]servicePort{}
	for _, port := range ports {
		if len(port.endpoints) > 0 {
			byChain[port.chain] = port
		}
	}
	return byChain
}

// endpointsOf are the endpoints of all ports, each once, in order and as a set.
func endpointsOf(ports []servicePort) (all []endpoint, seen map[endpoint]bool) {
	seen = map[endpoint]bool{}
	for _, port := range ports {
		for _, to := range port.endpoints {
			if !seen[to] {
				seen[to] = true
				all = append(all, to)
			}
		}
	}
	return all, seen
}

// collect reads and checks the table: everything in it goes into the ruleset's text, so nothing
// goes in that has not been parsed.
func collect(table *agentv1.ServiceTable, serviceCIDR netip.Prefix) ([]servicePort, error) {
	var ports []servicePort
	taken := map[string]string{}
	for _, service := range table.GetServices() {
		who := service.GetNamespace() + "/" + service.GetName()
		ip, err := parseIPv4(service.GetClusterIp())
		if err != nil {
			return nil, fmt.Errorf("%w: service %q: cluster IP: %w", ErrRefused, who, err)
		}
		if most := uint32(86400); service.GetAffinitySeconds() > most {
			return nil, fmt.Errorf("%w: service %q: an affinity of %d s is more than a day", ErrRefused, who, service.GetAffinitySeconds())
		}
		if !serviceCIDR.Contains(ip) {
			return nil, fmt.Errorf("%w: service %q: cluster IP %s is outside %s", ErrRefused, who, ip, serviceCIDR)
		}
		for _, port := range service.GetPorts() {
			protocol, err := protocolName(port.GetProtocol())
			if err != nil {
				return nil, fmt.Errorf("%w: service %q port %q: %w", ErrRefused, who, port.GetName(), err)
			}
			number, err := parsePort(port.GetPort())
			if err != nil {
				return nil, fmt.Errorf("%w: service %q port %q: %w", ErrRefused, who, port.GetName(), err)
			}
			entry := servicePort{
				chain:    serviceChain(service.GetNamespace(), service.GetName(), port.GetName(), protocol, number),
				protocol: protocol,
				at:       netip.AddrPortFrom(ip, number),
				affinity: service.GetAffinitySeconds(),
			}
			key := protocol + " " + entry.at.String()
			if other, there := taken[key]; there {
				return nil, fmt.Errorf("%w: services %q and %q both have %s", ErrRefused, other, who, key)
			}
			taken[key] = who
			for _, to := range port.GetEndpoints() {
				address, err := parseIPv4(to.GetAddress())
				if err != nil {
					return nil, fmt.Errorf("%w: service %q port %q: endpoint: %w", ErrRefused, who, port.GetName(), err)
				}
				number, err := parsePort(to.GetPort())
				if err != nil {
					return nil, fmt.Errorf("%w: service %q port %q: endpoint %s: %w", ErrRefused, who, port.GetName(), address, err)
				}
				entry.endpoints = append(entry.endpoints, endpoint{protocol, netip.AddrPortFrom(address, number)})
			}
			slices.SortFunc(entry.endpoints, func(a, b endpoint) int { return a.at.Compare(b.at) })
			entry.endpoints = slices.Compact(entry.endpoints)
			ports = append(ports, entry)
		}
	}
	slices.SortFunc(ports, func(a, b servicePort) int {
		if c := a.at.Compare(b.at); c != 0 {
			return c
		}
		return strings.Compare(a.protocol, b.protocol)
	})
	return ports, nil
}

func parseIPv4(s string) (netip.Addr, error) {
	address, err := netip.ParseAddr(s)
	if err != nil {
		return address, err
	}
	if !address.Is4() {
		return address, fmt.Errorf("%s is not an IPv4 address", s)
	}
	return address, nil
}

func parsePort(port uint32) (uint16, error) {
	if port == 0 || port > 65535 {
		return 0, fmt.Errorf("%d is not a port", port)
	}
	return uint16(port), nil
}

func protocolName(protocol agentv1.Protocol) (string, error) {
	switch protocol {
	case agentv1.Protocol_PROTOCOL_TCP:
		return "tcp", nil
	case agentv1.Protocol_PROTOCOL_UDP:
		return "udp", nil
	default:
		return "", fmt.Errorf("%v is not supported", protocol)
	}
}

// serviceChain names a service port's chain. The names alone are ambiguous (service c in namespace
// a-b, service b-c in namespace a) and may be too long, so a hash of the parts is always there.
func serviceChain(namespace, name, port, protocol string, number uint16) string {
	sum := sha256.Sum256(fmt.Appendf(nil, "%s/%s/%s/%s/%d", namespace, name, port, protocol, number))
	readable := namespace + "-" + name
	if port != "" {
		readable += "-" + port
	}
	const prefix, hashLen = "svc-", 8
	if most := maxName - len(prefix) - 1 - hashLen; len(readable) > most {
		readable = readable[:most]
	}
	return prefix + clean(readable) + "-" + hex.EncodeToString(sum[:])[:hashLen]
}

// clean keeps only characters that nft takes in a name. Kubernetes names have no others; the
// table comes over the wire, so this is not left to trust.
func clean(s string) string {
	return strings.Map(func(r rune) rune {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_' {
			return r
		}
		return '_'
	}, s)
}

// endpointChain names an endpoint's chain. The protocol is part of it: DNS has a TCP and a UDP
// port at one address.
func endpointChain(to endpoint) string {
	return fmt.Sprintf("ep-%s-%s-%d", to.protocol, strings.ReplaceAll(to.at.Addr().String(), ".", "-"), to.at.Port())
}

// StaleFlow is a UDP flow that conntrack would go on sending to an endpoint that is gone.
type StaleFlow struct {
	// Service is the ClusterIP and port the flow was opened to.
	Service netip.AddrPort
	// Endpoint is where it was sent, and must no longer be.
	Endpoint netip.AddrPort
}

// StaleUDP lists the UDP flows to drop from conntrack after the table changes from old to new. A
// UDP client such as a DNS resolver sends on one socket for ever, and its flow keeps the endpoint
// it was first given. TCP flows are left: they fail on their own.
func StaleUDP(old, new *agentv1.ServiceTable, serviceCIDR netip.Prefix) ([]StaleFlow, error) {
	before, err := collect(old, serviceCIDR)
	if err != nil {
		return nil, err
	}
	after, err := collect(new, serviceCIDR)
	if err != nil {
		return nil, err
	}
	kept := map[StaleFlow]bool{}
	for _, port := range after {
		for _, to := range port.endpoints {
			if to.protocol == "udp" {
				kept[StaleFlow{port.at, to.at}] = true
			}
		}
	}
	var stale []StaleFlow
	for _, port := range before {
		for _, to := range port.endpoints {
			if flow := (StaleFlow{port.at, to.at}); to.protocol == "udp" && !kept[flow] {
				stale = append(stale, flow)
			}
		}
	}
	return stale, nil
}
