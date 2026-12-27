// Package nft renders the pod's Service table as an nftables ruleset.
//
// Each pod does its own kube-proxy work for the connections it opens: the output hook translates a
// ClusterIP to one of the Service's endpoints before the packet leaves the pod. The endpoint sees
// the pod's own address, so no masquerade is needed, and a pod that reaches itself through its
// own Service goes over lo.
//
// A pod's connection to the node's address at a node port is translated in the same way: nothing listens for it there.
//
// Connections from outside the cluster come to one pod of the cluster, at a port of its machine that is the
// Service's entry. The prerouting hook sends them on to the same endpoints. An endpoint in another machine sees the
// address of this one, or its answers would leave by themselves and not come back through here.
package nft

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
)

// Table is the name of the nftables table, of family ip. The agent owns the whole of it.
const Table = "vxlet"

// device is where connections from outside come in. Those that containers inside the pod open are none of these.
const device = "eth0"

// passedOn is the bit of a packet's mark that says that it came in at an entry. It is the one that kube-proxy uses.
const passedOn = "0x4000"

// maxName keeps chain names well under the kernel's limit, and readable in nft's output.
const maxName = 63

// ErrRefused says that the table holds something that cannot be rendered. Nothing of such a table
// is applied: half a table would send traffic to the wrong place without a word.
var ErrRefused = errors.New("service table refused")

type endpoint struct {
	protocol string
	at       netip.AddrPort
}

// servicePort is one port of one Service, with where its connections go. A port with a node port is there twice, the
// second time at the node's address.
type servicePort struct {
	chain     string
	protocol  string
	at        netip.AddrPort
	endpoints []endpoint
	// affinity is for how many seconds a client keeps its endpoint; 0 for a port without that.
	affinity uint32
	// entry is the port of the machine where connections from outside come in; 0 for a port without one.
	entry uint16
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
	node, err := nodeOf(table)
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
	for _, to := range translated(serviceCIDR, node) {
		w.line("    ip daddr %s ip daddr . meta l4proto . th dport vmap @service-ips", to)
	}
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
	was, err := nodeOf(old)
	if err != nil {
		return "", err
	}
	node, err := nodeOf(new)
	if err != nil {
		return "", err
	}
	var w writer
	w.change(before, after)
	if node != was {
		w.line("flush chain ip %s nat-output", Table)
		for _, to := range translated(serviceCIDR, node) {
			w.line("add rule ip %s nat-output ip daddr %s ip daddr . meta l4proto . th dport vmap @service-ips", Table, to)
		}
	}
	return w.String(), nil
}

// translated are the destinations that the service-ips map is asked about.
func translated(serviceCIDR netip.Prefix, node netip.Addr) []string {
	to := []string{serviceCIDR.Masked().String()}
	if node.IsValid() {
		to = append(to, node.String())
	}
	return to
}

// nodeOf is the node's address, and the zero Addr when the table has none.
func nodeOf(table *agentv1.ServiceTable) (netip.Addr, error) {
	if table.GetNodeAddress() == "" {
		return netip.Addr{}, nil
	}
	node, err := parseIPv4(table.GetNodeAddress())
	if err != nil {
		return netip.Addr{}, fmt.Errorf("%w: the node's address: %w", ErrRefused, err)
	}
	return node, nil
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
	oldEntries, newEntries := entriesOf(before), entriesOf(after)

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
	w.changeEntries(before, after, oldEntries, newEntries)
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

// changeEntries is change for what comes in from outside. The chains of the Services' ports that are new are there
// already, and those that are to go still are.
func (w *writer) changeEntries(before, after []servicePort, old, now map[string]servicePort) {
	if len(old) == 0 && len(now) > 0 {
		w.takeEntries(Table)
	}
	for _, port := range after {
		if port.entry == 0 || len(port.endpoints) == 0 {
			continue
		}
		was, there := old[port.entryKey()]
		switch there = there && len(was.endpoints) > 0; {
		case !there:
			w.line("add chain ip %s %s", Table, port.entryChain())
		case was.chain == port.chain:
			continue
		default:
			w.line("flush chain ip %s %s", Table, port.entryChain())
		}
		w.line("add rule ip %s %s meta mark set meta mark | %s", Table, port.entryChain(), passedOn)
		w.line("add rule ip %s %s goto %s", Table, port.entryChain(), port.chain)
	}
	for _, port := range before {
		if to := port.entryVerdict(); to != "" && now[port.entryKey()].entryVerdict() != to {
			w.line("delete element ip %s entries { %s }", Table, port.entryKey())
		}
	}
	for _, port := range after {
		if to := port.entryVerdict(); to != "" && old[port.entryKey()].entryVerdict() != to {
			w.line("add element ip %s entries { %s : %s }", Table, port.entryKey(), to)
		}
	}
	for _, port := range before {
		if port.entry != 0 && len(port.endpoints) > 0 && len(now[port.entryKey()].endpoints) == 0 {
			w.line("delete chain ip %s %s", Table, port.entryChain())
		}
	}
	if len(old) > 0 && len(now) == 0 {
		w.line("delete chain ip %s nat-prerouting", Table)
		w.line("delete chain ip %s nat-postrouting", Table)
		w.line("delete map ip %s entries", Table)
	}
}

// takeEntries writes the rules that all entries have in common. They are there only while there is an entry, so that
// a machine whose kernel does not take them has its Services all the same.
func (w *writer) takeEntries(table string) {
	w.line("add map ip %s entries { type inet_proto . inet_service : verdict; }", table)
	w.line("add chain ip %s nat-prerouting { type nat hook prerouting priority -100; policy accept; }", table)
	w.line("add rule ip %s nat-prerouting iifname %q meta l4proto . th dport vmap @entries", table, device)
	// The address that the client called is this machine's own, whatever it is by now in a fork. An endpoint in this
	// machine gets the packet without coming by here, and sees the client.
	w.line("add chain ip %s nat-postrouting { type nat hook postrouting priority 100; policy accept; }", table)
	w.line("add rule ip %s nat-postrouting meta mark & %s == %s snat to ct original ip daddr", table, passedOn, passedOn)
}

// TryEntries is a script that fails if the kernel does not take the rules of an entry. It leaves nothing behind.
func TryEntries() string {
	const trial = Table + "-trial"
	var w writer
	w.line("add table ip %s", trial)
	w.takeEntries(trial)
	w.line("add chain ip %s entry", trial)
	w.line("add rule ip %s entry meta mark set meta mark | %s", trial, passedOn)
	w.line("delete table ip %s", trial)
	return w.String()
}

// WithoutEntries is a table for a machine that cannot be an entry.
func WithoutEntries(table *agentv1.ServiceTable) *agentv1.ServiceTable {
	table = proto.CloneOf(table)
	for _, service := range table.GetServices() {
		for _, port := range service.GetPorts() {
			port.EntryPort = 0
		}
	}
	return table
}

// entriesOf are the ports that have an entry, by its key.
func entriesOf(ports []servicePort) map[string]servicePort {
	byEntry := map[string]servicePort{}
	for _, port := range ports {
		if port.entry != 0 {
			byEntry[port.entryKey()] = port
		}
	}
	return byEntry
}

// entryKey is the port's key in the entries map.
func (p servicePort) entryKey() string { return fmt.Sprintf("%s . %d", p.protocol, p.entry) }

func (p servicePort) entryChain() string { return fmt.Sprintf("entry-%s-%d", p.protocol, p.entry) }

// entryVerdict is what becomes of a connection from outside, and empty for nothing. Without endpoints the kernel
// refuses one over TCP, since nothing listens there. A flow of UDP would be remembered as one to this machine, and
// stay so for as long as its client sends, also once there are endpoints. So its packets are dropped before that.
func (p servicePort) entryVerdict() string {
	switch {
	case p.entry == 0:
		return ""
	case len(p.endpoints) > 0:
		return "goto " + p.entryChain()
	case p.protocol == "udp":
		return "drop"
	}
	return ""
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
	node, err := nodeOf(table)
	if err != nil {
		return nil, err
	}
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
			if from := port.GetEntryPort(); from != 0 {
				if entry.entry, err = parsePort(from); err != nil {
					return nil, fmt.Errorf("%w: service %q port %q: entry: %w", ErrRefused, who, port.GetName(), err)
				}
				if other, there := taken[entry.entryKey()]; there {
					return nil, fmt.Errorf("%w: services %q and %q both have the entry %s", ErrRefused, other, who, entry.entryKey())
				}
				taken[entry.entryKey()] = who
			}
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
			if port.GetNodePort() == 0 || !node.IsValid() {
				continue
			}
			if number, err = parsePort(port.GetNodePort()); err != nil {
				return nil, fmt.Errorf("%w: service %q port %q: node port: %w", ErrRefused, who, port.GetName(), err)
			}
			// No name of a port has a slash, so the chain is no other port's.
			entry.chain = serviceChain(service.GetNamespace(), service.GetName(), port.GetName()+"/node", protocol, number)
			entry.at, entry.entry = netip.AddrPortFrom(node, number), 0
			key = protocol + " " + entry.at.String()
			if other, there := taken[key]; there {
				return nil, fmt.Errorf("%w: services %q and %q both have the node port %s", ErrRefused, other, who, key)
			}
			taken[key] = who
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
	// Service is the ClusterIP and port the flow was opened to. It is not valid for a flow from outside, which came to
	// the port Entry of this machine.
	Service netip.AddrPort
	Entry   uint16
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
	for _, flow := range flowsUDP(after) {
		kept[flow] = true
	}
	return slices.DeleteFunc(flowsUDP(before), func(flow StaleFlow) bool { return kept[flow] }), nil
}

// flowsUDP are the UDP flows that a table can lead to.
func flowsUDP(ports []servicePort) (all []StaleFlow) {
	for _, port := range ports {
		if port.protocol != "udp" {
			continue
		}
		for _, to := range port.endpoints {
			all = append(all, StaleFlow{Service: port.at, Endpoint: to.at})
			if port.entry != 0 {
				all = append(all, StaleFlow{Entry: port.entry, Endpoint: to.at})
			}
		}
	}
	return all
}
