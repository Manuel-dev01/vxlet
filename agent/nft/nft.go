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
}

// Render writes the ruleset for a table, for nft -f. The text replaces the whole table in one
// transaction, so either all of it is in force or the old one stays. The output depends only on
// what the table says, not on the order it says it in.
func Render(table *agentv1.ServiceTable, serviceCIDR netip.Prefix) (string, error) {
	if !serviceCIDR.IsValid() || !serviceCIDR.Addr().Is4() {
		return "", fmt.Errorf("%w: the service range %v is not an IPv4 block", ErrRefused, serviceCIDR)
	}
	ports, err := collect(table, serviceCIDR)
	if err != nil {
		return "", err
	}

	var b strings.Builder
	line := func(format string, args ...any) { fmt.Fprintf(&b, format+"\n", args...) }

	// The first line makes the table if it is not there, so that the delete cannot fail.
	line("table ip %s", Table)
	line("delete table ip %s", Table)
	line("table ip %s {", Table)

	written := map[string]bool{}
	for _, port := range ports {
		for _, to := range port.endpoints {
			name := endpointChain(to)
			if written[name] {
				continue
			}
			written[name] = true
			line("  chain %s {", name)
			line("    meta l4proto %s dnat to %s", to.protocol, to.at)
			line("  }")
		}
	}
	for _, port := range ports {
		if len(port.endpoints) == 0 {
			continue
		}
		line("  chain %s {", port.chain)
		if len(port.endpoints) == 1 {
			line("    goto %s", endpointChain(port.endpoints[0]))
		} else {
			line("    numgen random mod %d vmap {", len(port.endpoints))
			for i, to := range port.endpoints {
				line("      %d : goto %s%s", i, endpointChain(to), comma(i, len(port.endpoints)))
			}
			line("    }")
		}
		line("  }")
	}

	// A port with no endpoints gets no element here. Its packets keep the ClusterIP as their
	// destination, and filter-output rejects them.
	served := slices.DeleteFunc(slices.Clone(ports), func(p servicePort) bool { return len(p.endpoints) == 0 })
	line("  map service-ips {")
	line("    type ipv4_addr . inet_proto . inet_service : verdict")
	if len(served) > 0 {
		line("    elements = {")
		for i, port := range served {
			line("      %s . %s . %d : goto %s%s", port.at.Addr(), port.protocol, port.at.Port(), port.chain, comma(i, len(served)))
		}
		line("    }")
	}
	line("  }")

	line("  chain nat-output {")
	// The number and not "dstnat", which some versions of nft take only for prerouting.
	line("    type nat hook output priority -100; policy accept;")
	line("    ip daddr %s ip daddr . meta l4proto . th dport vmap @service-ips", serviceCIDR.Masked())
	line("  }")
	line("  chain filter-output {")
	line("    type filter hook output priority 0; policy accept;")
	line("    ip daddr %s meta l4proto tcp reject with tcp reset", serviceCIDR.Masked())
	line("    ip daddr %s reject with icmp type port-unreachable", serviceCIDR.Masked())
	line("  }")
	line("}")
	return b.String(), nil
}

func comma(i, n int) string {
	if i == n-1 {
		return ""
	}
	return ","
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
