package nft

import (
	"errors"
	"flag"
	"net/netip"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
)

var update = flag.Bool("update", false, "write the golden files")

var cidr = netip.MustParsePrefix("10.43.0.0/16")

const (
	tcp  = agentv1.Protocol_PROTOCOL_TCP
	udp  = agentv1.Protocol_PROTOCOL_UDP
	sctp = agentv1.Protocol_PROTOCOL_SCTP
)

func service(namespace, name, ip string, ports ...*agentv1.ServicePort) *agentv1.Service {
	return &agentv1.Service{Namespace: namespace, Name: name, ClusterIp: ip, Ports: ports}
}

func port(name string, protocol agentv1.Protocol, number uint32, endpoints ...string) *agentv1.ServicePort {
	p := &agentv1.ServicePort{Name: name, Protocol: protocol, Port: number}
	for _, e := range endpoints {
		at := netip.MustParseAddrPort(e)
		p.Endpoints = append(p.Endpoints, &agentv1.Endpoint{Address: at.Addr().String(), Port: uint32(at.Port())})
	}
	return p
}

func table(services ...*agentv1.Service) *agentv1.ServiceTable {
	return &agentv1.ServiceTable{Version: 1, Services: services}
}

func cluster() *agentv1.ServiceTable {
	return table(
		service("default", "redis-master", "10.43.17.4", port("", tcp, 6379, "10.64.0.23:6379", "10.64.0.17:6379")),
		service("default", "kubernetes", "10.43.0.1", port("https", tcp, 443, "10.64.0.2:6443")),
		service("kube-system", "kube-dns", "10.43.0.10",
			port("dns", udp, 53, "10.64.0.9:53"), port("dns-tcp", tcp, 53, "10.64.0.9:53"), port("metrics", tcp, 9153, "10.64.0.9:9153")),
		service("default", "nobody", "10.43.9.9", port("http", tcp, 80)),
	)
}

func TestRenderGolden(t *testing.T) {
	for _, c := range []struct {
		name  string
		table *agentv1.ServiceTable
	}{
		{"empty", table()},
		{"cluster", cluster()},
		// The two tables the network namespace test swaps between.
		{"swap-1", swap("10.64.0.21:8080", "10.64.0.22:8080")},
		{"swap-2", swap("10.64.0.22:8080")},
		{"moved", func() *agentv1.ServiceTable {
			m := swap("10.64.0.21:8080", "10.64.0.22:8080")
			m.Services[0].ClusterIp = "10.43.0.60"
			return m
		}()},
		{"sticky", sticky(60, "10.64.0.21:8080", "10.64.0.22:8080")},
		{"sticky-2", sticky(60, "10.64.0.22:8080")},
		{"sticky-1s", sticky(1, "10.64.0.21:8080", "10.64.0.22:8080")},
		{"outside-1", outside("10.64.0.10:8080", "10.64.0.21:8080", "10.64.0.22:8080")},
		{"outside-2", outside2()},
		{"node-1", atNode("10.64.255.250", outside("10.64.0.10:8080", "10.64.0.21:8080", "10.64.0.22:8080"))},
		{"node-2", atNode("10.64.255.250", swap("10.64.0.22:8080"))},
		{"node-moved", atNode("10.64.255.251", swap("10.64.0.22:8080"))},
		{"no-endpoints", table(service("default", "nobody", "10.43.9.9", port("http", tcp, 80)))},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, err := Render(c.table, cidr)
			if err != nil {
				t.Fatal(err)
			}
			compare(t, c.name, got)
		})
	}
}

// compare checks a text against its golden file.
func compare(t *testing.T, name, got string) {
	t.Helper()
	golden := filepath.Join("testdata", name+".nft")
	if *update {
		if err := os.WriteFile(golden, []byte(got), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(golden)
	if err != nil {
		t.Fatal(err)
	}
	if got != string(want) {
		t.Errorf("ruleset differs from %s; run with -update and look at the diff\n%s", golden, got)
	}
}

// The files are applied one after another to a real kernel by test/netns/service_table.py, which
// checks that each ends in the same ruleset as a fresh Render of the new table.
func TestUpdateGolden(t *testing.T) {
	one, two := swap("10.64.0.21:8080", "10.64.0.22:8080"), swap("10.64.0.22:8080")
	moved := swap("10.64.0.21:8080", "10.64.0.22:8080")
	moved.Services[0].ClusterIp = "10.43.0.60"
	for _, c := range []struct {
		name     string
		old, new *agentv1.ServiceTable
	}{
		{"swap-1.to.swap-2", one, two},
		{"swap-2.to.swap-1", two, one},
		{"swap-1.to.moved", one, moved},
		{"moved.to.cluster", moved, cluster()},
		{"cluster.to.empty", cluster(), table()},
		{"empty.to.swap-1", table(), one},
		{"swap-1.to.sticky", one, sticky(60, "10.64.0.21:8080", "10.64.0.22:8080")},
		{"sticky.to.sticky-2", sticky(60, "10.64.0.21:8080", "10.64.0.22:8080"), sticky(60, "10.64.0.22:8080")},
		{"sticky-2.to.sticky", sticky(60, "10.64.0.22:8080"), sticky(60, "10.64.0.21:8080", "10.64.0.22:8080")},
		{"sticky.to.sticky-1s", sticky(60, "10.64.0.21:8080", "10.64.0.22:8080"), sticky(1, "10.64.0.21:8080", "10.64.0.22:8080")},
		{"swap-1.to.outside-1", one, outside("10.64.0.10:8080", "10.64.0.21:8080", "10.64.0.22:8080")},
		{"outside-1.to.outside-2", outside("10.64.0.10:8080", "10.64.0.21:8080", "10.64.0.22:8080"), outside2()},
		{"outside-2.to.outside-1", outside2(), outside("10.64.0.10:8080", "10.64.0.21:8080", "10.64.0.22:8080")},
		{"outside-1.to.swap-1", outside("10.64.0.10:8080", "10.64.0.21:8080", "10.64.0.22:8080"), one},
		{"swap-1.to.node-1", one, atNode("10.64.255.250", outside("10.64.0.10:8080", "10.64.0.21:8080", "10.64.0.22:8080"))},
		{"node-1.to.node-2", atNode("10.64.255.250", outside("10.64.0.10:8080", "10.64.0.21:8080", "10.64.0.22:8080")), atNode("10.64.255.250", two)},
		{"node-2.to.node-moved", atNode("10.64.255.250", two), atNode("10.64.255.251", two)},
		{"node-2.to.swap-2", atNode("10.64.255.250", two), two},
		{"sticky-1s.to.swap-1", sticky(1, "10.64.0.21:8080", "10.64.0.22:8080"), one},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, err := Update(c.old, c.new, cidr)
			if err != nil {
				t.Fatal(err)
			}
			compare(t, c.name, got)
		})
	}
}

func TestUpdateOfNothingIsEmpty(t *testing.T) {
	again := cluster()
	again.Version = 9
	if text, err := Update(cluster(), again, cidr); err != nil || text != "" {
		t.Errorf("Update = %q, %v; want nothing", text, err)
	}
}

// A change to one service writes nothing about another.
func TestUpdateLeavesOthersAlone(t *testing.T) {
	text, err := Update(swap("10.64.0.21:8080", "10.64.0.22:8080"), swap("10.64.0.22:8080"), cidr)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"echo", "self", "nobody", "service-ips", "delete table"} {
		if strings.Contains(text, name) {
			t.Errorf("the update names %q:\n%s", name, text)
		}
	}
}

func TestRenderIgnoresOrder(t *testing.T) {
	a := cluster()
	b := proto.CloneOf(a)
	for i, j := 0, len(b.Services)-1; i < j; i, j = i+1, j-1 {
		b.Services[i], b.Services[j] = b.Services[j], b.Services[i]
	}
	for _, s := range b.Services {
		for _, p := range s.Ports {
			for i, j := 0, len(p.Endpoints)-1; i < j; i, j = i+1, j-1 {
				p.Endpoints[i], p.Endpoints[j] = p.Endpoints[j], p.Endpoints[i]
			}
		}
	}
	first, err := Render(a, cidr)
	if err != nil {
		t.Fatal(err)
	}
	second, err := Render(b, cidr)
	if err != nil {
		t.Fatal(err)
	}
	if first != second {
		t.Error("the same table in another order gives another ruleset")
	}
}

var chainLine = regexp.MustCompile(`(?m)^(?:  chain (\S+) \{|add chain ip vxlet (\S+))$`)

func chains(text string) []string {
	var names []string
	for _, match := range chainLine.FindAllStringSubmatch(text, -1) {
		names = append(names, match[1]+match[2])
	}
	return names
}

// Two services may share an endpoint, DNS has one address for both protocols, and joining a
// namespace and a name with a dash is ambiguous. None of these may make two chains of one name.
func TestChainNames(t *testing.T) {
	long := strings.Repeat("n", 63)
	text, err := Render(table(
		service("a-b", "c", "10.43.0.2", port("", tcp, 80, "10.64.0.5:80")),
		service("a", "b-c", "10.43.0.3", port("", tcp, 80, "10.64.0.5:80")),
		service(long, long, "10.43.0.4", port("one", tcp, 80, "10.64.0.5:53", "10.64.0.6:53"), port("two", udp, 80, "10.64.0.5:53")),
		service(long, long[:62]+"x", "10.43.0.5", port("one", tcp, 80, "10.64.0.5:80", "10.64.0.5:80")),
	), cidr)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, name := range chains(text) {
		if seen[name] {
			t.Errorf("chain %s is there twice", name)
		}
		seen[name] = true
		if len(name) > maxName {
			t.Errorf("chain %s has %d characters", name, len(name))
		}
	}
	for _, match := range regexp.MustCompile(`goto ([^\s,]+)`).FindAllStringSubmatch(text, -1) {
		if !seen[match[1]] {
			t.Errorf("goto %s, a chain that is not there", match[1])
		}
	}
	// 5 service ports, 4 different endpoints (5:80/tcp, 5:53/tcp, 6:53/tcp, 5:53/udp), 2 base chains.
	if want := 5 + 4 + 2; len(seen) != want {
		t.Errorf("%d chains, want %d:\n%s", len(seen), want, text)
	}
}

func TestRenderRefuses(t *testing.T) {
	for _, c := range []struct {
		name  string
		table *agentv1.ServiceTable
		cidr  netip.Prefix
	}{
		{"sctp", table(service("d", "s", "10.43.0.2", port("", sctp, 80, "10.64.0.5:80"))), cidr},
		{"cluster IP not an address", table(service("d", "s", "None", port("", tcp, 80))), cidr},
		{"cluster IP outside the range", table(service("d", "s", "10.99.0.2", port("", tcp, 80))), cidr},
		{"IPv6 cluster IP", table(service("d", "s", "fd00::1", port("", tcp, 80))), cidr},
		{"port 0", table(service("d", "s", "10.43.0.2", port("", tcp, 0))), cidr},
		{"port too large", table(service("d", "s", "10.43.0.2", port("", tcp, 65536))), cidr},
		{"two services on one address and port", table(
			service("d", "s", "10.43.0.2", port("", tcp, 80)), service("d", "r", "10.43.0.2", port("", tcp, 80))), cidr},
		{"text in an endpoint", table(service("d", "s", "10.43.0.2", &agentv1.ServicePort{
			Protocol: tcp, Port: 80, Endpoints: []*agentv1.Endpoint{{Address: "10.64.0.5; flush ruleset", Port: 80}},
		})), cidr},
		{"entry too large", table(service("d", "s", "10.43.0.2", entry(65536, port("", tcp, 80)))), cidr},
		{"one entry for two services", table(
			service("d", "s", "10.43.0.2", entry(62848, port("", tcp, 80))), service("d", "r", "10.43.0.3", entry(62848, port("", tcp, 80)))), cidr},
		{"node port too large", atNode("10.64.255.250", table(service("d", "s", "10.43.0.2", &agentv1.ServicePort{Protocol: tcp, Port: 80, NodePort: 65536}))), cidr},
		{"one node port for two services", &agentv1.ServiceTable{NodeAddress: "10.64.255.250", Services: []*agentv1.Service{
			service("d", "s", "10.43.0.2", &agentv1.ServicePort{Protocol: tcp, Port: 80, NodePort: 30080}),
			service("d", "r", "10.43.0.3", &agentv1.ServicePort{Protocol: tcp, Port: 80, NodePort: 30080}),
		}}, cidr},
		{"text in the node's address", &agentv1.ServiceTable{NodeAddress: "10.64.255.250; flush ruleset"}, cidr},
		{"no service range", table(), netip.Prefix{}},
		{"IPv6 service range", table(), netip.MustParsePrefix("fd00::/108")},
	} {
		t.Run(c.name, func(t *testing.T) {
			text, err := Render(c.table, c.cidr)
			if !errors.Is(err, ErrRefused) || text != "" {
				t.Errorf("Render = %q, %v; want no text and ErrRefused", text, err)
			}
		})
	}
}

// Whatever a name holds, it cannot end the line it is written on.
func TestNamesCannotAddRules(t *testing.T) {
	text, err := Render(table(service("d\n}", "x { } ; flush ruleset", "10.43.0.2", port("p\n", tcp, 80, "10.64.0.5:80"))), cidr)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(text, "flush") && strings.Contains(text, "flush ruleset") {
		t.Errorf("the name got into the ruleset as it is:\n%s", text)
	}
	if n := len(chains(text)); n != 4 {
		t.Errorf("%d chains, want 4:\n%s", n, text)
	}
}

func TestStaleUDP(t *testing.T) {
	dns := func(endpoints ...string) *agentv1.ServiceTable {
		return table(service("kube-system", "kube-dns", "10.43.0.10",
			port("dns", udp, 53, endpoints...), port("dns-tcp", tcp, 53, endpoints...)))
	}
	flow := func(endpoint string) StaleFlow {
		return StaleFlow{Service: netip.MustParseAddrPort("10.43.0.10:53"), Endpoint: netip.MustParseAddrPort(endpoint)}
	}
	open := func(endpoints ...string) *agentv1.ServiceTable {
		t := dns(endpoints...)
		entry(62821, t.Services[0].Ports[0])
		entry(62821, t.Services[0].Ports[1])
		return t
	}
	node := func(endpoints ...string) *agentv1.ServiceTable {
		t := dns(endpoints...)
		t.NodeAddress, t.Services[0].Ports[0].NodePort = "10.64.255.250", 30053
		return t
	}
	atPort := StaleFlow{Service: netip.MustParseAddrPort("10.64.255.250:30053"), Endpoint: netip.MustParseAddrPort("10.64.0.9:53")}
	from := StaleFlow{Entry: 62821, Endpoint: netip.MustParseAddrPort("10.64.0.9:53")}
	for _, c := range []struct {
		name     string
		old, new *agentv1.ServiceTable
		want     []StaleFlow
	}{
		{"nothing changes", dns("10.64.0.9:53"), dns("10.64.0.9:53"), nil},
		{"endpoint added", dns("10.64.0.9:53"), dns("10.64.0.9:53", "10.64.0.8:53"), nil},
		{"endpoint replaced", dns("10.64.0.9:53"), dns("10.64.0.8:53"), []StaleFlow{flow("10.64.0.9:53")}},
		{"service gone", dns("10.64.0.9:53", "10.64.0.8:53"), table(), []StaleFlow{flow("10.64.0.8:53"), flow("10.64.0.9:53")}},
		{"first table", table(), dns("10.64.0.9:53"), nil},
		{"endpoint replaced, with an entry", open("10.64.0.9:53"), open("10.64.0.8:53"), []StaleFlow{flow("10.64.0.9:53"), from}},
		{"endpoint replaced, with a node port", node("10.64.0.9:53"), node("10.64.0.8:53"), []StaleFlow{flow("10.64.0.9:53"), atPort}},
		{"entry gone", open("10.64.0.9:53"), dns("10.64.0.9:53"), []StaleFlow{from}},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, err := StaleUDP(c.old, c.new, cidr)
			if err != nil {
				t.Fatal(err)
			}
			if len(got) != len(c.want) {
				t.Fatalf("got %v, want %v", got, c.want)
			}
			for i := range got {
				if got[i] != c.want[i] {
					t.Errorf("got %v, want %v", got, c.want)
				}
			}
		})
	}
}

// entry gives a port an entry for connections from outside.
func entry(number uint32, p *agentv1.ServicePort) *agentv1.ServicePort {
	p.EntryPort = number
	return p
}

// outside is swap with entries. A TCP and a UDP port have the same number, as a nodePort can.
func outside(web ...string) *agentv1.ServiceTable {
	t := swap(web...)
	entry(62848, t.Services[0].Ports[0])
	entry(62848, t.Services[1].Ports[0])
	entry(62850, t.Services[3].Ports[0])
	entry(62850, t.Services[3].Ports[1])
	return t
}

// outside2 has one endpoint less for web, and some for nobody.
func outside2() *agentv1.ServiceTable {
	t := outside("10.64.0.21:8080", "10.64.0.22:8080")
	t.Services[3].Ports = []*agentv1.ServicePort{
		entry(62850, port("", tcp, 80, "10.64.0.21:8080")), entry(62850, port("u", udp, 80, "10.64.0.21:5353")),
	}
	return t
}

// atNode gives a table the node's address, and node ports to web, echo and nobody. Two have one number, as those of TCP
// and of UDP can.
func atNode(address string, t *agentv1.ServiceTable) *agentv1.ServiceTable {
	t = proto.CloneOf(t)
	t.NodeAddress = address
	for i, number := range map[int]uint32{0: 30080, 1: 30080, 3: 30082} {
		if i < len(t.Services) && t.Services[i].Ports[0].NodePort == 0 {
			t.Services[i].Ports[0].NodePort = number
		}
	}
	return t
}

// sticky is swap with an affinity.
func sticky(seconds uint32, web ...string) *agentv1.ServiceTable {
	t := swap(web...)
	t.Services[0].AffinitySeconds = seconds
	return t
}

func swap(web ...string) *agentv1.ServiceTable {
	return table(
		service("default", "web", "10.43.0.50", port("", tcp, 80, web...)),
		service("default", "echo", "10.43.0.51", port("", udp, 53, "10.64.0.21:5353")),
		service("default", "self", "10.43.0.52", port("", tcp, 80, "10.64.0.10:8080")),
		service("default", "nobody", "10.43.0.53", port("", tcp, 80), port("u", udp, 80)),
	)
}
