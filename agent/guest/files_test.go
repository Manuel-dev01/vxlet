package guest

import (
	"os"
	"path/filepath"
	"testing"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
)

func TestHosts(t *testing.T) {
	pod := agentv1.ConfigPod{Namespace: "db", Hostname: "pg-0", Subdomain: "pg"}
	got := string(hosts(pod, "cluster.local", "10.64.0.5", []agentv1.ConfigHostAlias{{IP: "10.0.0.1", Hostnames: []string{"a", "b"}}}))
	want := "# Written by vxlet.\n127.0.0.1\tlocalhost\n::1\tlocalhost ip6-localhost ip6-loopback\nfe00::0\tip6-localnet\nfe00::0\tip6-mcastprefix\nfe00::1\tip6-allnodes\nfe00::2\tip6-allrouters\n" +
		"10.64.0.5\tpg-0.pg.db.svc.cluster.local\tpg-0\n10.0.0.1\ta\tb\n"
	if got != want {
		t.Errorf("got\n%s\nwant\n%s", got, want)
	}
}

func TestResolvConf(t *testing.T) {
	const machine = "# virtax\nnameserver 10.64.0.1\nsearch lan\noptions ndots:1 edns0\n"
	for name, c := range map[string]struct {
		dns  agentv1.ConfigDNS
		want string
	}{
		"cluster":           {agentv1.ConfigDNS{Nameservers: []string{"10.43.0.10"}, Search: []string{"a", "b"}, Options: []string{"ndots:5"}}, "nameserver 10.43.0.10\nsearch a b\noptions ndots:5\n"},
		"the machine's own": {agentv1.ConfigDNS{UseMachine: true}, machine},
		"with more":         {agentv1.ConfigDNS{UseMachine: true, Nameservers: []string{"1.1.1.1", "10.64.0.1"}, Search: []string{"a"}, Options: []string{"ndots:3"}}, "# virtax\nnameserver 10.64.0.1\nnameserver 1.1.1.1\nsearch lan a\noptions edns0 ndots:3\n"},
	} {
		t.Run(name, func(t *testing.T) {
			got := resolvConf(c.dns, []byte(machine))
			if string(got) != c.want {
				t.Errorf("got\n%s\nwant\n%s", got, c.want)
			}
			if again := resolvConf(c.dns, got); string(again) != c.want {
				t.Errorf("made again it is\n%s", again)
			}
		})
	}
}

func TestMachineID(t *testing.T) {
	if got := machineID("6F1C2D3E-0000-4000-8000-0000000000aa"); got != "6f1c2d3e0000400080000000000000aa" {
		t.Errorf("got %q", got)
	}
	// A static pod's UID is a hash with no dashes, and a test's can be anything.
	if a, b := machineID("odd"), machineID("odd"); len(a) != 32 || a == b {
		t.Errorf("got %q and %q", a, b)
	}
}

func TestStats(t *testing.T) {
	root := t.TempDir()
	for name, text := range map[string]string{
		"stat":                                 "cpu  100 5 45 9000 70 2 3 11 0 0\ncpu0 1 1 1 1 1 1 1\nctxt 5\n",
		"meminfo":                              "MemTotal:        2000 kB\nMemFree:          500 kB\nMemAvailable:    1200 kB\nAnonPages:        300 kB\n",
		"vmstat":                               "pgfault 77\npgmajfault 8\n",
		"net/dev":                              "Inter-|   Receive  |  Transmit\n face |bytes packets errs\n  eth0:123456 10 1 0 0 0 0 0 654321 20 2 0 0 0 0 0\n    lo: 9 9 9 9 9 9 9 9 9 9 9 9 9 9 9 9\n",
		"net/snmp":                             "Ip: Forwarding DefaultTTL\nIp: 1 64\nTcp: RtoAlgorithm ActiveOpens PassiveOpens\nTcp: 1 31 42\n",
		"net/tcp":                              heading + "   0: 00000000:0050 00000000:0000 0A 0 0 0\n   1: 0700400A:0050 0800400A:9C40 01 0 0 0\n",
		"sys/net/netfilter/nf_conntrack_count": "6\n",
		"1/stat":                               "", "20/stat": "",
	} {
		if err := put(filepath.Join(root, "proc", name), []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	s := New(Options{System: &fake{address: "10.64.0.7"}, Root: root})
	got, err := s.Stats(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	const kib = 1024
	for name, pair := range map[string][2]uint64{
		"cpu":          {got.CpuUsageCoreNanoseconds, 155 * 10_000_000},
		"working set":  {got.MemoryWorkingSetBytes, 800 * kib},
		"available":    {got.MemoryAvailableBytes, 1200 * kib},
		"usage":        {got.MemoryUsageBytes, 1500 * kib},
		"rss":          {got.MemoryRssBytes, 300 * kib},
		"faults":       {got.PageFaults, 77},
		"major faults": {got.MajorPageFaults, 8},
		"received":     {got.RxBytes, 123456},
		"rx errors":    {got.RxErrors, 1},
		"sent":         {got.TxBytes, 654321},
		"tx errors":    {got.TxErrors, 2},
		"processes":    {uint64(got.Processes), 2},
		"conntrack":    {got.ConntrackEntries, 6},
		"accepted":     {got.ConnectionsAccepted, 42},
		"open":         {uint64(got.GetConnectionsOpen()), 1},
		"disk":         {got.FsUsedBytes, 40},
	} {
		if pair[0] != pair[1] {
			t.Errorf("%s: got %d, want %d", name, pair[0], pair[1])
		}
	}
	if err := os.RemoveAll(filepath.Join(root, "proc")); err != nil {
		t.Fatal(err)
	}
	if got, err := s.Stats(t.Context(), nil); err != nil || got.FsCapacityBytes != 100 || got.ConnectionsOpen != nil {
		t.Errorf("with no /proc: %v, %v", got, err)
	}
}
