package guest

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	initpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/init"
)

const (
	initsFile = "nameserver 10.64.0.1\n"
	podsFile  = "nameserver 10.43.0.10\nsearch default.svc.cluster.local\noptions ndots:5\n"
)

// replaced writes /etc/resolv.conf as init does it.
func (p *pod) replaced(text string) {
	p.t.Helper()
	draft := filepath.Join(p.root, "etc", ".resolv.conf.virtax")
	if err := put(draft, []byte(text), 0o644); err != nil {
		p.t.Fatal(err)
	}
	if err := os.Rename(draft, filepath.Join(p.root, resolvConfFile)); err != nil {
		p.t.Fatal(err)
	}
}

// written writes into the file that is there, as a process of the pod does it.
func (p *pod) written(text string) {
	p.t.Helper()
	if err := os.WriteFile(filepath.Join(p.root, resolvConfFile), []byte(text), 0o644); err != nil {
		p.t.Fatal(err)
	}
}

func (p *pod) named(hostname string) {
	p.t.Helper()
	if err := put(filepath.Join(p.root, hostnameFile), []byte(hostname+"\n"), 0o644); err != nil {
		p.t.Fatal(err)
	}
}

func TestKeepResolver(t *testing.T) {
	const own = "nameserver 9.9.9.9\nsearch mine\n"
	machines := func(config *agentv1.Config) { config.DNS = agentv1.ConfigDNS{UseMachine: true} }
	more := func(config *agentv1.Config) {
		config.DNS = agentv1.ConfigDNS{UseMachine: true, Search: []string{"a"}}
	}
	for _, c := range []struct {
		name   string
		config func(*agentv1.Config)
		do     func(p *pod)
		want   string
	}{
		{"nothing", nil, func(*pod) {}, podsFile},
		{"init replaces it", nil, func(p *pod) { p.replaced(initsFile) }, podsFile},
		{"init replaces it on a host with another name server", nil, func(p *pod) { p.replaced("nameserver 10.65.0.1\nnameserver 10.65.0.2\n") }, podsFile},
		{"init writes into it", nil, func(p *pod) { p.written(initsFile) }, podsFile},
		{"it is removed", nil, func(p *pod) { _ = os.Remove(filepath.Join(p.root, resolvConfFile)) }, podsFile},
		{"the pod changes it", nil, func(p *pod) { p.written(own) }, own},
		{"the pod writes only a name server", nil, func(p *pod) { p.written("nameserver 9.9.9.9\n") }, "nameserver 9.9.9.9\n"},
		{"the pod empties it", nil, func(p *pod) { p.written("") }, ""},
		{"init replaces what the pod changed", nil, func(p *pod) { p.written(own); p.keepNames(); p.replaced(initsFile) }, own},
		{"the same with an agent that starts again", nil, func(p *pod) { p.written(own); p.keepNames(); p.restart(); p.replaced(initsFile) }, own},
		{"the pod changes it back", nil, func(p *pod) { p.written(own); p.keepNames(); p.written(podsFile); p.keepNames(); p.replaced(initsFile) }, podsFile},
		{"init replaces it while no agent runs", nil, func(p *pod) { p.restart(); p.replaced(initsFile) }, podsFile},
		{"the pod has the machine's", machines, func(p *pod) { p.replaced("nameserver 10.65.0.1\n") }, "nameserver 10.65.0.1\n"},
		{"the pod has the machine's and more", more, func(p *pod) { p.replaced("nameserver 10.65.0.1\n") }, "nameserver 10.65.0.1\nsearch a\n"},
		{"the pod has a volume there", func(config *agentv1.Config) { config.OwnFiles = []string{resolvConfFile} }, func(p *pod) { p.replaced("nameserver 9.9.9.9\n") }, "nameserver 9.9.9.9\n"},
	} {
		t.Run(c.name, func(t *testing.T) {
			p := newPod(t)
			p.replaced(initsFile)
			config := configOf("source", sourceUID, "a", 1)
			if c.config != nil {
				c.config(&config)
			}
			p.configure(config)
			p.named("source")
			c.do(p)
			for range 2 { // the second time it finds all as it is to be
				if p.Server.config == nil {
					p.configure(config) // init tells it to an agent that starts again
				}
				p.keepNames()
				if got := p.file(resolvConfFile); got != c.want {
					t.Errorf("got\n%s\nwant\n%s", got, c.want)
				}
			}
			p.hook(initpb.Hook_HOOK_AFTER_WAKE)
			if got := p.file(resolvConfFile); got != c.want {
				t.Errorf("after a wake it is\n%s", got)
			}
		})
	}
}

// Once all is right nothing is written, or each write would be the reason for the next.
func TestKeepNamesIsQuiet(t *testing.T) {
	p := newPod(t)
	p.replaced(initsFile)
	p.configure(configOf("source", sourceUID, "a", 1))
	p.named("source")
	before, err := os.Stat(filepath.Join(p.root, resolvConfFile))
	if err != nil {
		t.Fatal(err)
	}
	kept, err := os.Stat(filepath.Join(p.root, resolverFile))
	if err != nil {
		t.Fatal(err)
	}
	p.kernel.did = nil
	p.keepNames()
	p.resolver = resolver{} // as in an agent that starts again
	for range 3 {
		p.keepNames()
	}
	if now, err := os.Stat(filepath.Join(p.root, resolverFile)); err != nil || !os.SameFile(kept, now) {
		t.Errorf("what is known of the file is written again, though it is the same: %v", err)
	}
	after, err := os.Stat(filepath.Join(p.root, resolvConfFile))
	if err != nil || !os.SameFile(before, after) || !after.ModTime().Equal(before.ModTime()) || len(p.kernel.did) > 0 {
		t.Errorf("it did %q, and the file is another one: %v", p.kernel.did, err)
	}
	p.named("p-1d4df0f2daa5")
	if p.keepNames(); strings.Join(p.kernel.did, " ") != "hostname source" {
		t.Errorf("it did %q", p.kernel.did)
	}
}

// With dnsPolicy Default the pod has the machine's name servers, and so do its further containers.
func TestKeepNamesOfContainers(t *testing.T) {
	p := newPod(t)
	p.replaced(initsFile)
	p.named("source")
	config := containersConfig(agentv1.ConfigContainer{Name: "web", Kind: app})
	config.DNS = agentv1.ConfigDNS{UseMachine: true}
	p.configure(config)
	for _, text := range []string{initsFile, "nameserver 10.65.0.1\n"} {
		p.replaced(text)
		p.keepNames()
		if got := p.file(namesDir + "/resolv.conf"); got != text {
			t.Errorf("a further container has %q, want %q", got, text)
		}
	}
	if hosts := p.file(namesDir + "/hosts"); !strings.Contains(hosts, "source") {
		t.Errorf("its /etc/hosts is %q", hosts)
	}
}

// A fork has the memory of its source, with what the agent knows of the file there. It gets its own names with its
// identity, and what the source's workload wrote into the file is not its own.
func TestKeepNamesOfAFork(t *testing.T) {
	p := newPod(t)
	p.replaced(initsFile)
	forkOf(t, p)
	p.written("nameserver 9.9.9.9\nsearch source\n")
	p.keepNames()
	p.replaced(initsFile)
	p.named("p-ffffffffffff")
	p.hook(initpb.Hook_HOOK_AFTER_START_FROM_POINT)
	p.kernel.hostname = "p-ffffffffffff"
	if p.keepNames() || p.kernel.hostname == "source" {
		t.Error("a fork without an identity got the source's names")
	}
	p.configure(configOf("fork", forkUID, "b", 2))
	if _, err := p.Reidentify(t.Context(), identityOf("fork", forkUID, "b", 2)); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if p.file(resolvConfFile) != podsFile || p.kernel.hostname != "fork" {
			t.Errorf("it is %s, with\n%s", p.kernel.hostname, p.file(resolvConfFile))
		}
		// It moves.
		p.replaced(initsFile)
		p.kernel.hostname = "p-ffffffffffff"
		if !p.keepNames() {
			t.Error("it is not done")
		}
	}
}
