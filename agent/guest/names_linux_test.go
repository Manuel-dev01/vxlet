package guest

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
)

// eventually waits for what takes the agent a fraction of a second.
func eventually(t *testing.T, what string, is func() bool) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); !is(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("not within 5 s: %s", what)
		}
	}
}

func (p *pod) keeps(t *testing.T) (stop func()) {
	ctx, cancel := context.WithCancel(t.Context())
	ended := make(chan struct{})
	go func() { defer close(ended); p.KeepNames(ctx) }()
	return func() {
		t.Helper()
		cancel()
		select {
		case <-ended:
		case <-time.After(5 * time.Second):
			t.Error("it goes on after its end")
		}
	}
}

func TestResolverIsWatched(t *testing.T) {
	p := newPod(t)
	p.replaced(initsFile)
	p.named("source")
	defer p.keeps(t)()
	p.configure(configOf("source", sourceUID, "a", 1))
	is := func(want string) func() bool { return func() bool { return p.file(resolvConfFile) == want } }
	for range 3 {
		p.replaced(initsFile)
		eventually(t, "the pod's file is back", is(podsFile))
	}
	p.written("search mine\n")
	time.Sleep(3 * lookPause)
	if !is("search mine\n")() {
		t.Errorf("the pod's own change is gone: %s", p.file(resolvConfFile))
	}
	p.replaced(initsFile)
	eventually(t, "the pod's own change is back", is("search mine\n"))
	if len(p.status().GetWarnings()) > 0 {
		t.Errorf("it warns: %q", p.status().GetWarnings())
	}
}

// Where the file cannot be written, that is said once, and is no reason to look again.
func TestKernelResolverThatCannotBeWritten(t *testing.T) {
	system, _ := rig(t)
	p := &pod{t: t, root: t.TempDir()}
	log := &lines{}
	p.Server = New(Options{System: system, Root: p.root, Log: slog.New(slog.NewTextHandler(log, nil))})
	defer p.Close()
	p.replaced(initsFile)
	p.named("source")
	at := p.path(resolvConfFile)
	if err := system.Bind(at, at, true); err != nil {
		t.Fatal(err)
	}
	defer unix.Unmount(at, 0)
	config := configOf("source", sourceUID, "a", 1)
	p.config, p.identity.Reidentified = &config, true
	defer p.keeps(t)()
	eventually(t, "it warns", func() bool { return log.count("could not be kept") > 0 })
	time.Sleep(20 * lookPause)
	if n := log.count("could not be kept"); n != 1 || p.file(resolvConfFile) != initsFile {
		t.Errorf("it warned %d times", n)
	}
}

type lines struct {
	mu   sync.Mutex
	text bytes.Buffer
}

func (l *lines) Write(line []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.text.Write(line)
}

func (l *lines) count(what string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Count(l.text.String(), what)
}

// The kernel says that its host name is another one. This has a kernel's names of its own.
func TestKernelKeepsTheHostname(t *testing.T) {
	system, _ := rig(t)
	s := New(Options{System: system})
	defer s.Close()
	s.config = &agentv1.Config{Pod: agentv1.ConfigPod{UID: sourceUID, Hostname: "web-0"}, OwnFiles: []string{resolvConfFile}}
	s.identity.Reidentified = true
	p := &pod{Server: s, t: t}
	defer p.keeps(t)()
	is := func(want string) func() bool {
		return func() bool { name, _ := os.Hostname(); return name == want }
	}
	eventually(t, "the host name is the pod's", is("web-0"))
	for range 3 {
		if err := unix.Sethostname([]byte("p-1d4df0f2daa5")); err != nil {
			t.Fatal(err)
		}
		eventually(t, "the host name is the pod's again", is("web-0"))
	}
	// It waits, and does not look again and again.
	used := func() time.Duration {
		var use unix.Rusage
		if err := unix.Getrusage(unix.RUSAGE_SELF, &use); err != nil {
			t.Fatal(err)
		}
		return time.Duration(use.Utime.Nano() + use.Stime.Nano())
	}
	time.Sleep(3 * lookPause)
	before := used()
	time.Sleep(time.Second)
	if took := used() - before; took > 100*time.Millisecond {
		t.Errorf("it took %v of a second to do nothing", took)
	}
	if text := strings.Join(s.warnings, " "); text != "" {
		t.Errorf("it warns: %s", text)
	}
}
