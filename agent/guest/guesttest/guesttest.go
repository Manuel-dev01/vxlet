// Package guesttest runs the agent, as it is in a pod, in the machines of a fake cluster. Only the kernel
// under it is not there.
package guesttest

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/Manuel-dev01/vxlet/agent/guest"
	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	initpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/init"
	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

// Kernel is a guest's kernel that does as it is told and changes nothing.
type Kernel struct {
	Host fakecontrol.Host
	Boot string
}

// Address is what the machine has now.
func (k Kernel) Address() (netip.Addr, error) { return netip.ParseAddr(k.Host.Address()) }

// BootID is another one for each start.
func (k Kernel) BootID() string { return k.Boot }

func (Kernel) SetHostname(string) error                                     { return nil }
func (Kernel) OpenLowPorts() error                                          { return nil }
func (Kernel) SetSysctl(string, string) error                               { return nil }
func (Kernel) TrackFlows() error                                            { return nil }
func (Kernel) PassOn(context.Context) error                                 { return nil }
func (Kernel) NFT(context.Context, string) error                            { return nil }
func (Kernel) DestroySockets(netip.Addr) (int, error)                       { return 0, nil }
func (Kernel) ForgetFlows(func(guest.Flow) bool) (int, error)               { return 0, nil }
func (Kernel) MountEmpty(string, string, int64) error                       { return nil }
func (Kernel) Followed(string) bool                                         { return false }
func (Kernel) Bind(string, string, bool) error                              { return nil }
func (Kernel) GiveToGroup(string, int, bool) error                          { return nil }
func (Kernel) Sync() error                                                  { return nil }
func (Kernel) Disk() (guest.DiskUse, error)                                 { return guest.DiskUse{}, nil }
func (Kernel) Shell(context.Context, string, []string) ([]byte, int, error) { return nil, 0, nil }

// SubPath makes the part, also in an image, whose files are not here.
func (Kernel) SubPath(dir, part string, _ bool) (string, error) {
	at := filepath.Join(dir, part)
	return at, os.MkdirAll(at, 0o777)
}

// Mounted is true for the disks of volumes alone, which init mounts before the agent starts.
func (Kernel) Mounted(path string) bool {
	return strings.Contains(filepath.ToSlash(path), agentv1.VolumesDir+"/")
}

// Agent has the machines of a fake cluster run the agent.
func Agent(t testing.TB) fakecontrol.Option {
	boot := Boots(t)
	return fakecontrol.GuestService(agentv1.ServiceName, func(host fakecontrol.Host, from any) fakecontrol.Guest { return boot(host, from) })
}

// Machine is the agent in a fake machine.
type Machine struct {
	*guest.Server
	t      testing.TB
	kernel *kernel
	root   string

	mu   sync.Mutex
	last *initpb.ConfigureRequest
	// began says that the main command runs since the boot, and that the test has not said otherwise.
	began bool
}

// kernel can also say that the machine has its source's address, while the agent of a fork is brought to where
// its source's was.
type kernel struct {
	Kernel
	containers
	was *string
}

func (k *kernel) Address() (netip.Addr, error) {
	if k.was != nil {
		return netip.ParseAddr(*k.was)
	}
	return k.Kernel.Address()
}

// memory is what a fork has of its source.
type memory struct {
	boot, address, root string
	last                *initpb.ConfigureRequest
}

// directory is for the files of an agent. The agent may still write one when the test is over, which t.TempDir
// would call a failure.
func directory(t testing.TB) string {
	dir, err := os.MkdirTemp("", "vxlet-agent-")
	if err != nil {
		t.Error(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

// copyFiles fills a directory with what an agent has in its own. A real machine is held still meanwhile and this one
// is not, so a file that the agent replaces just then can be gone, or closed to others on Windows: then it is done
// again.
func copyFiles(t testing.TB, to, from string) {
	var err error
	for range 20 {
		if err = os.CopyFS(to, os.DirFS(from)); err == nil {
			return
		}
		if _, gone := os.Stat(from); errors.Is(gone, fs.ErrNotExist) {
			return // the test is over, and took its directories away while a fork was still starting
		}
		time.Sleep(10 * time.Millisecond)
		entries, _ := os.ReadDir(to)
		for _, one := range entries {
			_ = os.RemoveAll(filepath.Join(to, one.Name()))
		}
	}
	t.Error(err)
}

// Boots gives what starts the agent in each machine, for a fakecontrol.NewGuest. The agent of a fork has its
// source's files, and what its source was last told.
func Boots(t testing.TB) func(host fakecontrol.Host, from any) *Machine {
	var boots atomic.Int64
	return func(host fakecontrol.Host, from any) *Machine {
		m := &Machine{t: t, kernel: &kernel{Kernel: Kernel{Host: host}}, root: directory(t)}
		m.kernel.containers.root, m.kernel.containers.boot = m.root, func() string { return m.kernel.Boot }
		t.Cleanup(func() { m.Close() })
		if from == nil {
			m.kernel.Boot = fmt.Sprint("boot-", boots.Add(1))
			m.Server = guest.New(guest.Options{Root: m.root, System: m.kernel})
			m.Runs(func(runs *guest.Runs) { runs.Begin(time.Now()) })
			m.began = true
			return m
		}
		had := from.(memory)
		copyFiles(t, m.root, had.root)
		m.kernel.Boot, m.kernel.was = had.boot, &had.address
		m.Server = guest.New(guest.Options{Root: m.root, System: m.kernel})
		if _, err := m.Configure(context.Background(), had.last); err != nil {
			t.Error(err)
		}
		m.kernel.was = nil
		return m
	}
}

func (m *Machine) Configure(ctx context.Context, request *initpb.ConfigureRequest) (*initpb.ConfigureAnswer, error) {
	m.mu.Lock()
	m.last = request
	m.mu.Unlock()
	return m.Server.Configure(ctx, request)
}

// Again is the agent that init starts in the place of this one after it was killed: it has the same files, in
// the same boot, and is told the same configuration. This one is not to be called any more.
func (m *Machine) Again(ctx context.Context) (*Machine, error) {
	m.mu.Lock()
	last := m.last
	m.mu.Unlock()
	next := &Machine{t: m.t, kernel: m.kernel, root: m.root}
	m.Close()
	next.Server = guest.New(guest.Options{Root: next.root, System: next.kernel})
	m.t.Cleanup(func() { next.Close() })
	if last == nil {
		return next, nil
	}
	_, err := next.Configure(ctx, last)
	return next, err
}

// Memory is what a point keeps of the agent.
func (m *Machine) Memory() any {
	m.mu.Lock()
	defer m.mu.Unlock()
	had := memory{boot: m.kernel.Boot, address: m.kernel.Host.Address(), root: directory(m.t), last: m.last}
	copyFiles(m.t, had.root, m.root)
	return had
}

func (m *Machine) Register(to grpc.ServiceRegistrar) {
	initpb.RegisterGuestServer(to, m)
	agentv1.RegisterAgentServer(to, m.Server)
}

// Awaits says whether the shim still has the main command wait for other containers.
func (m *Machine) Awaits() bool { return guest.AwaitsContainers(m.root, m.kernel.Boot) }

// Runs has the shim say something of the machine's main command. The first time it begins with no run at all.
// Until then the command runs since the boot.
func (m *Machine) Runs(change func(*guest.Runs)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	runs := guest.ReadRuns(m.root, m.kernel.Boot)
	if m.began {
		runs, m.began = guest.Runs{Boot: m.kernel.Boot}, false
	}
	change(&runs)
	if err := runs.Keep(m.root); err != nil {
		m.t.Error(err)
	}
}
