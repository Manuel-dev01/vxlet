// Package guesttest runs the agent, as it is in a pod, in the machines of a fake cluster. Only the kernel
// under it is not there.
package guesttest

import (
	"context"
	"fmt"
	"net/netip"
	"os"
	"sync"
	"sync/atomic"
	"testing"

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
func (Kernel) NFT(context.Context, string) error                            { return nil }
func (Kernel) DestroySockets(netip.Addr) (int, error)                       { return 0, nil }
func (Kernel) ForgetFlows(func(guest.Flow) bool) (int, error)               { return 0, nil }
func (Kernel) MountEmpty(string, string, int64) error                       { return nil }
func (Kernel) Mounted(string) bool                                          { return false }
func (Kernel) Sync() error                                                  { return nil }
func (Kernel) Disk() (guest.DiskUse, error)                                 { return guest.DiskUse{}, nil }
func (Kernel) Shell(context.Context, string, []string) ([]byte, int, error) { return nil, 0, nil }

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
}

// kernel can also say that the machine has its source's address, while the agent of a fork is brought to where
// its source's was.
type kernel struct {
	Kernel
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

// Boots gives what starts the agent in each machine, for a fakecontrol.NewGuest. The agent of a fork has its
// source's files, and what its source was last told.
func Boots(t testing.TB) func(host fakecontrol.Host, from any) *Machine {
	var boots atomic.Int64
	return func(host fakecontrol.Host, from any) *Machine {
		m := &Machine{t: t, kernel: &kernel{Kernel: Kernel{Host: host}}, root: directory(t)}
		if from == nil {
			m.kernel.Boot = fmt.Sprint("boot-", boots.Add(1))
			m.Server = guest.New(guest.Options{Root: m.root, System: m.kernel})
			return m
		}
		had := from.(memory)
		if err := os.CopyFS(m.root, os.DirFS(had.root)); err != nil {
			t.Error(err)
		}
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

// Memory is what a point keeps of the agent.
func (m *Machine) Memory() any {
	m.mu.Lock()
	defer m.mu.Unlock()
	had := memory{boot: m.kernel.Boot, address: m.kernel.Host.Address(), root: directory(m.t), last: m.last}
	if err := os.CopyFS(had.root, os.DirFS(m.root)); err != nil {
		m.t.Error(err)
	}
	return had
}

func (m *Machine) Register(to grpc.ServiceRegistrar) {
	initpb.RegisterGuestServer(to, m)
	agentv1.RegisterAgentServer(to, m.Server)
}
