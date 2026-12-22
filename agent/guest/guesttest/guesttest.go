// Package guesttest runs the agent, as it is in a pod, in the machines of a fake cluster. Only the kernel
// under it is not there.
package guesttest

import (
	"context"
	"fmt"
	"net/netip"
	"sync/atomic"
	"testing"

	"github.com/Manuel-dev01/vxlet/agent/guest"
	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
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

// Agent has the machines of a fake cluster run the agent. A machine that starts from a point starts one anew.
func Agent(t testing.TB) fakecontrol.Option {
	var boots atomic.Int64
	return fakecontrol.GuestService(agentv1.ServiceName, func(host fakecontrol.Host, _ any) fakecontrol.Guest {
		return agent{guest.New(guest.Options{Root: t.TempDir(), System: Kernel{Host: host, Boot: fmt.Sprint("boot-", boots.Add(1))}})}
	})
}

type agent struct{ *guest.Server }

func (agent) Memory() any { return nil }
