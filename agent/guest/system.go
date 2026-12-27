// Package guest is vxlet-agent: what vxlet runs inside every pod's machine.
//
// Init starts it, tells it the pod's configuration, and tells it the moments of the machine's life.
// The controller calls it through virtax to give the pod its Services, to probe it, and to give a
// fork an identity of its own.
package guest

import (
	"context"
	"net/netip"
)

// System is what the agent does to the guest's kernel. Files are apart from it: they go by
// Options.Root.
type System interface {
	Runtime
	// Address is the IPv4 address of eth0 now.
	Address() (netip.Addr, error)
	// BootID is the kernel's id of this boot.
	BootID() string
	SetHostname(name string) error
	// OpenLowPorts lets every user listen on ports below 1024, and send pings.
	OpenLowPorts() error
	// SetSysctl makes a setting of the kernel: see agentv1.ConfigSysctl.
	SetSysctl(name, value string) error
	// TrackFlows makes room in conntrack for as many connections as a node of Kubernetes has.
	TrackFlows() error
	// PassOn lets the machine send on packets that are for others, as for connections from outside to a Service. It is
	// an error too when the kernel does not take the rules for that.
	PassOn(ctx context.Context) error
	// NFT applies a script in one transaction.
	NFT(ctx context.Context, script string) error
	// DestroySockets ends every TCP and UDP socket whose own address is addr, and says how many. It goes on
	// after one that it cannot end. A kernel that can end none gives errors.ErrUnsupported.
	DestroySockets(addr netip.Addr) (int, error)
	// ForgetFlows drops the conntrack entries that drop picks, and says how many.
	ForgetFlows(drop func(Flow) bool) (int, error)
	// MountEmpty puts an empty directory over path: a tmpfs of at most size bytes (0 for no limit)
	// when backing is empty, and the directory backing otherwise.
	MountEmpty(path, backing string, size int64) error
	// SubPath gives the path of a part of the volume at dir. When nothing is there it makes a directory, or fails if it
	// is not to make one. No link in the volume leads out of it.
	SubPath(dir, part string, makes bool) (string, error)
	// Followed says whether somebody follows the logs in a directory.
	Followed(dir string) bool
	// Bind mounts the file or directory from over path as well.
	Bind(from, path string, readOnly bool) error
	// GiveToGroup gives a volume's files to a group, which may then read and write them all. What is mounted inside of
	// it is left as it is, and so is a volume that can only be read. With onMismatch, nothing is done when the top
	// directory is the group's already.
	GiveToGroup(dir string, group int, onMismatch bool) error
	// Mounted says whether something is mounted at path.
	Mounted(path string) bool
	// Sync writes the root file system's changes to its disk.
	Sync() error
	// Disk is the use of the root file system.
	Disk() (DiskUse, error)
	// Shell runs a command with sh -c, as root, and gives what it wrote.
	Shell(ctx context.Context, command string, env []string) (output []byte, exit int, err error)
}

// Flow is one IPv4 entry of conntrack.
type Flow struct {
	Protocol uint8 // 6 for TCP, 17 for UDP
	// From and To are as the pod sent the first packet, before translation.
	From, To netip.AddrPort
	// Answers is where the answers come from: To, or the endpoint that a ClusterIP was translated to.
	Answers netip.AddrPort
}

// DiskUse is what statfs says.
type DiskUse struct{ Capacity, Used, InodesUsed uint64 }
