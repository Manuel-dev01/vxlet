package guest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// openCarefully has an open neither follow a link nor wait for the other end of a pipe.
const openCarefully = unix.O_NOFOLLOW | unix.O_NONBLOCK

// Linux is the System of a real machine.
type Linux struct {
	// Nft is the command that runs nft, without its arguments: see FindNft.
	Nft []string
	// Device is the pod's net device.
	Device string
}

var _ System = Linux{}

// FindNft is the command for the nft in a directory. Its libraries and their loader are in lib beside it,
// since the pod's image may have none that fit. Without a loader there, nft runs by itself.
func FindNft(dir string) []string {
	nft, lib := filepath.Join(dir, "nft"), filepath.Join(dir, "lib")
	if loaders, _ := filepath.Glob(filepath.Join(lib, "ld-*.so*")); len(loaders) == 1 {
		return []string{loaders[0], "--library-path", lib, nft}
	}
	return []string{nft}
}

// Address is the first IPv4 address of the device.
func (l Linux) Address() (netip.Addr, error) {
	device, err := net.InterfaceByName(l.Device)
	if err != nil {
		return netip.Addr{}, err
	}
	addresses, err := device.Addrs()
	if err != nil {
		return netip.Addr{}, err
	}
	for _, address := range addresses {
		if prefix, err := netip.ParsePrefix(address.String()); err == nil && prefix.Addr().Is4() {
			return prefix.Addr(), nil
		}
	}
	return netip.Addr{}, fmt.Errorf("%s has no IPv4 address", l.Device)
}

// BootID reads it each time: whether it stays the same in a fork is one of S1's questions.
func (Linux) BootID() string {
	text, _ := os.ReadFile("/proc/sys/kernel/random/boot_id")
	return strings.TrimSpace(string(text))
}

// SetHostname sets the kernel's host name.
func (Linux) SetHostname(name string) error { return unix.Sethostname([]byte(name)) }

// NFT gives nft the script on its standard input.
func (l Linux) NFT(ctx context.Context, script string) error {
	command := exec.CommandContext(ctx, l.Nft[0], append(l.Nft[1:len(l.Nft):len(l.Nft)], "-f", "-")...)
	command.Stdin = strings.NewReader(script)
	var said bytes.Buffer
	command.Stderr = &said
	if err := command.Run(); err != nil {
		text := strings.TrimSpace(said.String())
		if len(text) > 500 {
			text = text[:500] + "…"
		}
		return fmt.Errorf("nft: %w: %s", err, text)
	}
	return nil
}

// Mounted compares the mounts' paths. A path's device would not tell a bind mount on the same file system.
func (Linux) Mounted(path string) bool {
	text, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return false
	}
	if real, err := filepath.EvalSymlinks(path); err == nil {
		path = real
	}
	escape := strings.NewReplacer(`\`, `\134`, " ", `\040`, "\t", `\011`, "\n", `\012`)
	for line := range strings.Lines(string(text)) {
		if words := strings.Fields(line); len(words) > 4 && words[4] == escape.Replace(path) {
			return true
		}
	}
	return false
}

// MountEmpty mounts a tmpfs, or the directory backing, over path.
func (Linux) MountEmpty(path, backing string, size int64) error {
	if backing != "" {
		return unix.Mount(backing, path, "", unix.MS_BIND, "")
	}
	options := "mode=0777"
	if size > 0 {
		options += fmt.Sprintf(",size=%d", size)
	}
	return unix.Mount("tmpfs", path, "tmpfs", unix.MS_NOSUID|unix.MS_NODEV, options)
}

// Bind mounts from over path. The pod's processes are in another mount namespace than the agent: they are given a mount
// when it is put in place, and nothing of what is changed about it later. So it is only to be read before that.
func (Linux) Bind(from, path string, readOnly bool) error {
	mount, err := unix.OpenTree(unix.AT_FDCWD, from, unix.OPEN_TREE_CLONE|unix.OPEN_TREE_CLOEXEC)
	if err != nil {
		return &os.PathError{Op: "open_tree", Path: from, Err: err}
	}
	defer func() { _ = unix.Close(mount) }()
	if readOnly {
		if err := unix.MountSetattr(mount, "", unix.AT_EMPTY_PATH, &unix.MountAttr{Attr_set: unix.MOUNT_ATTR_RDONLY}); err != nil {
			return &os.PathError{Op: "mount_setattr", Path: path, Err: err}
		}
	}
	if err := unix.MoveMount(mount, "", unix.AT_FDCWD, path, unix.MOVE_MOUNT_F_EMPTY_PATH); err != nil {
		return &os.PathError{Op: "move_mount", Path: path, Err: err}
	}
	return nil
}

// Sync writes back the root file system alone.
func (Linux) Sync() error {
	root, err := os.Open("/")
	if err != nil {
		return err
	}
	defer root.Close()
	return unix.Syncfs(int(root.Fd()))
}

// Disk is the use of the root file system.
func (Linux) Disk() (DiskUse, error) {
	var s unix.Statfs_t
	if err := unix.Statfs("/", &s); err != nil {
		return DiskUse{}, err
	}
	block := uint64(s.Bsize)
	return DiskUse{Capacity: s.Blocks * block, Used: (s.Blocks - s.Bfree) * block, InodesUsed: s.Files - s.Ffree}, nil
}

// Shell runs the command in a process group of its own, so that what it started ends with it when the
// time is up.
func (Linux) Shell(ctx context.Context, command string, env []string) ([]byte, int, error) {
	run := exec.CommandContext(ctx, "/bin/sh", "-c", command)
	run.Dir, run.Env = "/", env
	run.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	run.Cancel = func() error { return syscall.Kill(-run.Process.Pid, syscall.SIGKILL) }
	// What it leaves running in the background may hold the output open.
	run.WaitDelay = 500 * time.Millisecond
	output, err := run.CombinedOutput()
	var ended *exec.ExitError
	switch {
	case ctx.Err() != nil:
		return output, -1, ctx.Err()
	case errors.Is(err, exec.ErrWaitDelay):
		return output, run.ProcessState.ExitCode(), nil
	case errors.As(err, &ended) && ended.Exited():
		return output, ended.ExitCode(), nil
	}
	return output, 0, err
}
