package guest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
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

// BootID reads it each time. A fork has the memory of its source, and so the same one.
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

// groupMask is what the kubelet adds to the mode of a volume's files for fsGroup.
func groupMask(directory bool) fs.FileMode {
	if directory {
		return 0o770 | fs.ModeSetgid
	}
	return 0o660
}

// GiveToGroup goes through the volume from the bottom, so that the top directory is right only when all is.
func (Linux) GiveToGroup(dir string, group int, onMismatch bool) error {
	dir, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return err
	}
	var on unix.Statfs_t
	if err := unix.Statfs(dir, &on); err != nil {
		return err
	}
	if on.Flags&unix.ST_RDONLY != 0 {
		return nil
	}
	info, err := os.Stat(dir)
	if err != nil {
		return err
	}
	if mask := groupMask(true); onMismatch && info.Mode()&mask == mask && int(info.Sys().(*syscall.Stat_t).Gid) == group {
		return nil
	}
	return give(dir, group)
}

func give(path string, group int) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if info.IsDir() {
		entries, err := os.ReadDir(path)
		if err != nil {
			return err
		}
		for _, entry := range entries {
			inside := filepath.Join(path, entry.Name())
			var what unix.Statx_t
			err := unix.Statx(unix.AT_FDCWD, inside, unix.AT_SYMLINK_NOFOLLOW, unix.STATX_TYPE, &what)
			if err == nil && what.Attributes&unix.STATX_ATTR_MOUNT_ROOT != 0 {
				continue // another volume
			}
			if err == nil {
				err = give(inside, group)
			}
			if err != nil && !errors.Is(err, fs.ErrNotExist) {
				return err
			}
		}
	}
	if err := os.Lchown(path, -1, group); err != nil || info.Mode()&fs.ModeSymlink != 0 {
		return err
	}
	return os.Chmod(path, info.Mode()|groupMask(info.IsDir()))
}

// Mounted compares the mounts' paths. A path's device would not tell a bind mount on the same file system.
func (Linux) Mounted(path string) bool { return mountedIn("/proc/self/mountinfo", path) }

func mountedIn(mounts, path string) bool {
	text, err := os.ReadFile(mounts)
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

// Followed goes by the lock that "agent logs --follow" has on the directory.
func (Linux) Followed(dir string) bool {
	open, err := os.Open(dir)
	if err != nil {
		return false
	}
	defer open.Close()
	return errors.Is(unix.Flock(int(open.Fd()), unix.LOCK_EX|unix.LOCK_NB), unix.EWOULDBLOCK)
}

// SubPath gives the path without a link in it. Nothing of the pod runs yet that could put one there afterwards.
func (Linux) SubPath(dir, part string) (string, error) {
	volume, err := openTree(dir)
	if err != nil {
		return "", err
	}
	defer volume.close()
	fd, err := volume.reach(part, true, 0o777)
	if err != nil {
		return "", err
	}
	defer unix.Close(fd)
	name, err := volume.name(fd)
	return filepath.Join(dir, name), err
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
