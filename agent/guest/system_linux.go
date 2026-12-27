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
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/Manuel-dev01/vxlet/agent/nft"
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

// OpenLowPorts does what container runtimes do in a pod's network. Images run as another user than root and still
// listen on port 80 or 53, and with allowPrivilegeEscalation: false no capability of their file helps them to.
func (Linux) OpenLowPorts() error {
	var failed []error
	for name, value := range map[string]string{"ip_unprivileged_port_start": "0", "ping_group_range": "0 2147483647"} {
		if err := os.WriteFile("/proc/sys/net/ipv4/"+name, []byte(value), 0o644); !errors.Is(err, fs.ErrNotExist) {
			failed = append(failed, err)
		}
	}
	return errors.Join(failed...)
}

// SetSysctl writes the value to the setting's file.
func (Linux) SetSysctl(name, value string) error {
	path, err := sysctlPath(name)
	if err != nil {
		return err
	}
	file, err := os.OpenFile(path, os.O_WRONLY, 0)
	if errors.Is(err, fs.ErrNotExist) {
		return errors.New("the machine's kernel does not have it")
	} else if err != nil {
		return err
	}
	_, err = file.WriteString(value)
	return errors.Join(err, file.Close())
}

// mostFlows is what kube-proxy gives a node at least. An entry is about 320 bytes, so a machine with less than
// 512 MiB gets one for each 4 KiB of its memory: full, they take a twelfth of it.
const mostFlows = 128 << 10

// TrackFlows does what kube-proxy does for a node. The kernel gives a machine of 256 MiB 2048 entries, and each
// connection keeps one for two minutes after its end: at 20 a second they run out, and new ones are dropped.
func (Linux) TrackFlows() error {
	var info unix.Sysinfo_t
	if err := unix.Sysinfo(&info); err != nil {
		return err
	}
	want := min(mostFlows, uint64(info.Totalram)*uint64(info.Unit)/4096)
	return errors.Join(raise("/proc/sys/net/netfilter/nf_conntrack_max", want), raise("/proc/sys/net/netfilter/nf_conntrack_buckets", want/4))
}

// PassOn has the kernel forward, which virtax's machines do not do by themselves. A client from outside is not to be
// told of a shorter way to an endpoint, since there is none.
func (l Linux) PassOn(ctx context.Context) error {
	const under = "/proc/sys/net/ipv4/"
	devices, err := filepath.Glob(under + "conf/*/send_redirects") // "all" and "default" are among them
	for _, name := range devices {
		if write := os.WriteFile(name, []byte("0"), 0o644); !errors.Is(write, fs.ErrNotExist) { // the device can go meanwhile
			err = errors.Join(err, write)
		}
	}
	return errors.Join(err, os.WriteFile(under+"ip_forward", []byte("1"), 0o644), l.NFT(ctx, nft.TryEntries()))
}

// raise sets a number of the kernel's, unless it is as high already. One that is not there is let be.
func raise(name string, to uint64) error {
	text, err := os.ReadFile(name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if is, err := strconv.ParseUint(strings.TrimSpace(string(text)), 10, 64); err != nil || is >= to {
		return err
	}
	return os.WriteFile(name, []byte(strconv.FormatUint(to, 10)), 0o644)
}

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
func (Linux) SubPath(dir, part string, makes bool) (string, error) {
	volume, err := openTree(dir)
	if err != nil {
		return "", err
	}
	defer volume.close()
	fd, err := volume.part(part, makes)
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
func (Linux) Shell(ctx context.Context, command string, env []string) (output []byte, exit int, err error) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		runtime.LockOSThread() // and it is never unlocked, as this thread is the main container's from here on: it ends
		if main := mainProcess(); main != 0 {
			if err = joinProcesses(main); err != nil {
				exit = -1
				return
			}
		}
		output, exit, err = shell(ctx, command, env)
	}()
	<-done
	return output, exit, err
}

// mainProcess is the shim of the main container, for which init has a PID namespace of its own. It is 0 when there is
// none, or when that namespace is the agent's.
func mainProcess() int {
	mine, err := os.Readlink("/proc/self/ns/pid")
	if err != nil {
		return 0
	}
	for _, one := range processes() {
		dir := "/proc/" + strconv.Itoa(one.pid)
		words, _ := os.ReadFile(dir + "/cmdline")
		if args := strings.Split(string(words), "\x00"); len(args) < 2 || filepath.Base(args[0]) != "agent" || args[1] != ShimMain {
			continue
		}
		if theirs, err := os.Readlink(dir + "/ns/pid"); err == nil && theirs != mine {
			return one.pid
		}
	}
	return 0
}

// joinProcesses has what this thread starts run among the processes that a process sees, with its mounts, as Exec does.
// The thread is to be locked.
func joinProcesses(process int) error {
	file, err := os.Open("/proc/" + strconv.Itoa(process) + "/ns/pid")
	if err != nil {
		return err
	}
	defer file.Close()
	if err := JoinMounts(process); err != nil {
		return err
	}
	return unix.Setns(int(file.Fd()), unix.CLONE_NEWPID)
}

func shell(ctx context.Context, command string, env []string) ([]byte, int, error) {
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
