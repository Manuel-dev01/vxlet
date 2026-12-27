package guest

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
)

// mounts is what the agent has mounted in a container's root in this boot. A mount that could not be written down any
// more is made once more, on top of itself, which changes nothing.
type mounts struct {
	Boot string `json:"boot"`
	// Seen is the mount namespace that they were made in. Init can give each agent another one.
	Seen string   `json:"seen"`
	Made []string `json:"made"`
	path string
}

func readMounts(name, boot string, root *tree) *mounts {
	m := &mounts{path: ContainerDir(name) + "/mounts.json"}
	seen, _ := os.Readlink("/proc/self/ns/mnt")
	if text, err := os.ReadFile(m.path); err != nil || json.Unmarshal(text, m) != nil || m.Boot != boot {
		m.Made = nil
	} else if m.Seen != seen && !root.hasMount("/proc") {
		m.Made = nil // the first of them did not come along, so none did
	}
	m.Boot, m.Seen = boot, seen
	return m
}

func (m *mounts) once(what string, mount func() error) error {
	if slices.Contains(m.Made, what) {
		return nil
	}
	if err := mount(); err != nil {
		return fmt.Errorf("%s: %w", what, err)
	}
	m.Made = append(m.Made, what)
	text, err := json.Marshal(m)
	if err != nil {
		return err
	}
	return put(m.path, text, 0o600)
}

// PrepareContainer mounts in a container's root what every container has, then its volumes, and makes its working
// directory. Whatever links the image has, nothing is made or mounted outside of the root.
func (l Linux) PrepareContainer(container agentv1.ConfigContainer) error {
	at := agentv1.ContainerRoot(container.Name)
	if !l.Mounted(at) {
		return errors.New("its disk is not mounted")
	}
	root, err := openTree(at)
	if err != nil {
		return err
	}
	defer root.close()
	made := readMounts(container.Name, l.BootID(), root)

	for _, dir := range []string{"/proc", "/sys", "/dev"} {
		// What is mounted in it here must not appear in the machine, so it only follows.
		if err := made.once("the machine's "+dir, func() error {
			attr := unix.MountAttr{Propagation: unix.MS_SLAVE}
			if dir == "/sys" && container.ReadOnlyRoot {
				attr.Attr_set = unix.MOUNT_ATTR_RDONLY
			}
			return root.mount(dir, dir, unix.AT_RECURSIVE, attr)
		}); err != nil {
			return err
		}
	}
	// A runtime such as Java's reads there what it may use. Not every kernel has the place for it.
	if l.Mounted(cgroupDir) && !l.Mounted("/sys/fs/cgroup") {
		if err := unix.Access("/sys/fs/cgroup", unix.F_OK); err == nil {
			_ = made.once("the cgroups", func() error {
				return root.mount(cgroupDir, "/sys/fs/cgroup", 0, unix.MountAttr{Attr_set: unix.MOUNT_ATTR_RDONLY})
			})
		}
	}
	for _, name := range sharedNames {
		if err := made.once("the pod's "+name, func() error {
			return root.mount(namesDir+"/"+name, "/etc/"+name, 0, unix.MountAttr{Propagation: unix.MS_PRIVATE})
		}); err != nil {
			return err
		}
	}
	for _, bind := range container.Binds {
		if err := made.once("the volume at "+bind.Path, func() error { return l.mountVolume(root, bind) }); err != nil {
			return err
		}
	}
	if container.TerminationLog != "" {
		if err := made.once("the termination log", func() error {
			return root.mount(ContainerWord(container.Name), container.TerminationLog, 0, unix.MountAttr{Propagation: unix.MS_PRIVATE})
		}); err != nil {
			return err
		}
	}
	if container.Workdir != "" {
		dir, err := root.reach(container.Workdir, true, 0o755)
		if err != nil {
			return fmt.Errorf("the working directory: %w", err)
		}
		unix.Close(dir)
	}
	if container.ReadOnlyRoot {
		// This mount alone: what is mounted in it is another one. It is there already, so this is for the agent's own
		// view of the mounts, which the container has too. It is done for each run, since the next agent can have another.
		if err := unix.MountSetattr(root.fd, "", unix.AT_EMPTY_PATH, &unix.MountAttr{Attr_set: unix.MOUNT_ATTR_RDONLY}); err != nil {
			return fmt.Errorf("its root file system could not be made read-only: %w", err)
		}
	}
	return nil
}

// mountVolume mounts a volume, or a part of it. A link in the volume does not lead out of the volume either.
func (l Linux) mountVolume(root *tree, bind agentv1.ConfigBind) error {
	if bind.Disk && !l.Mounted(bind.From) {
		return errors.New("its disk is not mounted")
	}
	attr := unix.MountAttr{Propagation: unix.MS_PRIVATE}
	if bind.ReadOnly {
		attr.Attr_set = unix.MOUNT_ATTR_RDONLY
	}
	if _, err := os.Stat(bind.From); errors.Is(err, fs.ErrNotExist) {
		if err := errors.Join(os.MkdirAll(bind.From, 0o777), os.Chmod(bind.From, 0o777)); err != nil {
			return err
		}
	}
	volume, err := openTree(bind.From)
	if err != nil {
		return err
	}
	defer volume.close()
	from, err := volume.part(bind.SubPath, !bind.Image)
	if err != nil {
		return err
	}
	defer unix.Close(from)
	return root.mountFrom(from, "", bind.Path, 0, attr)
}

// tree is a directory that paths are resolved in as if it were the root: neither a link nor ".." leads out of it.
type tree struct{ fd int }

func openTree(path string) (*tree, error) {
	fd, err := unix.Open(path, unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, &fs.PathError{Op: "open", Path: path, Err: err}
	}
	return &tree{fd}, nil
}

func (t *tree) close() { _ = unix.Close(t.fd) }

func (t *tree) open(name string, flags uint64) (int, error) {
	how := unix.OpenHow{Flags: flags | unix.O_CLOEXEC, Resolve: unix.RESOLVE_IN_ROOT | unix.RESOLVE_NO_MAGICLINKS}
	for tries := 0; ; tries++ {
		fd, err := unix.Openat2(t.fd, name, &how)
		// EAGAIN is a rename or a mount somewhere in the machine meanwhile.
		if errors.Is(err, unix.EINTR) || errors.Is(err, unix.EAGAIN) && tries < 100 {
			continue
		}
		if err != nil {
			return -1, &fs.PathError{Op: "open", Path: name, Err: err}
		}
		return fd, nil
	}
}

// hasMount says whether something is mounted at a place in the tree.
func (t *tree) hasMount(name string) bool {
	fd, err := t.open(name, unix.O_PATH)
	if err != nil {
		return false
	}
	defer unix.Close(fd)
	var what unix.Statx_t
	return unix.Statx(fd, "", unix.AT_EMPTY_PATH, unix.STATX_TYPE, &what) == nil && what.Attributes&unix.STATX_ATTR_MOUNT_ROOT != 0
}

// reach opens the file or directory with a name, whichever it is. When nothing is there it makes a directory, or an
// empty file, and the directories that lead to it.
func (t *tree) reach(name string, directory bool, mode uint32) (fd int, err error) {
	return t.reachBy(path.Clean("/"+name), directory, mode, 0)
}

// part opens a part of a volume. When nothing is there it makes a directory, or fails if it is not to make one.
func (t *tree) part(name string, makes bool) (int, error) {
	if makes {
		return t.reach(name, true, 0o777)
	}
	fd, err := t.open(path.Clean("/"+name), unix.O_PATH)
	if errors.Is(err, fs.ErrNotExist) {
		err = fmt.Errorf("the subPath %q is not in the image", name)
	}
	return fd, err
}

func (t *tree) reachBy(name string, directory bool, mode uint32, links int) (int, error) {
	fd, err := t.open(name, unix.O_PATH)
	if !errors.Is(err, fs.ErrNotExist) {
		return fd, err
	}
	if links > 40 { // as many as the kernel follows
		return -1, &fs.PathError{Op: "open", Path: name, Err: unix.ELOOP}
	}
	parent, err := t.reachBy(path.Dir(name), true, 0o755, links)
	if err != nil {
		return -1, err
	}
	defer unix.Close(parent)
	base := path.Base(name)
	// A link to what is not there: that is made, and not something in the place of the link.
	target := make([]byte, unix.PathMax)
	if n, err := unix.Readlinkat(parent, base, target); err == nil {
		to := string(target[:n])
		if !path.IsAbs(to) {
			real, err := t.name(parent)
			if err != nil {
				return -1, err
			}
			to = path.Join(real, to)
		}
		return t.reachBy(path.Clean("/"+to), directory, mode, links+1)
	}
	if directory {
		if err = unix.Mkdirat(parent, base, mode); err == nil {
			err = unix.Fchmodat(parent, base, mode, 0) // whatever the umask
		}
	} else {
		var file int
		if file, err = unix.Openat(parent, base, unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, mode); err == nil {
			err = unix.Close(file)
		}
	}
	if err != nil && !errors.Is(err, unix.EEXIST) {
		return -1, &fs.PathError{Op: "make", Path: name, Err: err}
	}
	return t.open(name, unix.O_PATH)
}

// name is the path of an open directory in the tree.
func (t *tree) name(fd int) (string, error) {
	link := func(fd int) (string, error) { return os.Readlink("/proc/self/fd/" + strconv.Itoa(fd)) }
	top, err := link(t.fd)
	if err != nil {
		return "", err
	}
	full, err := link(fd)
	if err != nil {
		return "", err
	}
	inside, err := filepath.Rel(top, full)
	if err != nil || inside == ".." || strings.HasPrefix(inside, "../") {
		return "", fmt.Errorf("%s is not in %s", full, top)
	}
	return "/" + inside, nil
}

// mount mounts the machine's file or directory from at a place in the tree, which is made when nothing is there.
func (t *tree) mount(from, at string, recursive uint, attr unix.MountAttr) error {
	return t.mountFrom(unix.AT_FDCWD, from, at, recursive, attr)
}

func (t *tree) mountFrom(dir int, from, at string, recursive uint, attr unix.MountAttr) error {
	// A copy of the mount gets all it is to have while nobody can see it, and then goes to its place at once.
	copied, err := unix.OpenTree(dir, from, unix.OPEN_TREE_CLONE|unix.OPEN_TREE_CLOEXEC|unix.AT_EMPTY_PATH|recursive)
	if err != nil {
		return fmt.Errorf("open_tree: %w", err)
	}
	defer unix.Close(copied)
	var what unix.Stat_t
	if err := unix.Fstat(copied, &what); err != nil {
		return err
	}
	if err := unix.MountSetattr(copied, "", unix.AT_EMPTY_PATH|recursive, &attr); err != nil {
		return fmt.Errorf("mount_setattr: %w", err)
	}
	directory, mode := what.Mode&unix.S_IFMT == unix.S_IFDIR, uint32(0o644)
	if directory {
		mode = 0o755
	}
	place, err := t.reach(at, directory, mode)
	if err != nil {
		return err
	}
	defer unix.Close(place)
	if err := unix.MoveMount(copied, "", place, "", unix.MOVE_MOUNT_F_EMPTY_PATH|unix.MOVE_MOUNT_T_EMPTY_PATH); err != nil {
		return fmt.Errorf("move_mount: %w", err)
	}
	return nil
}

// CloseRoot gives this thread its own view of the machine's mounts, in which only /dev, /proc, the volumes and what is
// named can be written to. The thread is to be locked and to go on as the main command.
func CloseRoot(writable []string) error {
	const mounts = "/proc/thread-self/mountinfo" // self is the process's first thread
	if err := unix.Unshare(unix.CLONE_NEWNS); err != nil {
		return fmt.Errorf("unshare: %w", err)
	}
	// What the machine mounts later comes in here, and nothing goes out.
	if err := unix.Mount("", "/", "", unix.MS_REC|unix.MS_SLAVE, ""); err != nil {
		return fmt.Errorf("the mounts could not be parted from the machine's: %w", err)
	}
	for _, at := range append([]string{RunDir}, writable...) {
		if mountedIn(mounts, at) {
			continue
		}
		// On a mount of its own, it does not follow the one that it is in.
		if err := unix.Mount(at, at, "", unix.MS_BIND|unix.MS_REC, ""); err != nil {
			return fmt.Errorf("%s: %w", at, err)
		}
	}
	readOnly := &unix.MountAttr{Attr_set: unix.MOUNT_ATTR_RDONLY}
	// These two are init's, in memory, and the image's own otherwise. A volume there is another kind of mount, or named.
	for _, at := range []string{"/tmp", "/run"} {
		var on unix.Statfs_t
		if slices.Contains(writable, at) || !mountedIn(mounts, at) || unix.Statfs(at, &on) != nil || on.Type != unix.TMPFS_MAGIC {
			continue
		}
		if err := unix.MountSetattr(unix.AT_FDCWD, at, 0, readOnly); err != nil {
			return fmt.Errorf("%s could not be made read-only: %w", at, err)
		}
	}
	if mountedIn(mounts, "/sys") {
		if err := unix.MountSetattr(unix.AT_FDCWD, "/sys", unix.AT_RECURSIVE, readOnly); err != nil {
			return fmt.Errorf("/sys could not be made read-only: %w", err)
		}
	}
	if err := unix.MountSetattr(unix.AT_FDCWD, "/", 0, readOnly); err != nil {
		return fmt.Errorf("the root file system could not be made read-only: %w", err)
	}
	return nil
}

// JoinMounts gives this thread the mounts that a process sees. The thread is to be locked.
func JoinMounts(process int) error {
	path := "/proc/" + strconv.Itoa(process) + "/ns/mnt"
	theirs, err := os.Readlink(path)
	if err != nil {
		return err
	}
	if ours, err := os.Readlink("/proc/thread-self/ns/mnt"); err != nil || ours == theirs {
		return err
	}
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	// The threads of a program share their root and directory, and the kernel changes no namespace under several.
	if err := unix.Unshare(unix.CLONE_FS); err != nil {
		return err
	}
	return unix.Setns(int(file.Fd()), unix.CLONE_NEWNS)
}
