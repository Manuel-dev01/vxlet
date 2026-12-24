//go:build linux

package main

import (
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strings"
	"syscall"
	"unsafe"

	"golang.org/x/sys/unix"

	"github.com/Manuel-dev01/vxlet/agent/guest"
	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
)

// enter runs a command in a container: see agentv1.CommandEnter. In the main one, and when the agent has started it, the
// command takes the place of this process, and it returns only when that cannot be. Otherwise it asks the agent.
func enter(args []string) int {
	if len(args) == 1 && args[0] == optionPorter { // door.go
		return porter()
	}
	name, dir := "", ""
	here := len(args) > 0 && args[0] == optionHere // door.go
	if here {
		args = args[1:]
	}
	given := args
	for len(args) > 0 {
		if value, is := strings.CutPrefix(args[0], "--container="); is {
			name = value
		} else if value, is := strings.CutPrefix(args[0], "--cwd="); is {
			dir = value
		} else {
			break
		}
		args = args[1:]
	}
	if len(args) > 0 && args[0] == "--" {
		args = args[1:]
	}
	if len(args) == 0 || !guest.ContainerName(name) {
		fmt.Fprintln(os.Stderr, "usage: agent enter --container=NAME [--cwd=DIR] -- COMMAND ARGS...")
		return 2
	}
	code := 0
	err := func() error {
		if main, known := guest.ReadMain(root, guest.Linux{}.BootID()); known && name == main.Container.Name {
			return enterMain(main.Container, args, dir)
		}
		config, err := guest.ReadContainer(root, name)
		if errors.Is(err, fs.ErrNotExist) || err == nil && !guest.ContainerRuns(name) {
			return errors.New("the container " + name + " does not run") // and not 127: the command is not what is missing
		} else if err != nil {
			return err
		}
		if !here {
			code, err = askAgent(given)
			return err
		}
		if dir == "" {
			dir = config.Workdir
		}
		command, err := guest.Command(name)
		if err != nil {
			return errors.New("the container " + name + " does not run")
		}
		runtime.LockOSThread()
		if err := guest.JoinMounts(command); err != nil {
			return fmt.Errorf("the container's mounts: %w", err)
		}
		return become(person{config: config, root: agentv1.ContainerRoot(name), given: givenByExec(), withShim: true}, args, dir)
	}()
	if err == nil {
		return code
	}
	fmt.Fprintln(os.Stderr, "vxlet-agent:", err)
	return int(refused(err))
}

// enterMain runs a command as one of the main container's. Init has given it that one's variables.
func enterMain(main agentv1.ConfigContainer, args []string, dir string) error {
	command, err := guest.Command("")
	if err != nil {
		return errors.New("the main container does not run")
	}
	if dir == "" {
		dir = main.Workdir
	}
	if dir == "" {
		if dir, err = os.Getwd(); err != nil { // that of the machine, as Exec has it
			return err
		}
	}
	runtime.LockOSThread()
	if err := guest.JoinMounts(command); err != nil {
		return fmt.Errorf("the main container's mounts: %w", err)
	}
	return become(person{config: main}, args, dir)
}

// givenByExec gives the variables that Exec was given for this command. Init adds those of the machine, which are the
// main container's and can be secret, so they are left out.
func givenByExec() (given []string) {
	machine := guest.MainEnvironment()
	for _, one := range os.Environ() {
		if len(machine) > 0 && !slices.Contains(machine, one) || strings.HasPrefix(one, "TERM=") {
			given = append(given, one)
		}
	}
	return given
}

// person is what a process of a container has to be.
type person struct {
	config agentv1.ConfigContainer
	root   string   // the container's root directory, or nothing for the main one, which has the machine's
	given  []string // variables besides its own, which come before these
	// withShim has the kernel end it with its shim, or its porter.
	withShim bool
}

// become makes this process one of a container's and runs a command in its place. It returns only with an error.
func become(as person, command []string, dir string) error {
	// Much of what follows is a thread's own. The program that is run at the end goes on with this thread's.
	runtime.LockOSThread()
	unix.Umask(0o022)
	environment, err := secrets(as.config)
	if err != nil {
		return err
	}
	// The limits go for the container, so this program itself comes in as late as it can. Without cgroups there are none.
	procs, err := guest.ContainerProcs(as.config.Name)
	if err != nil {
		procs = nil
	}
	left, err := guest.Capabilities(as.config.DropCapabilities, as.config.KeepCapabilities)
	if err != nil {
		return err
	}
	if as.root != "" {
		if err := unix.Chroot(as.root); err != nil {
			return fmt.Errorf("chroot: %w", err)
		}
		if err := unix.Chdir("/"); err != nil {
			return err
		}
	}
	passwd, err1 := os.ReadFile("/etc/passwd")
	group, err2 := os.ReadFile("/etc/group")
	for _, err := range []error{err1, err2} {
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	}
	user, err := guest.FindUser(string(passwd), string(group), as.config.User, as.config.Groups)
	if err != nil {
		return err
	}
	if err := setEnvironment(as, environment, user.Home); err != nil {
		return err
	}
	if err := putAddress(command); err != nil {
		return err
	}
	if dir == "" {
		dir = "/"
	}
	if err := os.Chdir(dir); err != nil {
		return fmt.Errorf("the working directory: %w", err)
	}
	giveOutputs(user.UID)
	if procs != nil {
		if _, err := procs.WriteString("0"); err != nil {
			fmt.Fprintln(os.Stderr, "vxlet-agent: the container's limits do not go for this process:", err)
		}
		procs.Close()
	}
	if err := turnInto(user, left, as.config.NoNewPrivileges); err != nil {
		return err
	}
	if as.withShim {
		// Another user makes the kernel forget it.
		if err := unix.Prctl(unix.PR_SET_PDEATHSIG, uintptr(unix.SIGKILL), 0, 0, 0); err != nil {
			return err
		}
	}
	path, err := exec.LookPath(command[0])
	if err != nil {
		return err
	}
	if err := syscall.Exec(path, command, os.Environ()); err != nil {
		return &fs.PathError{Op: "exec", Path: path, Err: err}
	}
	return nil
}

// secrets reads the values of a container's secret variables.
func secrets(of agentv1.ConfigContainer) (map[string]string, error) {
	values := map[string]string{}
	for name, file := range of.SecretEnv {
		value, err := os.ReadFile(root + file)
		if err != nil {
			return nil, fmt.Errorf("the value of the variable %s: %w", name, err)
		}
		values[name] = string(value)
	}
	return values, nil
}

// setEnvironment replaces this process's variables with the container's, and adds what every one has.
func setEnvironment(as person, secret map[string]string, home string) error {
	if as.root == "" {
		// Init gave the main command its variables, with the home of root, as whom it runs the shim.
		if now := os.Getenv("HOME"); now == "" || now == "/root" {
			return os.Setenv("HOME", home)
		}
		return nil
	}
	hostname, _ := os.Hostname()
	all := map[string]string{"PATH": guest.Path, "HOME": home, "HOSTNAME": hostname}
	maps.Copy(all, as.config.Env)
	maps.Copy(all, secret)
	for _, one := range as.given {
		name, value, _ := strings.Cut(one, "=")
		if _, has := all[name]; !has {
			all[name] = value
		}
	}
	os.Clearenv()
	for name, value := range all {
		if err := os.Setenv(name, value); err != nil {
			return fmt.Errorf("the variable %q cannot be set: %w", name, err)
		}
	}
	return nil
}

// giveOutputs lets the user open /dev/stdout and the like anew, which goes by who owns the pipe or the terminal.
func giveOutputs(uid int) {
	for fd := range 3 {
		var what unix.Stat_t
		if unix.Fstat(fd, &what) != nil {
			continue
		}
		_, noTerminal := unix.IoctlGetTermios(fd, unix.TCGETS)
		if what.Mode&unix.S_IFMT == unix.S_IFIFO || noTerminal == nil {
			_ = unix.Fchown(fd, uid, -1)
		}
	}
}

// turnInto gives this thread the user and the capabilities. The calls are made for the thread alone, as those of the
// capabilities are: Go's own would do it for all threads, and end the program where these differ.
func turnInto(user guest.User, left uint64, noNew bool) error {
	for capability := range 64 {
		has, err := unix.PrctlRetInt(unix.PR_CAPBSET_READ, uintptr(capability), 0, 0, 0)
		if err != nil {
			break // the kernel has no more
		}
		if has == 1 && left>>capability&1 == 0 {
			if err := unix.Prctl(unix.PR_CAPBSET_DROP, uintptr(capability), 0, 0, 0); err != nil {
				return fmt.Errorf("the capability %d cannot be dropped: %w", capability, err)
			}
		}
	}
	_ = unix.Prctl(unix.PR_CAP_AMBIENT, unix.PR_CAP_AMBIENT_CLEAR_ALL, 0, 0, 0)

	if err := setGroups(user.Groups); err != nil {
		return fmt.Errorf("setgroups: %w", err)
	}
	if _, _, errno := unix.RawSyscall(unix.SYS_SETRESGID, uintptr(user.GID), uintptr(user.GID), uintptr(user.GID)); errno != 0 {
		return fmt.Errorf("setgid: %w", errno)
	}
	if _, _, errno := unix.RawSyscall(unix.SYS_SETRESUID, uintptr(user.UID), uintptr(user.UID), uintptr(user.UID)); errno != 0 {
		return fmt.Errorf("setuid: %w", errno)
	}

	// A user that is not root has lost them with that. For root they are cut to those left, and none is inherited.
	header := unix.CapUserHeader{Version: unix.LINUX_CAPABILITY_VERSION_3}
	var data [2]unix.CapUserData
	if err := unix.Capget(&header, &data[0]); err != nil {
		return fmt.Errorf("capget: %w", err)
	}
	for i := range data {
		data[i].Permitted &= uint32(left >> (32 * i))
		data[i].Effective, data[i].Inheritable = data[i].Permitted, 0
	}
	if err := unix.Capset(&header, &data[0]); err != nil {
		return fmt.Errorf("capset: %w", err)
	}
	if noNew {
		if err := unix.Prctl(unix.PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0); err != nil {
			return fmt.Errorf("no_new_privs: %w", err)
		}
	}
	return nil
}

// setGroups sets the thread's groups. There is always one: the user's own.
func setGroups(groups []int) error {
	ids := make([]uint32, len(groups))
	for i, id := range groups {
		ids[i] = uint32(id)
	}
	if _, _, errno := unix.RawSyscall(unix.SYS_SETGROUPS, uintptr(len(ids)), uintptr(unsafe.Pointer(unsafe.SliceData(ids))), 0); errno != 0 {
		return errno
	}
	return nil
}
