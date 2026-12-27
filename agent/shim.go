//go:build linux

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/Manuel-dev01/vxlet/agent/guest"
	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
)

const (
	shimWait = 5 * time.Second
	// partingHold is how long the machine is held for a command that was told to end. Somebody waits for it.
	partingHold = time.Second
	// lookForEnd is how often a shim that waits looks whether the pod ends.
	lookForEnd = 250 * time.Millisecond
	// leftWait is how long the command waits for what is left of its run before, in which the controller can start the
	// machine anew instead. It starts then all the same.
	leftWait = 30 * time.Second
	// maxMessage is the most of a last word that is kept.
	maxMessage = 4 << 10
)

// root is where the agent's files are, for the tests.
var root = ""

// shim runs the pod's main command as its child, passes signals on to it, and gives what to exit with. When
// the pod is not ready in time the command starts all the same.
//
// Init stops the machine when the shim ends, and what was known of the command goes with it. So the shim does
// not end while the command is not to be started again: hold is "ended" for a pod that is never restarted, and
// "succeeded" for one that is only restarted on a failure. The controller stops the machine.
//
// The command starts again in the same machine, as the kubelet starts a container again: with none of its processes left,
// and with /tmp and /run as before its first run. See guest.Fresh.
//
// messages is the file that the command can leave a last word in, for the pod's status. dir is where it runs. A managed
// command is one that init does not give its user to: the shim runs as root, and gives the command what Config.Main says.
func shim(args []string) int {
	hold, messages, dir, managed := "", "", "", false
	for len(args) > 0 {
		if value, is := strings.CutPrefix(args[0], "--hold="); is {
			hold = value
		} else if value, is := strings.CutPrefix(args[0], "--message="); is {
			messages = value
		} else if value, is := strings.CutPrefix(args[0], "--cwd="); is {
			dir = value
		} else if args[0] == "--managed" {
			managed = true
		} else {
			break
		}
		args = args[1:]
	}
	if len(args) > 0 && args[0] == "--" {
		args = args[1:]
	}
	if len(args) == 0 || hold != "" && hold != "ended" && hold != "succeeded" {
		fmt.Fprintln(os.Stderr, "usage: agent exec [--hold=ended|succeeded] [--message=FILE] [--cwd=DIR] [--managed] -- COMMAND ARGS...")
		return 2
	}
	signals := make(chan os.Signal, 16)
	signal.Notify(signals)
	boot := guest.Linux{}.BootID()
	if by := awaitPod(boot, managed, signals); by != 0 {
		return 128 + by
	}
	runs := guest.ReadRuns(root, boot)
	if by := rest(runs.Wait(time.Now()), boot, signals); by != 0 {
		return 128 + by
	}
	if by := freshen(&runs, boot, signals); by != 0 {
		return 128 + by
	}
	if guest.Ending(root, boot) {
		// The controller ended the pod's containers, and none is to start again. The machine goes on.
		runs.Held = true
		keep(&runs)
		return holdOn(signals, 0, false)
	}

	// The kernel ends the child with the thread that started it (Pdeathsig), so that thread has to stay.
	runtime.LockOSThread()
	if messages != "" {
		if file, err := openWord(messages, unix.O_WRONLY); err == nil { // that of the run before
			_ = file.Truncate(0)
			file.Close()
		}
	}
	runs.Held = false
	runs.Begin(time.Now())
	err := errors.Join(putHostname(), putAddress(args))
	var command *exec.Cmd
	drain := func() {}
	if err == nil && managed {
		command, drain, err = startManaged(args, dir)
	} else if err == nil {
		command, err = start(args, dir)
	}
	keep(&runs)
	told := false
	var code, by int32
	message := ""
	if err != nil {
		drain()
		code, message = refused(err), err.Error()
		fmt.Fprintln(os.Stderr, "vxlet-agent:", err)
	} else {
		ended := make(chan struct{})
		go func() {
			_ = command.Wait()
			close(ended)
		}()
		for running := true; running; {
			select {
			case <-ended:
				running = false
			case got := <-signals:
				if passes(got) {
					told = true
					_ = command.Process.Signal(got)
				}
			}
		}
		code, by = how(command.ProcessState)
		message = lastWord(messages)
	}
	at := time.Now()
	if runs.InPlace {
		if err := guest.EndLeft(root, boot); err != nil {
			runs.Left = err.Error()
		}
	}
	drain()
	runs.End(at, code, by, message)
	again := hold != "ended" && guest.Again(root, boot, "", runs.Last[len(runs.Last)-1])
	runs.Held = hold == "ended" || hold == "succeeded" && code == 0 && !again || guest.Ending(root, boot)
	if !keep(&runs) || !runs.Held {
		if code == 0 && again {
			return 1 // init starts it again only after a failure
		}
		return int(code) // nobody would know what it is held for
	}
	return holdOn(signals, int(code), told)
}

// freshen makes the machine as it was before the command's first run, and notes whether that is so. The command starts
// all the same when it is not, since it would have before; the controller goes by the note when it is to start the
// container again. It gives the number of the signal that ended a wait, if one did.
func freshen(runs *guest.Runs, boot string, signals <-chan os.Signal) (by int) {
	was := runs.InPlace
	for late := time.Now().Add(leftWait); ; {
		err := guest.Fresh(root, boot, *runs)
		runs.InPlace = err == nil
		if err == nil || !was || runs.Total == 0 || time.Now().After(late) || guest.Ending(root, boot) {
			runs.Left = ""
			return 0
		}
		if by := rest(time.Second, boot, signals); by != 0 {
			return by
		}
	}
}

// holdOn holds the machine until it is stopped, and for a moment only when it is being stopped already.
func holdOn(signals <-chan os.Signal, code int, told bool) int {
	// The log gets a last line without a newline only once nobody can write to it any more.
	letGo()
	var late <-chan time.Time
	if told {
		late = time.After(partingHold)
	}
	for {
		select {
		case <-late:
			return code
		case got := <-signals:
			if stops(got) {
				return code
			}
		}
	}
}

// putHostname gives the command the pod's hostname in HOSTNAME, as a container runtime does, or the pod's own value
// of it. Init has put the machine's name there. It is asked for at each start, since a fork has another one by then.
func putHostname() error {
	hostname, own := os.LookupEnv(agentv1.OwnHostname)
	if !own {
		var err error
		if hostname, err = os.Hostname(); err != nil {
			return err
		}
	}
	return errors.Join(os.Unsetenv(agentv1.OwnHostname), os.Setenv("HOSTNAME", hostname))
}

// podAddress is the machine's address. It is a variable for the tests.
var podAddress = func() (string, error) {
	address, err := guest.Linux{Device: device}.Address()
	return address.String(), err
}

// putAddress puts the pod's address where the variables and the command name it.
func putAddress(args []string) error {
	names := func(text string) bool { return strings.Contains(text, agentv1.PodIPHere) }
	environ := os.Environ()
	if !slices.ContainsFunc(environ, names) && !slices.ContainsFunc(args, names) {
		return nil
	}
	address, err := podAddress()
	if err != nil {
		return fmt.Errorf("the pod's address, which the command is to be told: %w", err)
	}
	for i := range args {
		args[i] = strings.ReplaceAll(args[i], agentv1.PodIPHere, address)
	}
	for _, one := range environ {
		if name, value, _ := strings.Cut(one, "="); names(value) {
			err = errors.Join(err, os.Setenv(name, strings.ReplaceAll(value, agentv1.PodIPHere, address)))
		}
	}
	return err
}

// openWord opens a command's file for its last word. The shim is root and the command need not be, so this follows no
// link that somebody else made, and opens nothing that has another name too.
func openWord(name string, flags uint64) (*os.File, error) {
	dir, err := ownLinks(filepath.Dir(name))
	if err != nil {
		return nil, err
	}
	fd, err := unix.Openat2(unix.AT_FDCWD, filepath.Join(dir, filepath.Base(name)), &unix.OpenHow{
		Flags: flags | unix.O_CLOEXEC | unix.O_NONBLOCK, Resolve: unix.RESOLVE_NO_SYMLINKS,
	})
	if err != nil {
		return nil, &fs.PathError{Op: "open", Path: name, Err: err}
	}
	file := os.NewFile(uintptr(fd), name)
	var what unix.Stat_t
	if err := unix.Fstat(fd, &what); err != nil || what.Mode&unix.S_IFMT != unix.S_IFREG || what.Nlink != 1 {
		file.Close()
		return nil, errors.Join(err, fmt.Errorf("%s is not a file of its own", name))
	}
	return file, nil
}

// ownLinks gives a directory's path without links. Only those of root and of this process's user are followed, such as
// an image's /var/run.
func ownLinks(dir string) (string, error) {
	at, rest := "/", strings.Split(dir, "/")
	for links := 0; len(rest) > 0; {
		part := rest[0]
		rest = rest[1:]
		next := filepath.Join(at, part)
		var what unix.Stat_t
		if err := unix.Lstat(next, &what); err != nil {
			return "", &fs.PathError{Op: "lstat", Path: next, Err: err}
		}
		if what.Mode&unix.S_IFMT != unix.S_IFLNK {
			at = next
			continue
		}
		if links++; links > 40 || what.Uid != 0 && int(what.Uid) != os.Geteuid() {
			return "", &fs.PathError{Op: "follow", Path: next, Err: unix.ELOOP}
		}
		to, err := os.Readlink(next)
		if err != nil {
			return "", err
		}
		if filepath.IsAbs(to) {
			at = "/"
		}
		rest = append(strings.Split(to, "/"), rest...)
	}
	return at, nil
}

// lastWord is what the command left in its file, or its end when that is long, as in the kubelet.
func lastWord(path string) string {
	file, err := openWord(path, unix.O_RDONLY)
	if err != nil {
		return ""
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return ""
	}
	text, _ := io.ReadAll(io.NewSectionReader(file, max(0, info.Size()-maxMessage), maxMessage))
	return strings.ToValidUTF8(string(text), "?")
}

// awaitPod waits until the pod has its DNS, its Services and its volumes. Only volumes are waited for without end.
// It gives the number of the signal that ended the wait, if one did.
func awaitPod(boot string, managed bool, signals <-chan os.Signal) (by int) {
	ready := false
	// Without a word of the agent the command starts all the same, but not in a pod whose other containers can have to
	// come first, and not when only the agent can say as whom it is to run.
	mustWait := func() bool {
		_, known := guest.ReadMain(root, boot)
		return managed && !known || guest.Held(root, boot) || guest.AwaitsContainers(root, boot)
	}
	for first := true; !ready && (first || mustWait()); first = false {
		ctx, cancel := context.WithTimeout(context.Background(), shimWait)
		over := make(chan bool, 1)
		go func() { over <- guest.WaitReady(ctx, root, boot) }()
		for waits := true; waits; {
			select {
			case ready = <-over:
				waits = false
			case got := <-signals:
				if stops(got) {
					cancel()
					return number(got)
				}
			}
		}
		cancel()
		if guest.Ending(root, boot) {
			return 0
		}
	}
	if !ready {
		fmt.Fprintf(os.Stderr, "vxlet-agent: the pod's DNS and Services were not there after %v; starting anyway\n", shimWait)
	}
	return 0
}

// rest waits before the command is started again, unless the pod ends. It gives the number of the signal that ended the
// wait, if one did.
func rest(wait time.Duration, boot string, signals <-chan os.Signal) (by int) {
	if wait <= 0 {
		return 0
	}
	over := time.NewTimer(wait)
	defer over.Stop()
	look := time.NewTicker(lookForEnd)
	defer look.Stop()
	for {
		select {
		case <-over.C:
			return 0
		case <-look.C:
			if guest.Ending(root, boot) {
				return 0
			}
		case got := <-signals:
			if stops(got) {
				return number(got)
			}
		}
	}
}

// stops says whether a signal ends a wait. Any that is for the command does, since an image can choose what stops it:
// Apache's has WINCH. On a terminal that one only says that the window has another size.
func stops(got os.Signal) bool {
	return passes(got) && (got != unix.SIGWINCH || !onTerminal())
}

func number(got os.Signal) int {
	if of, ok := got.(syscall.Signal); ok {
		return int(of)
	}
	return 0
}

func onTerminal() bool {
	_, err := unix.IoctlGetTermios(0, unix.TCGETS)
	return err == nil
}

func start(args []string, dir string) (*exec.Cmd, error) {
	if dir != "" {
		if err := os.Chdir(dir); err != nil {
			return nil, err
		}
	}
	path, err := exec.LookPath(args[0])
	if err != nil {
		return nil, err
	}
	command := &exec.Cmd{
		Path: path, Args: args, Env: os.Environ(), Stdin: os.Stdin, Stdout: os.Stdout, Stderr: os.Stderr,
		SysProcAttr: ofTheCommand(),
	}
	return command, command.Start()
}

// ofTheCommand has the main command end with the shim. In a group of its own, a script's `kill 0` does not reach the
// shim. On a terminal only the group in front may read, so there it stays in the shim's.
func ofTheCommand() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL, Setpgid: !onTerminal()}
}

// letGo closes the outputs. It is a variable for the tests, which need theirs.
var letGo = func() {
	if file, err := os.OpenFile(os.DevNull, os.O_WRONLY, 0); err == nil {
		_ = unix.Dup2(int(file.Fd()), 1)
		_ = unix.Dup2(int(file.Fd()), 2)
		_ = file.Close()
	}
}

func keep(runs *guest.Runs) bool {
	err := runs.Keep(root)
	if err != nil {
		fmt.Fprintln(os.Stderr, "vxlet-agent: how the command ends cannot be kept:", err)
	}
	return err == nil
}

// passes says whether a signal is for the command. The others come from the kernel or the Go runtime, about
// the shim itself.
func passes(got os.Signal) bool {
	switch got {
	case unix.SIGCHLD, unix.SIGURG, unix.SIGPIPE:
		return false
	}
	return true
}

// how says how a process ended: its code, and the signal that ended it.
func how(state *os.ProcessState) (code, by int32) {
	if status, ok := state.Sys().(syscall.WaitStatus); ok && status.Signaled() {
		return 128 + int32(status.Signal()), int32(status.Signal())
	}
	return int32(state.ExitCode()), 0
}

// refused is a shell's code for a command that cannot be started: 127 when it is not there, or else 126.
func refused(err error) int32 {
	var no refusal
	if errors.As(err, &no) {
		return no.code
	}
	if errors.Is(err, exec.ErrNotFound) || errors.Is(err, fs.ErrNotExist) {
		return 127
	}
	return 126
}
