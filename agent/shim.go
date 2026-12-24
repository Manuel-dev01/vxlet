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
	"runtime"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/Manuel-dev01/vxlet/agent/guest"
)

const (
	shimWait = 5 * time.Second
	// partingHold is how long the machine is held for a command that was told to end. Somebody waits for it.
	partingHold = time.Second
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
// messages is the file that the command can leave a last word in, for the pod's status. dir is where it runs.
func shim(args []string) int {
	hold, messages, dir := "", "", ""
	for len(args) > 0 {
		if value, is := strings.CutPrefix(args[0], "--hold="); is {
			hold = value
		} else if value, is := strings.CutPrefix(args[0], "--message="); is {
			messages = value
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
	if len(args) == 0 || hold != "" && hold != "ended" && hold != "succeeded" {
		fmt.Fprintln(os.Stderr, "usage: agent exec [--hold=ended|succeeded] [--message=FILE] [--cwd=DIR] -- COMMAND ARGS...")
		return 2
	}
	boot := guest.Linux{}.BootID()
	awaitPod(boot)
	runs := guest.ReadRuns(root, boot)
	time.Sleep(runs.Wait(time.Now())) // a signal ends it, since none is caught yet

	// The kernel ends the child with the thread that started it (Pdeathsig), so that thread has to stay.
	runtime.LockOSThread()
	signals := make(chan os.Signal, 16)
	signal.Notify(signals)

	if messages != "" {
		_ = os.Truncate(messages, 0) // that of the run before
	}
	runs.Held = false
	runs.Begin(time.Now())
	command, err := start(args, dir)
	keep(&runs)
	told := false
	var code, by int32
	message := ""
	if err != nil {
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
	runs.End(time.Now(), code, by, message)
	runs.Held = hold == "ended" || hold == "succeeded" && code == 0
	if !keep(&runs) || !runs.Held {
		return int(code) // nobody would know what it is held for
	}
	// The log gets a last line without a newline only once nobody can write to it any more.
	letGo()
	var late <-chan time.Time
	if told {
		late = time.After(partingHold)
	}
	for {
		select {
		case <-late:
			return int(code)
		case got := <-signals:
			if passes(got) {
				return int(code)
			}
		}
	}
}

// lastWord is what the command left in its file, or its end when that is long, as in the kubelet.
func lastWord(path string) string {
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() {
		return ""
	}
	file, err := os.Open(path)
	if err != nil {
		return ""
	}
	defer file.Close()
	text, _ := io.ReadAll(io.NewSectionReader(file, max(0, info.Size()-maxMessage), maxMessage))
	return strings.ToValidUTF8(string(text), "?")
}

// awaitPod waits until the pod has its DNS, its Services and its volumes. Only volumes are waited for without end.
func awaitPod(boot string) {
	ready := false
	for first := true; !ready && (first || guest.Held(root, boot)); first = false {
		ctx, cancel := context.WithTimeout(context.Background(), shimWait)
		ready = guest.WaitReady(ctx, root, boot)
		cancel()
	}
	if !ready {
		fmt.Fprintf(os.Stderr, "vxlet-agent: the pod's DNS and Services were not there after %v; starting anyway\n", shimWait)
	}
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
		Path: path, Args: args, Stdin: os.Stdin, Stdout: os.Stdout, Stderr: os.Stderr,
		SysProcAttr: &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL},
	}
	return command, command.Start()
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
	if errors.Is(err, exec.ErrNotFound) || errors.Is(err, fs.ErrNotExist) {
		return 127
	}
	return 126
}
