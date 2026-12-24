//go:build linux

package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/Manuel-dev01/vxlet/agent/guest"
	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
)

const (
	// commandStart is the subcommand that turns into a container's command. It tells failFile why it cannot.
	commandStart = "start"
	failFile     = 3
	// drainTime is how long outputs are read once the container's processes are gone. Only somebody outside of the
	// container can still have them open.
	drainTime = 2 * time.Second
)

// runContainer runs a container's command once, and keeps how it ended and what it wrote: "agent run --container=NAME".
// The agent starts it (StartShim), and it goes on when the agent ends.
func runContainer(args []string) int {
	name, is := "", false
	if len(args) == 1 {
		name, is = strings.CutPrefix(args[0], "--container=")
	}
	if !is || !guest.ContainerName(name) {
		fmt.Fprintln(os.Stderr, "usage: agent run --container=NAME")
		return 2
	}
	unix.CloseOnExec(guest.ShimLock)
	tell := os.NewFile(guest.ShimTell, "tell")
	unix.CloseOnExec(guest.ShimTell)
	// Whoever ends the agent, or the machine, can mean every process. This one goes on as long as its command.
	signal.Notify(make(chan os.Signal, 1), unix.SIGTERM, unix.SIGINT, unix.SIGHUP, unix.SIGQUIT)
	if err := guest.JoinShims(); err != nil {
		fmt.Fprintln(os.Stderr, "vxlet-agent: it stays in the agent's cgroup:", err)
	}

	runs := guest.ReadContainerRuns(root, guest.Linux{}.BootID(), name)
	keep := func() int {
		if err := runs.KeepContainer(root, name); err != nil {
			fmt.Fprintln(os.Stderr, "vxlet-agent: the run cannot be kept:", err)
			return 1
		}
		return 0
	}
	word := guest.ContainerWord(name)
	_ = os.Truncate(word, 0) // that of the run before
	log, err := openLog(guest.ContainerLogs(name))
	if err != nil {
		fmt.Fprintln(os.Stderr, "vxlet-agent: its log is lost:", err)
	}
	killed := guest.OOMKills(name)
	runs.Begin(time.Now())
	command, err := startContainer(name, log)
	if err != nil {
		runs.End(time.Now(), refused(err), 0, err.Error())
		return keep()
	}
	if keep() != 0 {
		_ = command.Process.Kill() // nobody would know that it runs
	}
	tell.Close()
	_ = command.Wait()
	at := time.Now()
	if err := guest.KillLeft(name, command.Process.Pid); err != nil {
		fmt.Fprintln(os.Stderr, "vxlet-agent: what is left of the container:", err)
	}
	command.drain()
	code, by := how(command.ProcessState)
	runs.End(at, code, by, lastWord(word))
	runs.Last[len(runs.Last)-1].OOMKilled = guest.OOMKills(name) > killed
	return keep()
}

func becomeMain(command []string, dir string) error {
	runtime.LockOSThread()
	main, known := guest.ReadMain(root, guest.Linux{}.BootID())
	if !known {
		return errors.New("the agent has not said how the main command is to run")
	}
	if main.Container.ReadOnlyRoot {
		if err := guest.CloseRoot(main.Writable); err != nil {
			return err
		}
	}
	return become(person{config: main.Container, withShim: true}, command, dir)
}

// refusal is why a command could not be started, with the code that a shell would give.
type refusal struct {
	code int32
	why  string
}

func (r refusal) Error() string { return r.why }

type running struct {
	*exec.Cmd
	drain func() // reads the rest of what it wrote
}

// startContainer starts a container's command, and returns once it is its own program.
func startContainer(name string, log *runLog) (*running, error) {
	// The kernel ends the child with the thread that started it (Pdeathsig), so that thread has to stay.
	runtime.LockOSThread()
	var ours, theirs []*os.File
	defer func() {
		for _, file := range theirs {
			file.Close()
		}
	}()
	for range 3 { // stdout, stderr, and why it could not be started
		read, write, err := os.Pipe()
		if err != nil {
			return nil, err
		}
		ours, theirs = append(ours, read), append(theirs, write)
	}
	command := exec.Command("/proc/self/exe", commandStart, "--container="+name)
	command.Dir, command.Env = "/", []string{"PATH=" + guest.Path}
	command.Stdout, command.Stderr, command.ExtraFiles = theirs[0], theirs[1], theirs[2:]
	command.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL, Setsid: true}
	if err := command.Start(); err != nil {
		return nil, err
	}
	for _, file := range theirs {
		file.Close()
	}
	theirs = nil
	var reading sync.WaitGroup
	reading.Go(func() { log.copy(ours[0], "stdout") })
	reading.Go(func() { log.copy(ours[1], "stderr") })
	drain := func() {
		over := time.AfterFunc(drainTime, func() {
			for _, file := range ours {
				_ = file.SetReadDeadline(time.Now())
			}
		})
		reading.Wait()
		over.Stop()
		log.close()
	}
	if err := hasBegun(command, ours[2]); err != nil {
		drain()
		return nil, err
	}
	return &running{command, drain}, nil
}

// hasBegun waits until a process that this program started has turned into its command, or gives why it could not.
func hasBegun(command *exec.Cmd, fail *os.File) error {
	defer fail.Close()
	// The pipe closes by itself when the command is executed.
	text, _ := io.ReadAll(io.LimitReader(fail, maxMessage))
	if len(text) == 0 {
		return nil
	}
	_ = command.Wait()
	number, why, _ := strings.Cut(string(text), " ")
	code, err := strconv.Atoi(number)
	if err != nil {
		code = 126
	}
	return refusal{int32(code), why}
}

// startManaged starts the main command in a pod with Config.Main, by a child that turns into it.
func startManaged(args []string, dir string) (*exec.Cmd, error) {
	fail, theirs, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	command := exec.Command("/proc/self/exe", append([]string{commandStart, "--main", dir}, args...)...)
	command.Stdin, command.Stdout, command.Stderr = os.Stdin, os.Stdout, os.Stderr
	command.ExtraFiles, command.SysProcAttr = []*os.File{theirs}, ofTheCommand()
	err = command.Start()
	theirs.Close()
	if err != nil {
		fail.Close()
		return nil, err
	}
	return command, hasBegun(command, fail)
}

// becomeContainer is what a shim starts: "agent start --container=NAME", or "agent start --main DIR COMMAND ARGS..." for
// the main command. It returns only when the command cannot be started.
func becomeContainer(args []string) int {
	unix.CloseOnExec(failFile)
	err := errors.New("usage: agent start is for the agent's own use")
	if len(args) > 2 && args[0] == "--main" {
		err = becomeMain(args[2:], args[1])
	} else if len(args) == 1 {
		name, _ := strings.CutPrefix(args[0], "--container=")
		var config agentv1.ConfigContainer
		if config, err = guest.ReadContainer(root, name); err == nil {
			err = become(person{config: config, root: agentv1.ContainerRoot(name), withShim: true}, config.Command, config.Workdir)
		}
	}
	code := refused(err)
	fmt.Fprintf(os.NewFile(failFile, "fail"), "%d %s", code, err)
	return int(code)
}
