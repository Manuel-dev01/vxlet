//go:build linux

package main

import (
	"context"
	"encoding/gob"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"runtime"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/Manuel-dev01/vxlet/agent/guest"
	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
)

// Exec runs its commands among the processes of the main container, which init keeps in a PID namespace of their own.
// The other containers are outside of it, with the agent, and no process can go to a namespace further out. So "agent
// enter" gives its inputs and outputs to the agent, by a socket. The agent hands the connection to a process of its own
// for each command, the porter, which runs it where the container is and goes on when the agent ends.

const (
	doorFile = guest.RunDir + "/enter.sock"
	// optionPorter is the only argument of an "agent enter" that is a porter, and optionHere the first one of an "agent
	// enter" that a porter has started.
	optionPorter, optionHere = "--porter", "--here"
	// porterConn is the connection that a porter gets from the agent.
	porterConn = 3
	// doorTime is how long a command waits for an agent that is starting again.
	doorTime = 5 * time.Second
	// askTime is how long the agent waits for what is to be run.
	askTime = 10 * time.Second
)

// asked is a command to run: the arguments and the variables of "agent enter". Signals follow it, as numbers.
type asked struct{ Args, Env []string }

// ended is how a command ended, or why it could not be started. One that says Taken comes first: from then on the command
// may have run, and it is not asked for again.
type ended struct {
	Taken        bool
	Code, Signal int32
	Problem      string
}

// openDoor takes commands for the containers besides the main one, until the context ends.
func openDoor(ctx context.Context, log *slog.Logger) error {
	if err := os.MkdirAll(guest.RunDir, 0o755); err != nil {
		return err
	}
	if err := os.Remove(doorFile); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	door, err := net.ListenUnix("unix", &net.UnixAddr{Name: doorFile, Net: "unix"})
	if err != nil {
		return err
	}
	if err := os.Chmod(doorFile, 0o600); err != nil {
		door.Close()
		return err
	}
	context.AfterFunc(ctx, func() { door.Close() })
	go func() {
		for {
			conn, err := door.AcceptUnix()
			if errors.Is(err, net.ErrClosed) {
				return
			} else if err != nil {
				log.Warn("a command for a container could not be taken", "error", err)
				time.Sleep(100 * time.Millisecond)
				continue
			}
			go func() {
				defer conn.Close()
				if err := startPorter(conn); err != nil {
					log.Warn("a command for a container was not run", "error", err)
					_ = gob.NewEncoder(conn).Encode(ended{Code: 126, Problem: err.Error()})
				}
			}()
		}
	}()
	return nil
}

// startPorter hands a connection on.
func startPorter(conn *net.UnixConn) error {
	file, err := conn.File()
	if err != nil {
		return err
	}
	defer file.Close()
	porter := exec.Command("/proc/self/exe", agentv1.CommandEnter, optionPorter)
	// It has none of the agent's outputs: whoever waits for the agent's end can wait until those are closed.
	porter.Dir, porter.Env = "/", []string{"PATH=" + guest.Path}
	porter.ExtraFiles = []*os.File{file}
	porter.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := porter.Start(); err != nil {
		return err
	}
	go func() { _ = porter.Wait() }()
	return nil
}

// porter runs the one command that is asked for on its connection.
func porter() int {
	// Whoever ends the agent can mean every process.
	signal.Notify(make(chan os.Signal, 1), unix.SIGTERM, unix.SIGINT, unix.SIGHUP, unix.SIGQUIT)
	_ = guest.JoinShims() // without cgroups there is nothing to leave
	file := os.NewFile(porterConn, "conn")
	unix.CloseOnExec(porterConn)
	conn, err := net.FileConn(file)
	file.Close()
	if err != nil {
		return 1
	}
	defer conn.Close()
	asker, is := conn.(*net.UnixConn)
	if !is {
		return 1
	}
	to := gob.NewEncoder(conn)
	if err := runAsked(asker, to); err != nil {
		_ = to.Encode(ended{Code: 126, Problem: err.Error()})
	}
	return 0
}

// runAsked runs one command, and tells how it ended. When whoever asked goes away, the command is killed.
func runAsked(conn *net.UnixConn, to *gob.Encoder) error {
	if uid, err := peer(conn); err != nil || uid != 0 {
		return errors.Join(fmt.Errorf("the user %d asks for it", uid), err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(askTime))
	files, err := takeFiles(conn)
	defer func() {
		for _, file := range files {
			file.Close()
		}
	}()
	if err != nil {
		return err
	}
	var what asked
	from := gob.NewDecoder(conn)
	if err := from.Decode(&what); err != nil {
		return err
	}
	_ = conn.SetReadDeadline(time.Time{})
	if err := to.Encode(ended{Taken: true}); err != nil {
		return err
	}

	// The kernel ends the command with the thread that started it (Pdeathsig), so that thread has to stay.
	runtime.LockOSThread()
	command := exec.Command("/proc/self/exe", append([]string{agentv1.CommandEnter, optionHere}, what.Args...)...)
	command.Dir, command.Env = "/", what.Env
	command.Stdin, command.Stdout, command.Stderr = files[0], files[1], files[2]
	command.SysProcAttr = &syscall.SysProcAttr{Setsid: true, Pdeathsig: syscall.SIGKILL}
	if _, err := unix.IoctlGetTermios(int(files[0].Fd()), unix.TCGETS); err == nil {
		// It is taken from the session of the one who asks.
		command.SysProcAttr.Setctty, command.SysProcAttr.Ctty = true, 0
	}
	if err := command.Start(); err != nil {
		return err
	}
	for _, file := range files {
		file.Close()
	}
	files = nil
	over := make(chan struct{})
	go func() {
		for {
			var number int
			if err := from.Decode(&number); err != nil {
				select {
				case <-over:
				default:
					_ = unix.Kill(-command.Process.Pid, unix.SIGKILL)
				}
				return
			}
			_ = command.Process.Signal(syscall.Signal(number))
		}
	}()
	_ = command.Wait()
	close(over)
	code, by := how(command.ProcessState)
	_ = to.Encode(ended{Code: code, Signal: by}) // or nobody wants to know any more
	return nil
}

func peer(conn *net.UnixConn) (uid uint32, err error) {
	raw, err := conn.SyscallConn()
	if err != nil {
		return 0, err
	}
	var who *unix.Ucred
	if err1 := raw.Control(func(fd uintptr) { who, err = unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED) }); err1 != nil || err != nil {
		return 0, errors.Join(err1, err)
	}
	return who.Uid, nil
}

// takeFiles receives the three files that come with the first byte. It gives those that did come also with an error.
func takeFiles(conn *net.UnixConn) (files []*os.File, err error) {
	rights := make([]byte, unix.CmsgSpace(3*4))
	_, n, _, _, err := conn.ReadMsgUnix(make([]byte, 1), rights)
	if err != nil {
		return nil, err
	}
	messages, err := unix.ParseSocketControlMessage(rights[:n])
	if err != nil {
		return nil, err
	}
	for i := range messages {
		fds, err := unix.ParseUnixRights(&messages[i])
		if err != nil {
			continue
		}
		for _, fd := range fds {
			files = append(files, os.NewFile(uintptr(fd), "given"))
		}
	}
	if len(files) != 3 {
		return files, fmt.Errorf("%d files came with it, and not 3", len(files))
	}
	return files, nil
}

// askAgent has the agent run "agent enter" with these arguments, and this process's inputs, outputs and variables. It
// passes signals on, and returns the command's exit code. A signal that ended the command ends this process as well.
func askAgent(args []string) (int, error) {
	signals := make(chan os.Signal, 8)
	signal.Notify(signals, unix.SIGINT, unix.SIGTERM, unix.SIGHUP, unix.SIGQUIT, unix.SIGUSR1, unix.SIGUSR2)
	var conn *net.UnixConn
	var to *gob.Encoder
	var from *gob.Decoder
	var end ended
	ask := func() (err error) {
		if conn, err = net.DialUnix("unix", nil, &net.UnixAddr{Name: doorFile, Net: "unix"}); err != nil {
			return err
		}
		to, from = gob.NewEncoder(conn), gob.NewDecoder(conn)
		if _, _, err = conn.WriteMsgUnix([]byte{0}, unix.UnixRights(0, 1, 2), nil); err == nil {
			if err = to.Encode(asked{Args: args, Env: os.Environ()}); err == nil {
				err = from.Decode(&end)
			}
		}
		if err != nil {
			conn.Close()
		}
		return err
	}
	for until := time.Now().Add(doorTime); ; time.Sleep(20 * time.Millisecond) {
		err := ask()
		if err == nil {
			break
		} else if time.Now().After(until) {
			return 0, fmt.Errorf("the agent does not answer: %v", err)
		}
	}
	defer conn.Close()
	if end.Taken {
		go func() {
			for got := range signals {
				_ = to.Encode(number(got))
			}
		}()
		end = ended{}
		if err := from.Decode(&end); err != nil {
			return 0, fmt.Errorf("the command's end is not known: %v", err)
		}
	}
	if end.Problem != "" {
		return 0, errors.New(end.Problem)
	}
	switch by := unix.Signal(end.Signal); by {
	case unix.SIGKILL, unix.SIGTERM, unix.SIGINT, unix.SIGHUP:
		signal.Reset(by)
		_ = unix.Kill(os.Getpid(), by)
		time.Sleep(time.Second) // it comes at once
	}
	return int(end.Code), nil
}
