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
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/Manuel-dev01/vxlet/agent/guest"
	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
)

// Exec runs its commands among the processes of the main container, which init keeps in a PID namespace of their own.
// The other containers are outside of it, with the agent, and no process can go to a namespace further out. So "agent
// enter" gives its inputs and outputs to the agent, by a socket, and the agent runs the command where the container is.

const (
	doorFile = guest.RunDir + "/enter.sock"
	// optionHere is the first argument of an "agent enter" that the agent has started.
	optionHere = "--here"
	// doorTime is how long a command waits for an agent that is starting again.
	doorTime = 5 * time.Second
	// askTime is how long the agent waits for what is to be run.
	askTime = 10 * time.Second
)

// asked is a command to run: the arguments and the variables of "agent enter". Signals follow it, as numbers.
type asked struct{ Args, Env []string }

// ended is how a command ended, or why it could not be started.
type ended struct {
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
				if err := runAsked(conn); err != nil {
					log.Warn("a command for a container was not run", "error", err)
					_ = gob.NewEncoder(conn).Encode(ended{Code: 126, Problem: err.Error()})
				}
			}()
		}
	}()
	return nil
}

// runAsked runs one command, and tells how it ended. When whoever asked goes away, the command is killed.
func runAsked(conn *net.UnixConn) error {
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

	command := exec.Command("/proc/self/exe", append([]string{agentv1.CommandEnter, optionHere}, what.Args...)...)
	command.Dir, command.Env = "/", what.Env
	command.Stdin, command.Stdout, command.Stderr = files[0], files[1], files[2]
	command.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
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
	_ = gob.NewEncoder(conn).Encode(ended{Code: code, Signal: by}) // or nobody wants to know any more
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
	for end := time.Now().Add(doorTime); ; time.Sleep(20 * time.Millisecond) {
		var err error
		if conn, err = net.DialUnix("unix", nil, &net.UnixAddr{Name: doorFile, Net: "unix"}); err == nil {
			break
		} else if time.Now().After(end) {
			return 0, fmt.Errorf("the agent does not answer: %v", err)
		}
	}
	defer conn.Close()
	if _, _, err := conn.WriteMsgUnix([]byte{0}, unix.UnixRights(0, 1, 2), nil); err != nil {
		return 0, err
	}
	to := gob.NewEncoder(conn)
	if err := to.Encode(asked{Args: args, Env: os.Environ()}); err != nil {
		return 0, err
	}
	go func() {
		for got := range signals {
			_ = to.Encode(number(got))
		}
	}()
	var end ended
	if err := gob.NewDecoder(conn).Decode(&end); err != nil {
		return 0, fmt.Errorf("the agent went away: %w", err)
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
