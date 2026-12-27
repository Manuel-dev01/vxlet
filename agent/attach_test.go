//go:build linux

package main

import (
	"encoding/binary"
	"io"
	"net"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
)

// session is one who is attached.
type session struct {
	t *testing.T
	*net.UnixConn

	mu             sync.Mutex
	output, errors strings.Builder
	over, ended    bool
}

func (s *session) said() (output, errors string, ended bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.output.String(), s.errors.String(), s.ended
}

func (s *session) sends(kind byte, text string) {
	s.t.Helper()
	if err := sendFrame(s, kind, []byte(text)); err != nil {
		s.t.Fatal(err)
	}
}

func (s *session) until(what string, is func(output string, ended bool) bool) {
	s.t.Helper()
	for late := time.Now().Add(10 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		output, errors, ended := s.said()
		if is(output, ended) {
			return
		}
		if time.Now().After(late) {
			s.t.Fatalf("not %s: %q, %q, ended %v", what, output, errors, ended)
		}
	}
}

// ran is a script that runs with a console.
type ran struct {
	t      *testing.T
	socket string
	drain  func()
	*exec.Cmd
	output, errors strings.Builder
}

func runsWith(t *testing.T, config agentv1.ConfigContainer, script string) *ran {
	t.Helper()
	r := &ran{t: t, socket: filepath.Join(t.TempDir(), "s"), Cmd: exec.Command("sh", "-c", script)}
	c, err := newConsole(config, r.socket)
	if err != nil {
		t.Fatal(err)
	}
	r.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	c.give(r.Cmd)
	if err := r.Start(); err != nil {
		t.Fatal(err)
	}
	r.drain = c.read(func(from io.Reader) { _, _ = io.Copy(&r.output, from) }, func(from io.Reader) { _, _ = io.Copy(&r.errors, from) })
	t.Cleanup(func() { _ = r.Process.Kill() })
	return r
}

func (r *ran) attach(input bool) *session {
	r.t.Helper()
	conn, err := net.DialUnix("unix", nil, &net.UnixAddr{Name: r.socket, Net: "unix"})
	if err != nil {
		r.t.Fatal(err)
	}
	s := &session{t: r.t, UnixConn: conn}
	hello := ""
	if input {
		hello = "i"
	}
	s.sends(frameHello, hello)
	go func() {
		for {
			kind, text, err := readFrame(conn)
			s.mu.Lock()
			switch {
			case err != nil:
				s.over = true
			case kind == frameOutput:
				s.output.Write(text)
			case kind == frameErrors:
				s.errors.Write(text)
			case kind == frameEnd:
				s.ended = true
			}
			s.mu.Unlock()
			if err != nil {
				return
			}
		}
	}()
	return s
}

// ends waits for the command as a shim does.
func (r *ran) ends() {
	r.t.Helper()
	over := time.AfterFunc(10*time.Second, func() { _ = r.Process.Kill() })
	if err := r.Wait(); err != nil {
		r.t.Error(err)
	}
	over.Stop()
	r.drain()
}

func TestConsoleKeepsItsInputOpen(t *testing.T) {
	if syscall.Getuid() != 0 {
		t.Skip("NOT TESTED: only root may attach")
	}
	r := runsWith(t, agentv1.ConfigContainer{Stdin: true}, `while read -r line; do echo "got $line"; echo "err $line" >&2; [ "$line" = last ] && exit 0; done; echo "the input ended"; exit 1`)
	watcher := r.attach(false)
	first := r.attach(true)
	first.sends(frameInput, "one\n")
	first.until("answered", func(output string, _ bool) bool { return output == "got one\n" })
	first.sends(frameEnd, "")
	first.until("let go", func(_ string, ended bool) bool { return ended })

	second := r.attach(true)
	second.sends(frameInput, "last\n")
	r.ends()
	second.until("ended with the run", func(output string, ended bool) bool { return output == "got last\n" && ended })
	watcher.until("ended with the run", func(output string, ended bool) bool { return output == "got one\ngot last\n" && ended })
	if _, errors, _ := watcher.said(); errors != "err one\nerr last\n" {
		t.Errorf("errors %q", errors)
	}
	if r.output.String() != "got one\ngot last\n" || r.errors.String() != "err one\nerr last\n" {
		t.Errorf("logged %q and %q", r.output.String(), r.errors.String())
	}
	if _, err := net.Dial("unix", r.socket); err == nil {
		t.Error("the socket is still there")
	}
}

// With stdinOnce the first one's end is the input's, and what the command writes then still comes.
func TestConsoleOnce(t *testing.T) {
	if syscall.Getuid() != 0 {
		t.Skip("NOT TESTED: only root may attach")
	}
	for _, gone := range []bool{false, true} {
		r := runsWith(t, agentv1.ConfigContainer{Stdin: true, StdinOnce: true}, `cat; echo "that was all"`)
		s := r.attach(true)
		s.sends(frameInput, "text\n")
		s.until("answered", func(output string, _ bool) bool { return output == "text\n" })
		if gone {
			s.Close()
		} else {
			s.sends(frameEnd, "")
		}
		r.ends()
		if !gone {
			s.until("ended with all of it", func(output string, ended bool) bool { return output == "text\nthat was all\n" && ended })
		}
		if got := r.output.String(); got != "text\nthat was all\n" {
			t.Errorf("logged %q", got)
		}
	}
}

func TestConsoleWithATerminal(t *testing.T) {
	if syscall.Getuid() != 0 {
		t.Skip("NOT TESTED: only root may attach")
	}
	r := runsWith(t, agentv1.ConfigContainer{Stdin: true, StdinOnce: true, TTY: true}, `trap 'stty size' WINCH; test -t 0 && test -t 1 && test -t 2 && echo a terminal; while read -r line; do echo "got $line"; [ "$line" = last ] && exit 0; done; exit 1`)
	s := r.attach(true)
	s.sends(frameInput, "marco\n")
	s.until("answered", func(output string, _ bool) bool { return strings.Contains(output, "got marco\r\n") })
	s.sends(frameSize, string(binary.BigEndian.AppendUint16(binary.BigEndian.AppendUint16(nil, 101), 33)))
	s.sends(frameInput, "\n") // the shell runs its trap after the line that it reads
	s.until("told of the size", func(output string, _ bool) bool { return strings.Contains(output, "33 101") })
	s.sends(frameEnd, "")
	s.until("let go", func(_ string, ended bool) bool { return ended })

	again := r.attach(true)
	again.sends(frameInput, "last\n")
	r.ends()
	again.until("ended with the run", func(_ string, ended bool) bool { return ended })
	if got := r.output.String(); !strings.Contains(got, "a terminal\r\n") || !strings.Contains(got, "got last\r\n") {
		t.Errorf("logged %q", got)
	}
}
