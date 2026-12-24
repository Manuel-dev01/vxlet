//go:build linux

package main

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Manuel-dev01/vxlet/agent/guest"
)

// texts gives a log's lines as "STREAM TAG TEXT".
func texts(t *testing.T, log string) string {
	t.Helper()
	var all strings.Builder
	for line := range strings.Lines(log) {
		at, rest, _ := strings.Cut(line, " ")
		if _, err := time.Parse(time.RFC3339Nano, at); err != nil {
			t.Fatalf("%q: %v", line, err)
		}
		all.WriteString(rest)
	}
	return all.String()
}

func wrote(t *testing.T, dir, stdout string) {
	t.Helper()
	log, err := openLog(dir)
	if err != nil {
		t.Fatal(err)
	}
	log.copy(strings.NewReader(stdout), "stdout")
	log.close()
}

func reading(dir string, held bool) (*logReader, *lockedBuffer) {
	out := &lockedBuffer{}
	return &logReader{dir: dir, out: out, held: func() bool { return held }, gone: func() bool { return false }}, out
}

type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}
func (l *lockedBuffer) String() string { l.mu.Lock(); defer l.mu.Unlock(); return l.b.String() }

func TestLogLines(t *testing.T) {
	long := strings.Repeat("x", maxLine)
	for _, c := range []struct{ wrote, want string }{
		{"", ""},
		{"a\n\nb c\n", "stdout F a\nstdout F \nstdout F b c\n"},
		{"a\nno end", "stdout F a\nstdout F no end\n"},
		{long[1:] + "\n", "stdout F " + long[1:] + "\n"},
		{long + "yz\nb\n", "stdout P " + long + "\nstdout F yz\nstdout F b\n"},
		{long + long + "z", "stdout P " + long + "\nstdout P " + long + "\nstdout F z\n"},
	} {
		dir := t.TempDir()
		wrote(t, dir, c.wrote)
		r, out := reading(dir, true)
		if err := r.write(0, -1, false); err != nil {
			t.Fatal(err)
		}
		if got := texts(t, out.String()); got != c.want {
			t.Errorf("%.40q: got %.80q, want %.80q", c.wrote, got, c.want)
		}
	}
}

func TestLogTail(t *testing.T) {
	was := maxLogPart
	defer func() { maxLogPart = was }()
	maxLogPart = 300 // so the log is in two parts
	dir := t.TempDir()
	log, err := openLog(dir)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 20 {
		log.copy(strings.NewReader(fmt.Sprintln("line", i)), "stderr")
	}
	maxLogPart = was
	log.copy(strings.NewReader(strings.Repeat("y", maxLine+1)+"\n"), "stderr")
	log.close()
	if _, err := os.Stat(logPath(dir, 1) + olderPart); err != nil {
		t.Fatal(err)
	}
	for tail, want := range map[int]int{0: 0, 1: 2, 2: 3, 4: 5} { // the last line is in two pieces
		r, out := reading(dir, true)
		if err := r.write(0, tail, false); err != nil {
			t.Fatal(err)
		}
		if got := strings.Count(out.String(), "\n"); got != want {
			t.Errorf("--tail=%d: %d lines, want %d:\n%.200s", tail, got, want, out)
		}
	}
}

func TestLogsOfRuns(t *testing.T) {
	dir := t.TempDir()
	r, out := reading(dir, true)
	if err := r.write(0, -1, true); err != nil || out.String() != "" {
		t.Errorf("a container that never ran: %q, %v", out, err)
	}
	for _, text := range []string{"one\n", "two\n", "three\n"} {
		wrote(t, dir, text)
	}
	if got := logged(dir); len(got) != 2 || got[1] != 3 {
		t.Errorf("kept the logs of %v", got)
	}
	for which, want := range map[int]string{0: "three", -1: "two"} {
		for _, follow := range []bool{false, true} {
			r, out := reading(dir, true)
			if err := r.write(which, -1, follow); err != nil || texts(t, out.String()) != "stdout F "+want+"\n" {
				t.Errorf("--run=%d, follow %v: %q, %v", which, follow, out, err)
			}
		}
	}
	if err := r.write(-2, -1, false); err == nil {
		t.Error("a run whose log is gone is no error")
	}
}

// One who follows sees every line once, across the log's parts and the container's runs.
func TestLogFollow(t *testing.T) {
	was := maxLogPart
	defer func() { maxLogPart = was }()
	maxLogPart = 4000
	dir := t.TempDir()
	var held sync.Mutex
	ended := false
	r, out := reading(dir, false)
	r.held = func() bool { held.Lock(); defer held.Unlock(); return ended }
	over := make(chan error, 1)
	go func() { over <- r.write(0, -1, true) }()
	var want strings.Builder
	for run := range 3 {
		log, err := openLog(dir)
		if err != nil {
			t.Fatal(err)
		}
		from, to := io.Pipe()
		done := make(chan struct{})
		go func() { log.copy(from, "stdout"); log.close(); close(done) }()
		for i := range 200 {
			fmt.Fprintf(to, "run %d line %d\n", run, i)
			fmt.Fprintf(&want, "stdout F run %d line %d\n", run, i)
			if i%40 == 0 { // about a part of the log: one who follows is not further behind
				for end := time.Now().Add(5 * time.Second); !strings.Contains(out.String(), fmt.Sprintf("run %d line %d\n", run, i)); time.Sleep(time.Millisecond) {
					if time.Now().After(end) {
						t.Fatalf("run %d, line %d is not there", run, i)
					}
				}
			}
		}
		to.Close()
		<-done
	}
	held.Lock()
	ended = true
	held.Unlock()
	select {
	case err := <-over:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("it goes on after the container has ended for good")
	}
	if got := texts(t, out.String()); got != want.String() {
		t.Errorf("got %d bytes, want %d", len(got), want.Len())
	}
}

// firstWrite says when the first write came, and holds it up until it may go on.
type firstWrite struct{ came, goes chan struct{} }

func (f firstWrite) Write(p []byte) (int, error) {
	select {
	case <-f.goes:
	default:
		close(f.came)
		<-f.goes
	}
	return len(p), nil
}

// Whoever follows a log is known to from the first line on: what was there before can take long to be read.
func TestLogFollowedFromItsStart(t *testing.T) {
	dir := t.TempDir()
	wrote(t, dir, "a\n")
	r, _ := reading(dir, true)
	out := firstWrite{make(chan struct{}), make(chan struct{})}
	r.out = out
	over := make(chan error, 1)
	go func() { over <- r.write(0, -1, true) }()
	<-out.came
	if !(guest.Linux{}).Followed(dir) {
		t.Error("nobody is said to follow it")
	}
	close(out.goes)
	if err := <-over; err != nil {
		t.Error(err)
	}
	if (guest.Linux{}).Followed(dir) {
		t.Error("it is still said to be followed")
	}
}

func TestLogFollowEndsWithItsReader(t *testing.T) {
	dir := t.TempDir()
	wrote(t, dir, "a\n")
	r, _ := reading(dir, false)
	r.gone = func() bool { return true }
	over := make(chan error, 1)
	go func() { over <- r.write(0, -1, true) }()
	select {
	case <-over:
	case <-time.After(5 * time.Second):
		t.Fatal("it goes on for nobody")
	}
}

// With no room for a log, what the container writes is taken all the same.
func TestLogWithoutRoom(t *testing.T) {
	read := func(log *runLog) {
		t.Helper()
		rest := strings.NewReader(strings.Repeat("line\n", 100_000))
		log.copy(rest, "stdout")
		log.close()
		if rest.Len() > 0 {
			t.Errorf("%d bytes were not taken", rest.Len())
		}
	}
	read(nil)
	full, err := os.OpenFile("/dev/full", os.O_WRONLY, 0)
	if err != nil {
		t.Skip("NOT TESTED:", err)
	}
	read(&runLog{path: "/dev/full/none", file: full})
}
