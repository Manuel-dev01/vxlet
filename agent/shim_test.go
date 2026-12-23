//go:build linux

package main

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/Manuel-dev01/vxlet/agent/guest"
)

// inPod makes the files of a pod that is ready.
func inPod(t *testing.T) (runs func() guest.Runs) {
	t.Helper()
	root = t.TempDir()
	t.Cleanup(func() { root = "" })
	boot := guest.Linux{}.BootID()
	dir := filepath.Join(root, guest.RunDir)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "ready"), []byte(boot), 0o644); err != nil {
		t.Fatal(err)
	}
	return func() guest.Runs { return guest.ReadRuns(root, boot) }
}

func TestShimKeepsHowTheCommandEnds(t *testing.T) {
	runs := inPod(t)
	for i, c := range []struct {
		args         []string
		code, signal int32
	}{
		{[]string{"--", "sh", "-c", "exit 0"}, 0, 0},
		{[]string{"--", "sh", "-c", "exit 3"}, 3, 0},
		{[]string{"--hold=succeeded", "--", "sh", "-c", "exit 4"}, 4, 0}, // init starts it again
		{[]string{"--", "sh", "-c", "kill -SEGV $$"}, 139, 11},
		{[]string{"--", "/no/such/command"}, 127, 0},
		{[]string{"--", "/etc/passwd"}, 126, 0},
	} {
		if got := shim(c.args); got != int(c.code) {
			t.Errorf("%q: exits with %d, want %d", c.args, got, c.code)
		}
		got := runs()
		last := got.Last[len(got.Last)-1]
		if int(got.Total) != i+1 || last.Code != c.code || last.Signal != c.signal || last.Started == 0 || last.Ended < last.Started || got.Held {
			t.Errorf("%q: kept %+v", c.args, got)
		}
	}
}

func TestShimHoldsTheMachine(t *testing.T) {
	for _, args := range [][]string{{"--hold=ended", "--", "sh", "-c", "exit 3"}, {"--hold=succeeded", "--", "true"}} {
		runs := inPod(t)
		ended := make(chan int, 1)
		go func() { ended <- shim(args) }()
		for end := time.Now().Add(10 * time.Second); !runs().Held; time.Sleep(5 * time.Millisecond) {
			if time.Now().After(end) {
				t.Fatalf("%q: not held: %+v", args, runs())
			}
		}
		select {
		case code := <-ended:
			t.Fatalf("%q: ended with %d by itself", args, code)
		case <-time.After(partingHold + 200*time.Millisecond):
		}
		_ = syscall.Kill(os.Getpid(), syscall.SIGTERM) // the machine is stopped
		select {
		case code := <-ended:
			if want := int(runs().Last[0].Code); code != want {
				t.Errorf("%q: ends with %d, want %d", args, code, want)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("%q: does not end when it is told to", args)
		}
	}
}

func TestShimPassesSignalsOn(t *testing.T) {
	runs := inPod(t)
	ready := filepath.Join(t.TempDir(), "ready")
	ended := make(chan int, 1)
	go func() {
		ended <- shim([]string{"--hold=ended", "--", "sh", "-c", `trap 'exit 7' TERM; : >"$0"; while :; do sleep 0.05; done`, ready})
	}()
	for end := time.Now().Add(10 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		if _, err := os.Stat(ready); err == nil {
			break
		}
		if time.Now().After(end) {
			t.Fatal("the command does not start")
		}
	}
	_ = syscall.Kill(os.Getpid(), syscall.SIGTERM)
	select {
	case code := <-ended:
		if code != 7 || runs().Last[0].Code != 7 {
			t.Errorf("ends with %d, and kept %+v", code, runs())
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the signal did not reach the command, or the shim goes on holding")
	}
}
