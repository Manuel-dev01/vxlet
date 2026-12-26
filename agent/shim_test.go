//go:build linux

package main

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/Manuel-dev01/vxlet/agent/guest"
	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
)

// inPod makes the files of a pod that is ready.
func inPod(t *testing.T) (runs func() guest.Runs) {
	t.Helper()
	root, letGo = t.TempDir(), func() {}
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
	for _, c := range []struct {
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
		runs := inPod(t)
		if got := shim(c.args); got != int(c.code) {
			t.Errorf("%q: exits with %d, want %d", c.args, got, c.code)
		}
		got := runs()
		last := got.Last[len(got.Last)-1]
		if got.Total != 1 || last.Code != c.code || last.Signal != c.signal || last.Started == 0 || last.Ended < last.Started || got.Held {
			t.Errorf("%q: kept %+v", c.args, got)
		}
	}
}

func TestShimGoesIntoTheDirectory(t *testing.T) {
	was, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.Chdir(was) }()
	runs, dir := inPod(t), t.TempDir()
	if code := shim([]string{"--cwd=" + dir, "--", "sh", "-c", "echo here > file"}); code != 0 {
		t.Errorf("exits with %d", code)
	}
	if _, err := os.Stat(filepath.Join(dir, "file")); err != nil {
		t.Error(err)
	}
	if code := shim([]string{"--cwd=" + dir + "/none", "--", "true"}); code != 127 {
		t.Errorf("exits with %d without the directory", code)
	}
	if last := runs().Last[1]; last.Code != 127 || last.Message == "" {
		t.Errorf("kept %+v", last)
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

func TestShimKeepsTheLastWord(t *testing.T) {
	runs := inPod(t)
	path := filepath.Join(t.TempDir(), "termination-log")
	if err := os.WriteFile(path, []byte("of the run before"), 0o666); err != nil {
		t.Fatal(err)
	}
	for i, want := range []string{"out of cheese", ""} {
		script := `printf "%s" "$1" >>"$0"; exit 1`
		shim([]string{"--message=" + path, "--", "sh", "-c", script, path, want})
		if got := runs().Last[i]; got.Message != want || got.Code != 1 {
			t.Errorf("kept %+v, want %q", got, want)
		}
	}
}

// The shim of a managed command is root, and the command need not be. In a directory of its own, such as a volume, it can
// put a link where its last word is looked for.
func TestShimDoesNotFollowALinkForTheLastWord(t *testing.T) {
	runs := inPod(t)
	path, secret := filepath.Join(t.TempDir(), "word"), filepath.Join(t.TempDir(), "secret")
	if err := os.WriteFile(secret, []byte("not for this container"), 0o600); err != nil {
		t.Fatal(err)
	}
	shim([]string{"--message=" + path, "--", "sh", "-c", `ln -s "$1" "$0"; exit 1`, path, secret})
	if got := runs().Last[0].Message; got != "" {
		t.Errorf("the pod's status has %q", got)
	}
	shim([]string{"--message=" + path, "--", "true"})
	if text, _ := os.ReadFile(secret); len(text) == 0 {
		t.Error("the file behind the link was emptied")
	}
}

func TestShimWaitsBeforeTheCommandStartsAgain(t *testing.T) {
	runs := inPod(t)
	had := runs()
	for range 2 {
		had.Begin(time.Now())
		had.End(time.Now().Add(-8*time.Second), 1, 0, "") // 2 s of the 10 s are left
	}
	had.Last[1].Ended = time.Now().Add(-8 * time.Second).UnixMilli()
	if err := had.Keep(root); err != nil {
		t.Fatal(err)
	}
	began := time.Now()
	shim([]string{"--", "true"})
	if took := time.Since(began); took < 1500*time.Millisecond || took > 5*time.Second {
		t.Errorf("it started after %v", took)
	}
}

// A script that ends its group with `kill 0` must not have the shim let go of the machine.
func TestShimIsNotInTheCommandsGroup(t *testing.T) {
	runs := inPod(t)
	ended := make(chan int, 1)
	go func() {
		ended <- shim([]string{"--hold=ended", "--", "sh", "-c", "trap 'exit 3' TERM; kill 0; sleep 5"})
	}()
	for end := time.Now().Add(10 * time.Second); !runs().Held; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("not held: %+v", runs())
		}
	}
	select {
	case code := <-ended:
		t.Fatalf("ended with %d by itself", code)
	case <-time.After(partingHold + 200*time.Millisecond):
	}
	_ = syscall.Kill(os.Getpid(), syscall.SIGTERM)
	if code := <-ended; code != 3 {
		t.Errorf("ends with %d", code)
	}
}

// Any signal ends the wait before the command is started again, also one that Go takes no notice of by itself.
func TestShimIsStoppedWhileItWaits(t *testing.T) {
	for _, by := range []syscall.Signal{syscall.SIGTERM, syscall.SIGWINCH, syscall.SIGQUIT, syscall.SIGUSR1} {
		inPod(t)
		boot := guest.Linux{}.BootID()
		before := guest.Runs{Boot: boot}
		for range 2 { // so that the third one waits
			before.Begin(time.Now())
			before.End(time.Now(), 1, 0, "")
		}
		if err := os.MkdirAll(filepath.Join(root, guest.RunDir, "main"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := before.Keep(root); err != nil {
			t.Fatal(err)
		}
		ended := make(chan int, 1)
		go func() { ended <- shim([]string{"--", "true"}) }()
		time.Sleep(300 * time.Millisecond)
		_ = syscall.Kill(os.Getpid(), by)
		select {
		case code := <-ended:
			if code != 128+int(by) {
				t.Errorf("%v: ends with %d", by, code)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("%v does not end the wait", by)
		}
	}
}

// What names the pod's address gets it, and the rest stays as it is.
func TestShimPutsTheAddressThere(t *testing.T) {
	inPod(t)
	was := podAddress
	t.Cleanup(func() { podAddress = was })
	podAddress = func() (string, error) { return "10.64.0.9", nil }
	t.Setenv("IP", agentv1.PodIPHere)
	t.Setenv("URL", "http://"+agentv1.PodIPHere+"/?a=b")
	out := filepath.Join(t.TempDir(), "out")
	if code := shim([]string{"--", "sh", "-c", `echo "$IP $URL $1" >"$0"`, out, "at " + agentv1.PodIPHere}); code != 0 {
		t.Fatalf("exit code %d", code)
	}
	if got, _ := os.ReadFile(out); string(got) != "10.64.0.9 http://10.64.0.9/?a=b at 10.64.0.9\n" {
		t.Errorf("the command was told %q", got)
	}

	// Without an address it does not start with a wrong one.
	podAddress = func() (string, error) { return "", os.ErrDeadlineExceeded }
	if code := shim([]string{"--", "true", agentv1.PodIPHere}); code == 0 {
		t.Error("it ran without the address")
	}
}

// Init gives the command the machine's name in HOSTNAME, whatever the pod has there.
func TestShimGivesTheHostname(t *testing.T) {
	hostname, err := os.Hostname()
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name string
		own  *string
		want string
	}{
		{"the pod's", nil, hostname},
		{"a value of its own", new("mine"), "mine"},
		{"its own is empty", new(""), ""},
	} {
		inPod(t)
		t.Setenv("HOSTNAME", "p-0ab0af07cf53")
		t.Setenv(agentv1.OwnHostname, "")
		if c.own == nil {
			os.Unsetenv(agentv1.OwnHostname)
		} else {
			os.Setenv(agentv1.OwnHostname, *c.own)
		}
		out := filepath.Join(t.TempDir(), "out")
		if code := shim([]string{"--", "sh", "-c", `echo "$HOSTNAME ${` + agentv1.OwnHostname + `-none}" >"$0"`, out}); code != 0 {
			t.Fatalf("exit code %d", code)
		}
		if got, _ := os.ReadFile(out); string(got) != c.want+" none\n" {
			t.Errorf("%s: the command was told %q", c.name, got)
		}
	}
}

func endPod(t *testing.T) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(root, guest.RunDir, "end"), []byte(guest.Linux{}.BootID()), 0o644); err != nil {
		t.Fatal(err)
	}
}

// When the pod ends, the main command's end does not have init start it again: the shim holds the machine until init
// stops it, whatever the restart policy.
func TestShimHoldsWhenThePodEnds(t *testing.T) {
	stop := func(ended chan int, want int) {
		t.Helper()
		select {
		case code := <-ended:
			t.Fatalf("ended with %d by itself", code)
		case <-time.After(partingHold + 200*time.Millisecond):
		}
		_ = syscall.Kill(os.Getpid(), syscall.SIGTERM)
		select {
		case code := <-ended:
			if code != want {
				t.Errorf("ends with %d, want %d", code, want)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("does not end when it is told to")
		}
	}
	until := func(is func() bool) {
		t.Helper()
		for end := time.Now().Add(10 * time.Second); !is(); time.Sleep(5 * time.Millisecond) {
			if time.Now().After(end) {
				t.Fatal("waited in vain")
			}
		}
	}

	// While the command runs.
	runs := inPod(t)
	ended := make(chan int, 1)
	go func() {
		ended <- shim([]string{"--", "sh", "-c", `until [ -e "$0" ]; do sleep 0.02; done; exit 6`, filepath.Join(root, "go")})
	}()
	until(func() bool { return runs().Total == 1 })
	endPod(t)
	if err := os.WriteFile(filepath.Join(root, "go"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	until(func() bool { return runs().Held })
	stop(ended, 6)

	// While it waits to be started again.
	runs = inPod(t)
	before := runs()
	for range 2 {
		before.Begin(time.Now())
		before.End(time.Now(), 1, 0, "")
	}
	if err := before.Keep(root); err != nil {
		t.Fatal(err)
	}
	go func() { ended <- shim([]string{"--", "true"}) }()
	time.Sleep(200 * time.Millisecond)
	endPod(t)
	until(func() bool { return runs().Held })
	if got := runs().Total; got != 2 {
		t.Errorf("there were %d runs", got)
	}
	stop(ended, 0)
}

// In a pod with init containers the command does not start without a word of the agent, however late that comes.
func TestShimWaitsForTheInitContainers(t *testing.T) {
	runs := inPod(t)
	ready := filepath.Join(root, guest.RunDir, "ready")
	if err := os.Remove(ready); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(root, agentv1.ContainerRoot("first")), 0o755); err != nil {
		t.Fatal(err)
	}
	ended := make(chan int, 1)
	go func() { ended <- shim([]string{"--", "true"}) }()
	select {
	case <-ended:
		t.Fatal("it did not wait")
	case <-time.After(shimWait + 500*time.Millisecond):
	}
	if runs().Total > 0 {
		t.Error("it ran")
	}
	if err := os.WriteFile(ready, []byte(guest.Linux{}.BootID()), 0o644); err != nil {
		t.Fatal(err)
	}
	if code := <-ended; code != 0 || runs().Total != 1 {
		t.Errorf("ends with %d", code)
	}
}
