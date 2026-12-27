package guest

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
)

// Before the first run it is written down what is in /tmp and /run, and before each later one the rest is removed. What
// is a volume's stays, also when it has no mount.
func TestFreshEmptiesWhatIsTheCommandsOwn(t *testing.T) {
	root := t.TempDir()
	put := func(paths ...string) {
		t.Helper()
		for _, path := range paths {
			at := filepath.Join(root, path)
			if err := os.MkdirAll(filepath.Dir(at), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(at, []byte("x"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	all := func() (names []string) {
		_ = filepath.WalkDir(root, func(path string, entry os.DirEntry, _ error) error {
			if !entry.IsDir() && !strings.Contains(path, "/run/vxlet/") {
				names = append(names, strings.TrimPrefix(path, root))
			}
			return nil
		})
		slices.Sort(names)
		return names
	}
	put("/run/vxlet/x", "/run/virtax/a.sock", "/run/secrets/token", "/tmp/init/file", "/etc/passwd", "/dev/shm/a")
	stay := stays{Boot: "a", Paths: []string{"/tmp/volume", "/var/run/app/data", "/cache", "/run/config/late"}}
	if err := os.MkdirAll(root+"/var", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("../run", root+"/var/run"); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(root+"/run/app/data", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := keepFound(root, "a", stay); err != nil {
		t.Fatal(err)
	}
	put("/run/virtax/b.sock", "/run/app/data/kept", "/run/app/pid", "/run/pid", "/tmp/volume/kept", "/tmp/mine", "/tmp/init/more",
		"/tmp/deep/er/file", "/run/config/late", "/run/config/early", "/dev/shm/b", "/cache/b")
	if err := os.Symlink("/etc", root+"/tmp/link"); err != nil {
		t.Fatal(err)
	}
	want := []string{"/cache/b", "/dev/shm/a", "/dev/shm/b", "/etc/passwd", "/run/app/data/kept", "/run/config/late", "/run/secrets/token",
		"/run/virtax/a.sock", "/run/virtax/b.sock", "/tmp/init/file", "/tmp/volume/kept", "/var/run"}
	for range 2 {
		if err := empty(root, "a", stay); err != nil {
			t.Fatal(err)
		}
		if got := all(); !slices.Equal(got, want) {
			t.Errorf("left\n%q, want\n%q", got, want)
		}
	}

	// A volume over the whole of one, or around it, is none of the command's own.
	put("/tmp/mine", "/run/pid")
	stay.Paths = append(stay.Paths, "/tmp", "/run")
	if err := empty(root, "a", stay); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"/tmp/mine", "/run/pid"} {
		if _, err := os.Stat(root + path); err != nil {
			t.Error(err)
		}
	}
	// Nothing is removed when it is not known what was there.
	if err := empty(root, "b", stays{Boot: "b"}); err == nil {
		t.Error("it went by what another boot had")
	}
	if _, err := os.Stat(root + "/tmp/mine"); err != nil {
		t.Error(err)
	}
}

// A shim among the agent's own processes, or without a word of the agent, ends nothing.
func TestEndLeftKnowsWhoseTheProcessesAre(t *testing.T) {
	root := t.TempDir()
	if err := EndLeft(root, "a"); err == nil {
		t.Error("it did not miss the agent's word")
	}
	mine, err := os.Readlink("/proc/self/ns/pid")
	if err != nil {
		t.Fatal(err)
	}
	for _, pids := range []string{mine, ""} {
		if err := (stays{Boot: "a", PIDs: pids}).inOwn(); err == nil {
			t.Errorf("with %q it takes all processes for the command's", pids)
		}
	}
}

// sleeps gives the processes that are "sleep SECONDS", and not those that only name it.
func sleeps(seconds string) (pids []int) {
	for _, pid := range pidsOf("sleep " + seconds) {
		if text, _ := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid)); string(text) == "sleep\x00"+seconds+"\x00" {
			pids = append(pids, pid)
		}
	}
	return pids
}

// TestKernelMainAgain has the main command run by a stand-in for init, in a PID namespace of its own, and ends it as the
// controller does after a probe that failed.
func TestKernelMainAgain(t *testing.T) {
	const wait = `; while :; do sleep 0.05; done`
	m := newMachine(t, func(m *machine) {
		m.config.EmptyDirs = append(m.config.EmptyDirs, agentv1.ConfigEmptyDir{Path: "/tmp/volume"},
			agentv1.ConfigEmptyDir{Path: "/run/app/memory", Memory: true})
		m.config.StopSignal = "SIGUSR1"
		for _, path := range []string{"/tmp/volume", "/run/app", "/run/mine", "/tmp/mine", "/tmp/deep", "/tmp/link", "/dev/shm/mine"} {
			t.Cleanup(func() { _ = os.RemoveAll(path) })
		}
	}, agentv1.ConfigContainer{Name: "web", Kind: agentv1.KindApp, Command: []string{"true" + wait}})
	m.until("up", m.runs("web"))

	script := `n=$(($(cat /work/runs 2>/dev/null || echo 0) + 1)); echo $n >/work/runs
		{ ls -d /tmp/mine /tmp/deep /tmp/link /run/mine /run/app/pid /dev/shm/mine /tmp/volume/kept /run/app/memory/kept 2>/dev/null; } >/work/saw-$n
		echo x >/tmp/mine; mkdir -p /tmp/deep/er /run/mine; echo x >/tmp/deep/er/file; ln -s /etc /tmp/link
		echo x >/run/mine/pid; echo x >/run/app/pid; echo x >/dev/shm/mine; echo x >/tmp/volume/kept; echo x >/run/app/memory/kept
		setsid sleep 4242 & (setsid sleep 4243 &) ; trap 'exit 0' USR1; echo up >/work/up-$n` + wait
	script = strings.ReplaceAll(script, "/work/", agentv1.VolumesDir+"/work/")
	init := exec.Command("nsenter", "--mount=/proc/"+strconv.Itoa(m.pod.Process.Pid)+"/ns/mnt", "--wdns=/",
		"unshare", "--pid", "--fork", "--kill-child", "--mount-proc", "--propagation", "slave", "sh", "-c",
		`while :; do "$0" exec --hold=succeeded -- sh -c "$1"; echo $? >>"$2"; sleep 0.2; done`, m.agent, script, agentv1.VolumesDir+"/work/codes")
	init.Env = []string{"PATH=/usr/bin:/bin"}
	if err := init.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = init.Process.Kill(); _ = init.Wait() })
	m.until("the first run", func() bool { return m.work("up-1") != "" && len(sleeps("4243")) == 1 })
	if !m.status().GetRestartsInPlace() {
		found, _ := os.ReadFile(foundFile)
		t.Fatalf("it cannot be started again in place: %s", found)
	}

	// What Exec has in the main container ends with it, and what it has in another one goes on.
	inside := sleeps("4243")[0]
	there := func(args ...string) *exec.Cmd {
		pid := "/proc/" + strconv.Itoa(inside)
		one := exec.Command("nsenter", append([]string{"--mount=" + pid + "/ns/mnt", "--pid=" + pid + "/ns/pid", "--wdns=/"}, args...)...)
		one.Env = []string{"PATH=/usr/bin:/bin"}
		return one
	}
	session, other := there("sleep", "4244"), there(m.agent, "enter", "--container=web", "--", "sh", "-c", "sleep 2; exit 7")
	if err := session.Start(); err != nil {
		t.Fatal(err)
	}
	if err := other.Start(); err != nil {
		t.Fatal(err)
	}
	m.until("both sessions", func() bool { return len(sleeps("4244")) > 0 && len(sleeps("2")) > 0 })

	began := time.Now()
	answer, err := m.Kill(t.Context(), &agentv1.KillRequest{Token: "a", GraceMs: 5000, Again: true, StartedUnixMs: m.status().GetRuns()[0].GetStartedUnixMs()})
	if err != nil || answer.GetLeft() != "" {
		t.Fatalf("%v, %v", answer, err)
	}
	if took := time.Since(began); took > 3*time.Second {
		t.Errorf("it took %v", took)
	}
	if left := slices.Concat(sleeps("4242"), sleeps("4243"), sleeps("4244")); len(left) > 0 && m.work("up-2") == "" {
		t.Errorf("processes of the old run are there: %v", left)
	}
	m.until("the second run", func() bool { return m.work("up-2") != "" })
	if saw := strings.Fields(m.work("saw-2")); !slices.Equal(saw, []string{"/dev/shm/mine", "/run/app/memory/kept", "/tmp/volume/kept"}) {
		t.Errorf("the second run saw %q", saw)
	}
	if code := strings.TrimSpace(m.work("codes")); code != "1" {
		t.Errorf("init was told %q, and starts it again only after a failure", code)
	}
	if err := session.Wait(); err == nil {
		t.Error("the session in the main container went on")
	}
	if err := other.Wait(); err == nil || other.ProcessState.ExitCode() != 7 {
		t.Errorf("the session in another container: %v", err)
	}
	got := m.status()
	if runs := got.GetRuns(); got.GetMainRestarts() != 1 || got.GetMainHeld() || !got.GetRestartsInPlace() || runs[0].GetExitCode() != 0 || runs[0].GetEndedUnixMs() == 0 {
		t.Errorf("status %v", got)
	}
	if !m.runs("web")() || m.container("web").GetRestarts() > 0 {
		t.Error("the other container did not go on")
	}
	if n := len(sleeps("4242")); n != 1 {
		t.Errorf("%d of the runs' processes are there", n)
	}

	// Ended without a word that it is to start again, it is held, and none of its processes is left.
	if answer, err := m.Kill(t.Context(), &agentv1.KillRequest{Token: "a", GraceMs: 5000}); err != nil || answer.GetLeft() != "" {
		t.Fatalf("%v, %v", answer, err)
	}
	m.until("held", func() bool { return m.status().GetMainHeld() })
	if left := slices.Concat(sleeps("4242"), sleeps("4243")); len(left) > 0 {
		t.Errorf("processes of a container that has ended are there: %v", left)
	}
}

// A command that is not root has a shim that is not either. It empties what it may, and cannot end a process of root's:
// then it says so, and waits for the machine to be started again.
func TestKernelMainAgainAsAUser(t *testing.T) {
	m := newMachine(t, func(m *machine) {
		if err := os.MkdirAll("/run/closed", 0o700); err != nil { // as init could have made it
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.RemoveAll("/run/closed") })
	})
	work := agentv1.VolumesDir + "/work"
	script := `n=$(($(cat ` + work + `/runs 2>/dev/null || echo 0) + 1)); echo $n >` + work + `/runs
		ls -d /tmp/mine >` + work + `/saw-$n 2>/dev/null; echo x >/tmp/mine; setsid sleep 4245 & trap 'exit 4' TERM; echo up >` + work + `/up-$n
		while :; do sleep 0.05; done`
	init := exec.Command("nsenter", "--mount=/proc/"+strconv.Itoa(m.pod.Process.Pid)+"/ns/mnt", "--wdns=/",
		"unshare", "--pid", "--fork", "--kill-child", "--mount-proc", "--propagation", "slave", "sh", "-c",
		`while :; do setpriv --reuid=33 --regid=33 --clear-groups "$0" exec -- sh -c "$1"; sleep 0.2; done`, m.agent, script)
	init.Env = []string{"PATH=/usr/bin:/bin"}
	if err := init.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = init.Process.Kill(); _ = init.Wait() })
	t.Cleanup(func() { _ = os.Remove("/tmp/mine") })
	kill := func() *agentv1.ContainerAnswer {
		t.Helper()
		answer, err := m.Kill(t.Context(), &agentv1.KillRequest{Token: "a", GraceMs: 5000, Again: true})
		if err != nil {
			t.Fatal(err)
		}
		return answer
	}
	m.until("the first run", func() bool { return m.work("up-1") != "" && len(sleeps("4245")) == 1 })
	if !m.status().GetRestartsInPlace() {
		t.Fatal("it cannot be started again in place")
	}
	if left := kill().GetLeft(); left != "" {
		t.Errorf("left: %s", left)
	}
	m.until("the second run", func() bool { return m.work("up-2") != "" && len(sleeps("4245")) == 1 })
	if saw := m.work("saw-2"); saw != "" || !m.status().GetRestartsInPlace() {
		t.Errorf("the second run saw %q", saw)
	}

	pid := "/proc/" + strconv.Itoa(sleeps("4245")[0])
	root := exec.Command("nsenter", "--mount="+pid+"/ns/mnt", "--pid="+pid+"/ns/pid", "--wdns=/", "sleep", "4246")
	if err := root.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = root.Process.Kill(); _ = root.Wait() })
	m.until("a process of root's", func() bool { return len(sleeps("4246")) > 0 })
	if left := kill().GetLeft(); left == "" {
		t.Error("it does not say that a process is left")
	}
	time.Sleep(time.Second)
	if m.work("up-3") != "" {
		t.Error("it did not wait for the machine to be started again")
	}
}
