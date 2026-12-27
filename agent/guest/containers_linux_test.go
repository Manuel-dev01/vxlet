package guest

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	initpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/init"
)

// machine is one with the agent's program, and with disks for containers.
type machine struct {
	agentv1.AgentClient
	t       *testing.T
	agent   string
	socket  string
	process *exec.Cmd
	conn    *grpc.ClientConn
	config  agentv1.Config
	// pod is a process with the mounts that the main container has. As in a real machine, what the agent attaches goes
	// there, and what it changes at a mount that is there already does not.
	pod *exec.Cmd
	// apart has each agent start in a mount namespace of its own, with this propagation.
	apart string
}

const podAddress = "10.64.0.60"

// newMachine makes the containers' disks and starts the agent. Each command is a script for busybox's shell.
func newMachine(t *testing.T, change func(m *machine), containers ...agentv1.ConfigContainer) *machine {
	_, agent := rig(t)
	busybox, err := exec.LookPath("busybox")
	if err != nil {
		t.Skip("NOT TESTED: there is no busybox for the containers")
	}
	m := &machine{t: t, agent: agent, socket: "/run/agent-containers.sock"}
	clean := func() {
		for _, one := range processes() {
			if words, err := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", one.pid)); err == nil && one.pid != os.Getpid() &&
				(strings.HasPrefix(string(words), "/proc/self/exe\x00") || strings.HasPrefix(string(words), agent+"\x00")) {
				_ = unix.Kill(one.pid, unix.SIGKILL) // and its command with it
			}
		}
		for range 100 {
			var left []string
			for _, at := range mountpoints() {
				if strings.HasPrefix(at, "/var/lib/vxlet/") || strings.HasPrefix(at, RunDir+"/") {
					left = append(left, at)
				}
			}
			if len(left) == 0 {
				break
			}
			for _, at := range slices.Backward(left) {
				if at == cgroupDir {
					removeCgroups()
				}
				_ = unix.Unmount(at, unix.MNT_DETACH)
			}
		}
		_ = os.RemoveAll("/var/lib/vxlet")
		_ = os.RemoveAll(RunDir)
	}
	clean()
	t.Cleanup(clean)
	ip(t, "link add eth0 type dummy")
	t.Cleanup(func() { ip(t, "link del eth0") })
	ip(t, "link set eth0 up")
	ip(t, "addr add "+podAddress+"/32 dev eth0")

	m.config = configOf("many", sourceUID, "a", 1)
	m.config.Version, m.config.Cluster.ServiceCIDR = agentv1.ConfigVersionContainers, ""
	m.config.EmptyDirs = []agentv1.ConfigEmptyDir{{Path: agentv1.VolumesDir + "/work", Memory: true}}
	for i := range containers {
		one := &containers[i]
		if len(one.Command) == 1 {
			one.Command = []string{"sh", "-c", one.Command[0]}
		}
		one.Binds = append(one.Binds, agentv1.ConfigBind{Path: "/work", From: agentv1.VolumesDir + "/work"})
		m.disk(one.Name, busybox)
	}
	m.config.Containers = containers
	if change != nil {
		change(m)
	}
	if err := unix.Mount("", "/", "", unix.MS_REC|unix.MS_SHARED, ""); err != nil {
		t.Fatal(err)
	}
	m.pod = exec.Command("unshare", "--mount", "--propagation", "slave", "sleep", "1000")
	if err := m.pod.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.pod.Process.Kill(); _ = m.pod.Wait() })
	for ours, _ := os.Readlink("/proc/self/ns/mnt"); ; time.Sleep(time.Millisecond) {
		text, _ := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", m.pod.Process.Pid))
		if theirs, _ := os.Readlink(fmt.Sprintf("/proc/%d/ns/mnt", m.pod.Process.Pid)); theirs != ours && strings.HasPrefix(string(text), "sleep") {
			break
		}
	}
	m.start()
	t.Cleanup(func() { m.stop(); m.conn.Close() })
	m.configure()
	return m
}

func removeCgroups() {
	_ = write(cgroupDir+"/vxlet/cgroup.kill", "1")
	var dirs []string
	_ = filepath.WalkDir(cgroupDir+"/vxlet", func(path string, entry os.DirEntry, err error) error {
		if err == nil && entry.IsDir() {
			dirs = append(dirs, path)
		}
		return nil
	})
	for _, dir := range slices.Backward(dirs) {
		for range 100 {
			if unix.Rmdir(dir) == nil {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
}

func mountpoints() (all []string) {
	text, _ := os.ReadFile("/proc/self/mountinfo")
	for line := range strings.Lines(string(text)) {
		all = append(all, strings.Fields(line)[4])
	}
	return all
}

// disk is a container's root file system, as init mounts it.
func (m *machine) disk(name, busybox string) {
	m.t.Helper()
	at := agentv1.ContainerRoot(name)
	program, err := os.ReadFile(busybox)
	if err != nil {
		m.t.Fatal(err)
	}
	must := func(errs ...error) {
		m.t.Helper()
		for _, err := range errs {
			if err != nil {
				m.t.Fatal(err)
			}
		}
	}
	must(os.MkdirAll(at, 0o755), unix.Mount("tmpfs", at, "tmpfs", 0, "mode=0755"),
		os.MkdirAll(at+"/bin", 0o755), os.MkdirAll(at+"/etc", 0o755), os.MkdirAll(at+"/tmp", 0o777), os.Chmod(at+"/tmp", 0o1777),
		os.WriteFile(at+"/bin/busybox", program, 0o755),
		os.WriteFile(at+"/etc/passwd", []byte("root:x:0:0:root:/root:/bin/sh\nweb:x:33:34:web:/srv:/bin/sh\n"), 0o644),
		os.WriteFile(at+"/etc/group", []byte("root:x:0:\nweb:x:34:\nextra:x:77:web\n"), 0o644))
	for _, name := range strings.Fields("sh cat id echo sleep grep touch ls mkdir kill env pwd dd tail head seq true false setsid nproc ps test tty yes printf rm sort wc") {
		must(os.Symlink("busybox", at+"/bin/"+name))
	}
	// Links that images have: one to what is not there, and one that would lead out of the root.
	must(os.Symlink("../run/systemd/resolve/stub-resolv.conf", at+"/etc/resolv.conf"), os.Symlink("/outside", at+"/trap"),
		os.Symlink("../../../../../../outside", at+"/deep"))
}

func (m *machine) start() {
	m.t.Helper()
	m.process = exec.Command(m.agent, m.socket)
	if m.apart != "" {
		m.process = exec.Command("unshare", "--mount", "--propagation", m.apart, m.agent, m.socket)
	}
	m.process.Env, m.process.Stderr = []string{"PATH=/usr/bin:/bin", "SECRET_OF_THE_AGENT=x"}, io.Discard
	if testing.Verbose() && os.Getenv("VXLET_AGENT_LOG") != "" {
		m.process.Stderr = os.Stderr
	}
	if err := m.process.Start(); err != nil {
		m.t.Fatal(err)
	}
	conn, err := grpc.NewClient("unix://"+m.socket, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDefaultCallOptions(grpc.WaitForReady(true)))
	if err != nil {
		m.t.Fatal(err)
	}
	m.conn, m.AgentClient = conn, agentv1.NewAgentClient(conn)
}

// stop kills the agent, as when it crashes.
func (m *machine) stop() {
	_ = m.process.Process.Kill()
	_ = m.process.Wait()
}

func (m *machine) configure() {
	m.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	text, _ := json.Marshal(m.config)
	if _, err := initpb.NewGuestClient(m.conn).Configure(ctx, &initpb.ConfigureRequest{Config: string(text), Machine: "mch_1"}); err != nil {
		m.t.Fatal(err)
	}
}

func (m *machine) restart() {
	m.t.Helper()
	m.stop()
	m.conn.Close()
	m.start()
	m.configure()
}

func (m *machine) status() *agentv1.PodStatus {
	m.t.Helper()
	got, err := m.Status(m.t.Context(), &agentv1.StatusRequest{})
	if err != nil {
		m.t.Fatal(err)
	}
	return got
}

func (m *machine) container(name string) *agentv1.Container {
	m.t.Helper()
	for _, one := range m.status().GetContainers() {
		if one.GetName() == name {
			return one
		}
	}
	m.t.Fatalf("no container %s", name)
	return nil
}

func (m *machine) until(what string, is func() bool) {
	m.t.Helper()
	for end := time.Now().Add(20 * time.Second); !is(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			log, _ := os.ReadFile(RunDir + "/agent.log")
			m.t.Fatalf("not %s: %v\n%s", what, m.status(), log)
		}
	}
}

func (m *machine) runs(name string) func() bool {
	return func() bool {
		runs := m.container(name).GetRuns()
		return len(runs) > 0 && runs[len(runs)-1].GetEndedUnixMs() == 0
	}
}

func (m *machine) held(name string) func() bool {
	return func() bool { return m.container(name).GetHeld() }
}

// inPod is the agent's program as init starts it: for the main command, and for the controller's Exec. Exec's is in the
// main container's PID namespace, where the processes of the others are not seen.
func (m *machine) inPod(args ...string) *exec.Cmd {
	program := []string{"--mount=/proc/" + strconv.Itoa(m.pod.Process.Pid) + "/ns/mnt", "--wdns=/"}
	if args[0] == agentv1.CommandEnter && args[1] != "--container=main" {
		program = append(program, "unshare", "--pid", "--fork", "--kill-child", "--mount-proc")
	}
	return exec.Command("nsenter", append(append(program, m.agent), args...)...)
}

func (m *machine) run(args ...string) (string, int) {
	command := m.inPod(args...)
	command.Env = []string{"PATH=/usr/bin:/bin", "TERM=vt100"}
	out, err := command.CombinedOutput()
	if command.ProcessState == nil {
		m.t.Fatal(err)
	}
	return string(out), command.ProcessState.ExitCode()
}

func (m *machine) enter(container, script string) string {
	m.t.Helper()
	out, code := m.run("enter", "--container="+container, "--", "sh", "-c", script)
	if code != 0 {
		m.t.Errorf("in %s, %q: exit code %d: %s", container, script, code, out)
	}
	return out
}

// log gives the texts of a container's log.
func (m *machine) log(container string, args ...string) (texts string) {
	m.t.Helper()
	out, code := m.run(append([]string{"logs", "--container=" + container}, args...)...)
	if code != 0 {
		m.t.Errorf("logs of %s: exit code %d: %s", container, code, out)
	}
	for line := range strings.Lines(out) {
		if words := strings.SplitN(line, " ", 4); len(words) == 4 {
			texts += words[3]
		}
	}
	return texts
}

func (m *machine) work(name string) string {
	text, _ := os.ReadFile(agentv1.VolumesDir + "/work/" + name)
	return string(text)
}

// pidsOf gives the processes that have words in their command line.
func pidsOf(words string) (pids []int) {
	for _, one := range processes() {
		text, _ := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", one.pid))
		if strings.Contains(string(bytes.ReplaceAll(text, []byte{0}, []byte(" "))), words) && one.pid != os.Getpid() {
			pids = append(pids, one.pid)
		}
	}
	return pids
}

// TestKernelContainers takes a pod with one container of each kind through its life, with agents that are killed at
// each step.
func TestKernelContainers(t *testing.T) {
	const wait = `; while :; do sleep 0.05; done`
	m := newMachine(t, nil,
		agentv1.ConfigContainer{Name: "first", Kind: agentv1.KindInit, Command: []string{`echo first >>/work/order; [ -e /work/tried ] || { : >/work/tried; echo oops >&2; exit 3; }; until [ -e /work/go ]; do sleep 0.05; done`}},
		agentv1.ConfigContainer{Name: "proxy", Kind: agentv1.KindSidecar, AwaitsStart: true, Command: []string{`echo proxy >>/work/order; trap 'echo proxy ends >>/work/order; exit 0' TERM` + wait}},
		agentv1.ConfigContainer{Name: "last", Kind: agentv1.KindInit, Command: []string{`echo last >>/work/order`}},
		agentv1.ConfigContainer{Name: "web", Kind: agentv1.KindApp, StopSignal: "SIGQUIT", Command: []string{`echo web >>/work/order; trap 'echo web ends >>/work/order; exit 4' QUIT` + wait}},
	)
	shim := m.inPod("exec", "--", "sh", "-c", `echo main >>`+agentv1.VolumesDir+`/work/order; trap "echo main ends >>`+agentv1.VolumesDir+`/work/order; exit 5" TERM`+wait)
	shim.Env = []string{"PATH=/usr/bin:/bin", "MAINS_SECRET=x"}
	if err := shim.Start(); err != nil {
		t.Fatal(err)
	}
	ended := make(chan struct{})
	go func() { _ = shim.Wait(); close(ended) }()
	defer func() { _ = shim.Process.Kill(); <-ended }()

	m.until("in its second run", func() bool { return m.container("first").GetRestarts() == 1 && m.runs("first")() })
	if run := m.container("first").GetRuns()[0]; run.GetExitCode() != 3 {
		t.Errorf("the first run: %v", run)
	}
	if got := m.log("first", "--run=-1"); got != "oops\n" {
		t.Errorf("the log of the run before: %q", got)
	}
	pids := pidsOf("run --container=first")
	// Nothing that ends the agent's group, session or cgroup may end a run.
	for _, one := range processes() {
		if one.pid == pids[0] && (one.session != one.pid || one.group != one.pid) {
			t.Errorf("the shim is in the agent's session: %+v", one)
		}
	}
	if text, _ := os.ReadFile(fmt.Sprintf("/proc/%d/cgroup", pids[0])); !strings.HasSuffix(string(text), "/vxlet/shims\n") {
		t.Errorf("the shim is in the cgroup %q", text)
	}
	m.restart()
	time.Sleep(200 * time.Millisecond)
	if now := pidsOf("run --container=first"); len(now) != 1 || !slices.Equal(now, pids) {
		t.Errorf("another agent has the runs %v, and there was %v", now, pids)
	}
	m.stop() // the init container ends while there is no agent
	if err := os.WriteFile(agentv1.VolumesDir+"/work/go", nil, 0o644); err != nil {
		t.Fatal(err)
	}
	time.Sleep(300 * time.Millisecond)
	m.restart()
	m.until("at the sidecar", m.runs("proxy"))
	time.Sleep(200 * time.Millisecond)
	if got := m.work("order"); got != "first\nfirst\nproxy\n" || !strings.Contains(m.status().GetNotReady(), "proxy") {
		t.Errorf("%q has run, and the pod is not ready for %q", got, m.status().GetNotReady())
	}
	if _, err := m.Started(t.Context(), &agentv1.ContainerRequest{Token: "a", Name: "proxy"}); err != nil {
		t.Fatal(err)
	}
	m.until("at the app", m.runs("web"))
	m.until("with the main command", func() bool { return strings.Contains(m.work("order"), "main") })
	order := strings.Fields(m.work("order"))
	slices.Sort(order[4:]) // these start together
	if want := []string{"first", "first", "proxy", "last", "main", "web"}; !slices.Equal(order, want) {
		t.Errorf("the order was %q", order)
	}

	// Mounts are made once, however often the agent and the containers are started.
	before := len(mountpoints())
	m.restart()
	if _, err := m.Kill(t.Context(), &agentv1.KillRequest{Token: "a", Name: "web", GraceMs: 5000}); err != nil {
		t.Fatal(err)
	}
	m.until("started again", func() bool { return m.container("web").GetRestarts() == 1 && m.runs("web")() })
	if run := m.container("web").GetRuns()[0]; run.GetExitCode() != 4 {
		t.Errorf("killed with its own stop signal: %v", run)
	}
	if now := len(mountpoints()); now != before {
		t.Errorf("there are %d mounts and there were %d", now, before)
	}

	for _, pid := range pidsOf("web >>/work/order") {
		if text, _ := os.ReadFile(fmt.Sprintf("/proc/%d/environ", pid)); len(text) == 0 || strings.Contains(string(text), "SECRET") {
			t.Errorf("the container's variables: %q", text)
		}
	}
	// A command that is run for the controller has the container's variables, and not the machine's.
	command := m.inPod("enter", "--container=web", "--", "env")
	command.Env = []string{"PATH=/usr/bin:/bin", "MAINS_SECRET=x", "TERM=vt100", "GIVEN=1"}
	if out, err := command.CombinedOutput(); err != nil || strings.Contains(string(out), "MAINS") || !strings.Contains(string(out), "GIVEN=1\n") || !strings.Contains(string(out), "PATH="+Path+"\n") {
		t.Errorf("%v: %s", err, out)
	}

	answer, err := m.End(t.Context(), &agentv1.EndRequest{Token: "a", GraceMs: 10_000})
	if err != nil || len(answer.GetKilled()) > 0 {
		t.Errorf("end: %v, %v", answer, err)
	}
	if got := m.work("order"); !strings.HasSuffix(got, "proxy ends\n") || !strings.Contains(got, "main ends\n") || strings.Count(got, "web ends\n") != 2 {
		t.Errorf("the order of the end was %q", got)
	}
	status := m.status()
	if !status.GetMainHeld() || status.GetRuns()[0].GetExitCode() != 5 || !m.held("web")() || !m.held("proxy")() {
		t.Errorf("after the end: %v", status)
	}
	m.restart()
	if _, err := m.End(t.Context(), &agentv1.EndRequest{Token: "a", GraceMs: 10_000}); err != nil {
		t.Error(err)
	}
	select {
	case <-ended:
		t.Error("the main command's shim let the machine go")
	case <-time.After(300 * time.Millisecond):
	}
	if n := len(pidsOf("run --container=")); n > 0 || strings.Count(m.work("order"), "\n") != 11 {
		t.Errorf("%d runs go on, and %q has run", n, m.work("order"))
	}
	if out, code := m.run("enter", "--container=web", "--", "true"); code != 126 || !strings.Contains(out, "does not run") {
		t.Errorf("a command in a container that has ended: %d, %s", code, out)
	}
	_ = shim.Process.Signal(unix.SIGTERM) // init stops the machine
	select {
	case <-ended:
	case <-time.After(3 * time.Second):
		t.Error("the shim does not end with the machine")
	}
}

// What a container finds in its root file system, and that no link of its image leads out of it.
func TestKernelContainerRoot(t *testing.T) {
	const volumes = agentv1.VolumesDir
	inspect := agentv1.ConfigContainer{
		Name: "box", Kind: agentv1.KindApp, Command: []string{"while :; do sleep 1; done"}, Workdir: "/srv/app", TerminationLog: "/dev/termination-log",
		Binds: []agentv1.ConfigBind{ // not in their order
			{Path: "/config/one.yaml", From: volumes + "/files/all", SubPath: "one.yaml", ReadOnly: true},
			{Path: "/config", From: volumes + "/files/all", ReadOnly: true},
			{Path: "/made", From: volumes + "/work", SubPath: "a/b"},
			{Path: "/trap/in", From: volumes + "/work"},
			{Path: "/deep/in", From: volumes + "/work"},
			{Path: "/leads", From: volumes + "/work", SubPath: "out"},
		},
	}
	readOnly := inspect
	readOnly.Name, readOnly.ReadOnlyRoot, readOnly.Binds = "closed", true, slices.Clone(inspect.Binds)
	m := newMachine(t, func(m *machine) {
		all := volumes + "/files/all"
		if err := os.MkdirAll(all+"/..data", 0o755); err != nil {
			t.Fatal(err)
		}
		for _, err := range []error{
			os.WriteFile(all+"/..data/one.yaml", []byte("one: 1\n"), 0o440), os.Symlink("..data/one.yaml", all+"/one.yaml"),
			os.MkdirAll("/outside", 0o755), os.WriteFile("/outside/of-the-machine", nil, 0o644),
			// A link in a volume that would lead to the machine's files.
			unixMountWork(), os.Symlink("../../../../outside", volumes+"/work/out"),
		} {
			if err != nil {
				t.Fatal(err)
			}
		}
	}, inspect, readOnly)
	defer os.RemoveAll("/outside")
	for _, name := range []string{"box", "closed"} {
		m.until("running", m.runs(name))
		for script, want := range map[string]string{
			"pwd":                              "/srv/app\n",
			"umask":                            "0022\n",
			"cat /etc/hostname":                "many\n",
			"grep -c many /etc/hosts":          "1\n",
			"grep nameserver /etc/resolv.conf": "nameserver 10.43.0.10\n",
			"cat /config/one.yaml":             "one: 1\n",
			"[ -c /dev/null ] && [ -d /proc/1 ] && [ -d /sys/kernel ] && echo yes": "yes\n",
			"touch /made/x /trap/in/y /deep/in/z /leads/w && ls /trap/in | sort":   "a\nout\noutside\ny\nz\n",
			"ls /outside": "in\n",
			"touch /config/no 2>/dev/null || echo closed": "closed\n",
			"echo shared >/dev/shm/x; cat /dev/shm/x":     "shared\n",
			"echo last >/dev/termination-log; echo $?":    "0\n",
			"id -u; echo $HOME $HOSTNAME $PATH":           "0\n/root many " + Path + "\n",
		} {
			if got := m.enter(name, script); got != want {
				t.Errorf("%s: %q gives %q, want %q", name, script, got, want)
			}
		}
		want := "open\n"
		if name == "closed" {
			want = "closed\n"
			if got := m.enter(name, "grep ' /sys ' /proc/mounts"); !strings.Contains(got, " ro,") {
				t.Errorf("/sys can be written: %q", got)
			}
		}
		for _, at := range []string{"/", "/tmp/", "/etc/", "/run/"} {
			if got := m.enter(name, "{ touch "+at+"new 2>/dev/null && echo open; } || echo closed"); got != want {
				t.Errorf("%s: %s is %q, want %q", name, at, got, want)
			}
		}
	}
	if entries, _ := os.ReadDir("/outside"); len(entries) != 1 {
		t.Errorf("the image's links led to the machine's files: %v", entries)
	}
	if text, _ := os.ReadFile("/dev/shm/x"); string(text) != "shared\n" {
		t.Error("/dev/shm is not the pod's")
	}
	if text, _ := os.ReadFile("/dev/termination-log"); len(text) > 0 {
		t.Errorf("the container's last word is the machine's: %q", text)
	}
	if slices.Contains(mountpoints(), "/dev/termination-log") {
		t.Error("the container's mounts are the machine's too")
	}
	if text, _ := os.ReadFile(ContainerWord("box")); string(text) != "last\n" {
		t.Errorf("the last word: %q", text)
	}

	// The pod's names change in the containers too.
	ip(t, "addr add 10.64.0.61/32 dev eth0")
	ip(t, "addr del "+podAddress+"/32 dev eth0")
	if _, err := initpb.NewGuestClient(m.conn).Hook(t.Context(), &initpb.HookRequest{Moment: initpb.Hook_HOOK_AFTER_WAKE}); err != nil {
		t.Fatal(err)
	}
	if got := m.enter("closed", "grep many /etc/hosts"); got != "10.64.0.61\tmany\n" {
		t.Errorf("after a wake with another address: %q", got)
	}
}

// Init can start each agent in another mount namespace. What was read-only stays so for the next run, also for a command
// that the controller has run from the pod's namespace, and mounts that did not come along are made again.
func TestKernelAgentsInNamespacesOfTheirOwn(t *testing.T) {
	for _, propagation := range []string{"shared", "slave"} {
		t.Run(propagation, func(t *testing.T) {
			m := newMachine(t, func(m *machine) { m.apart = propagation }, agentv1.ConfigContainer{Name: "closed", Kind: agentv1.KindApp, ReadOnlyRoot: true,
				Command: []string{"touch /new 2>/dev/null && echo open || echo closed; [ -e /proc/self ] && [ -s /etc/hosts ] && touch /work/x && echo ready; while :; do sleep 1; done"}})
			for run := range 2 {
				m.until("written", func() bool {
					return m.container("closed").GetRestarts() == uint32(run) && strings.Contains(m.log("closed"), "ready")
				})
				if got := m.log("closed"); got != "closed\nready\n" {
					t.Errorf("run %d: %q", run, got)
				}
				if got := m.enter("closed", "touch /new 2>/dev/null && echo open || echo closed"); got != "closed\n" {
					t.Errorf("run %d: entered, it is %q", run, got)
				}
				if run > 0 {
					break
				}
				// So that the check above can fail: in the pod's namespace itself the disk is not read-only.
				at := agentv1.ContainerRoot("closed") + "/from-the-pod"
				if err := exec.Command("nsenter", "--mount=/proc/"+strconv.Itoa(m.pod.Process.Pid)+"/ns/mnt", "touch", at).Run(); err != nil {
					t.Errorf("the pod's namespace has the change of a mount: %v", err)
				}
				m.restart()
				if _, err := m.Kill(t.Context(), &agentv1.KillRequest{Token: "a", Name: "closed"}); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

// unixMountWork mounts the volume that the agent would make, so that a test can put something in it before.
func unixMountWork() error {
	at := agentv1.VolumesDir + "/work"
	if err := os.MkdirAll(at, 0o777); err != nil {
		return err
	}
	return unix.Mount("tmpfs", at, "tmpfs", 0, "mode=0777")
}

// A disk that is mounted later than the agent looks for it.
// TestKernelEnter runs commands in a container as Exec does it, from another PID namespace.
func TestKernelEnter(t *testing.T) {
	m := newMachine(t, nil, agentv1.ConfigContainer{Name: "web", Kind: agentv1.KindApp, Command: []string{"exec sleep 789"}})
	m.until("running", m.runs("web"))
	if got := m.enter("web", "ps | grep -c '[s]leep 789'"); got != "1\n" {
		t.Errorf("the container's own process is seen %q times", got)
	}
	if out, code := m.run("enter", "--container=web", "--", "sh", "-c", "echo no >&2; exit 7"); code != 7 || out != "no\n" {
		t.Errorf("exit code %d, %q", code, out)
	}
	if out, code := m.run("enter", "--container=web", "--", "/no/such"); code != 127 {
		t.Errorf("a command that is not there: %d, %s", code, out)
	}
	if _, code := m.run("enter", "--container=web", "--", "sh", "-c", "kill -9 $$"); code == 0 {
		t.Error("a command that was killed ended well")
	}

	input := m.inPod("enter", "--container=web", "--", "wc", "-c")
	input.Env, input.Stdin = []string{"PATH=/usr/bin:/bin"}, strings.NewReader(strings.Repeat("x", 300_000))
	if out, err := input.CombinedOutput(); err != nil || strings.TrimSpace(string(out)) != "300000" {
		t.Errorf("what goes in: %v, %s", err, out)
	}

	begin := func(command *exec.Cmd, sleep string) (client int) {
		t.Helper()
		command.Env = []string{"PATH=/usr/bin:/bin"}
		if err := command.Start(); err != nil {
			t.Fatal(err)
		}
		m.until("a command goes on", func() bool {
			for _, pid := range pidsOf(sleep) {
				words, _ := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid))
				if strings.HasPrefix(string(words), m.agent+"\x00enter\x00--container") {
					client = pid
				}
			}
			for _, pid := range pidsOf(sleep) {
				if words, _ := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid)); strings.HasPrefix(string(words), "sleep\x00") {
					return client != 0
				}
			}
			return false
		})
		return client
	}
	gone := func(what, sleep string, command *exec.Cmd) {
		t.Helper()
		m.until(what, func() bool { return len(pidsOf(sleep)) == 0 })
		_ = command.Wait()
	}
	signalled := m.inPod("enter", "--container=web", "--", "sleep", "791")
	_ = unix.Kill(begin(signalled, "sleep 791"), unix.SIGTERM)
	gone("ended by a signal", "sleep 791", signalled)
	left := m.inPod("enter", "--container=web", "--", "sleep", "792")
	_ = unix.Kill(begin(left, "sleep 792"), unix.SIGKILL)
	gone("ended with the one who asked", "sleep 792", left)

	// With a terminal, whose keys go to the command.
	keys, err := os.OpenFile("/dev/ptmx", os.O_RDWR|unix.O_NOCTTY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer keys.Close()
	n, err := unix.IoctlGetInt(int(keys.Fd()), unix.TIOCGPTN)
	if err := errors.Join(err, unix.IoctlSetPointerInt(int(keys.Fd()), unix.TIOCSPTLCK, 0)); err != nil {
		t.Fatal(err)
	}
	screen, err := os.OpenFile(fmt.Sprintf("/dev/pts/%d", n), os.O_RDWR|unix.O_NOCTTY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer screen.Close()
	typed := m.inPod("enter", "--container=web", "--", "sleep", "793")
	typed.Stdin, typed.Stdout, typed.Stderr = screen, screen, screen
	typed.SysProcAttr = &syscall.SysProcAttr{Setsid: true, Setctty: true}
	begin(typed, "sleep 793")
	if _, err := keys.WriteString("\x03"); err != nil {
		t.Fatal(err)
	}
	gone("interrupted from the terminal", "sleep 793", typed)
	if n := len(pidsOf("sleep 789")); n == 0 {
		t.Error("the container did not live through it")
	}
}

// An agent that ends while a command goes on in a container, such as a postStart hook or a session of kubectl exec, does
// not end it for whoever waits for it, nor leave it behind with nobody to end it.
func TestKernelEnterWhileTheAgentStartsAgain(t *testing.T) {
	m := newMachine(t, nil, agentv1.ConfigContainer{Name: "web", Kind: agentv1.KindApp, Command: []string{"exec sleep 789"}})
	m.until("running", m.runs("web"))
	hook := m.inPod("enter", "--container=web", "--", "sh", "-c", "sleep 3; exit 0")
	hook.Env = []string{"PATH=/usr/bin:/bin"}
	left := m.inPod("enter", "--container=web", "--", "sleep", "794")
	left.Env = hook.Env
	for _, one := range []*exec.Cmd{hook, left} {
		if err := one.Start(); err != nil {
			t.Fatal(err)
		}
	}
	m.until("the commands go on", func() bool {
		n := 0
		for _, words := range []string{"sleep 3", "sleep 794"} {
			for _, pid := range pidsOf(words) {
				if text, _ := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid)); strings.HasPrefix(string(text), "sleep\x00") {
					n++
					break
				}
			}
		}
		return n == 2
	})
	m.stop()
	m.start()
	m.configure()
	if err := hook.Wait(); err != nil {
		t.Errorf("a command that ended well: %v", err)
	}
	_ = left.Process.Kill()
	_ = left.Wait()
	m.until("nothing is left of the other", func() bool { return len(pidsOf("sleep 794")) == 0 })
}

func TestKernelContainerWithoutItsDisk(t *testing.T) {
	m := newMachine(t, func(m *machine) {
		if err := unix.Unmount(agentv1.ContainerRoot("late"), unix.MNT_DETACH); err != nil {
			t.Fatal(err)
		}
	}, agentv1.ConfigContainer{Name: "late", Kind: agentv1.KindApp, Command: []string{"sleep 100"}})
	m.until("told", func() bool { return strings.Contains(m.container("late").GetProblem(), "its disk is not mounted") })
	busybox, _ := exec.LookPath("busybox")
	m.disk("late", busybox)
	m.until("running", m.runs("late"))
	m.until("without a problem", func() bool { return m.container("late").GetProblem() == "" })
}

// Two containers and the main one have an image volume, which can only be read, whole and in part. A link in the image
// does not lead out of it, and a part that it does not have is told and not made.
func TestKernelImageVolume(t *testing.T) {
	const model = agentv1.VolumesDir + "/model"
	bind := func(path, sub string) agentv1.ConfigBind {
		return agentv1.ConfigBind{Path: path, From: model, SubPath: sub, Disk: true, Image: true, ReadOnly: true}
	}
	idle := []string{"while :; do sleep 1; done"}
	m := newMachine(t, func(m *machine) {
		if err := errors.Join(os.MkdirAll(model, 0o755), unix.Mount("tmpfs", model, "tmpfs", 0, "mode=0755"), os.MkdirAll(model+"/etc", 0o755),
			os.WriteFile(model+"/data.json", []byte("kitten"), 0o644), os.WriteFile(model+"/run.sh", []byte("#!/bin/sh\necho ran\n"), 0o755),
			os.WriteFile(model+"/etc/release", []byte("files"), 0o644), os.Symlink("/etc", model+"/leads")); err != nil {
			t.Fatal(err)
		}
		group := int64(2000)
		m.config.Version, m.config.FSGroup = agentv1.ConfigVersionImages, &group
		m.config.Binds = []agentv1.ConfigBind{bind("/image-volume", ""), bind("/image-part", "leads")}
	},
		agentv1.ConfigContainer{Name: "one", Kind: agentv1.KindApp, Command: slices.Clone(idle), Binds: []agentv1.ConfigBind{bind("/volume", ""), bind("/part", "etc"), bind("/file", "data.json"), bind("/link", "leads")}},
		agentv1.ConfigContainer{Name: "two", Kind: agentv1.KindApp, Command: slices.Clone(idle), Binds: []agentv1.ConfigBind{bind("/volume", "")}},
		agentv1.ConfigContainer{Name: "lacks", Kind: agentv1.KindApp, Command: slices.Clone(idle), Binds: []agentv1.ConfigBind{bind("/volume", "not/there")}},
	)
	defer func() {
		for _, at := range []string{"/image-volume", "/image-part"} {
			_ = unix.Unmount(at, unix.MNT_DETACH)
			_ = os.Remove(at)
		}
	}()
	m.until("running", m.runs("one"))
	m.until("running", m.runs("two"))
	for _, c := range []struct{ name, script, want string }{
		{"one", "cat /volume/data.json /volume/etc/release /part/release /file /link/release", "kittenfilesfileskittenfiles"},
		{"one", "/volume/run.sh", "ran\n"}, // Kubernetes 1.36 has it no longer without programs
		{"one", "touch /volume/new /part/new 2>/dev/null; echo x 2>/dev/null >/file; ls /volume /part | grep -c new; cat /file", "0\nkitten"},
		{"two", "cat /volume/data.json; touch /volume/new 2>/dev/null || echo closed", "kittenclosed\n"},
	} {
		if got := m.enter(c.name, c.script); got != c.want {
			t.Errorf("%s: %q gives %q, want %q", c.name, c.script, got, c.want)
		}
	}
	m.until("told", func() bool {
		return strings.Contains(m.container("lacks").GetProblem(), `the subPath "not/there" is not in the image`)
	})
	if _, err := os.Stat(model + "/not"); err == nil {
		t.Error("the part was made")
	}
	for at, want := range map[string]string{"/image-volume/data.json": "kitten", "/image-part/release": "files"} {
		if text, err := os.ReadFile(at); err != nil || string(text) != want {
			t.Errorf("the main container has %q at %s, %v", text, at, err)
		}
		if err := os.WriteFile(at, nil, 0o644); !errors.Is(err, unix.EROFS) {
			t.Errorf("the main container wrote to %s: %v", at, err)
		}
	}
	if info, err := os.Stat(model + "/data.json"); err != nil || info.Sys().(*syscall.Stat_t).Gid != 0 {
		t.Errorf("the image's files got the pod's group: %v", err)
	}
}

// Who a container's command is.
func TestKernelContainerUser(t *testing.T) {
	const idle = "; while :; do sleep 1; done"
	secret := agentv1.ContainersDir + "/web/env/KEY"
	who := `id -u; id -g; id -G; echo "$HOME $A $KEY $IP $0"; echo out >/dev/stdout; echo err >/dev/stderr; grep -E "^(Cap|NoNew)" /proc/self/status`
	m := newMachine(t, func(m *machine) {
		if err := os.MkdirAll(filepath.Dir(secret), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(secret, []byte("hunter2"), 0o400); err != nil {
			t.Fatal(err)
		}
	},
		agentv1.ConfigContainer{Name: "all", Kind: agentv1.KindApp, Command: []string{who + idle}},
		agentv1.ConfigContainer{Name: "web", Kind: agentv1.KindApp, User: "web", Groups: []int64{1234}, NoNewPrivileges: true,
			Command: []string{"sh", "-c", who + idle, "at " + agentv1.PodIPHere}, SecretEnv: map[string]string{"KEY": secret},
			Env: map[string]string{"A": "b c", "IP": "http://" + agentv1.PodIPHere}, DropCapabilities: []string{"ALL"}, KeepCapabilities: []string{"NET_BIND_SERVICE"}},
		agentv1.ConfigContainer{Name: "root", Kind: agentv1.KindApp, User: "0:5", Command: []string{who + idle}, DropCapabilities: []string{"ALL"}, KeepCapabilities: []string{"CHOWN"}},
	)
	var full uint64
	text, _ := os.ReadFile("/proc/self/status")
	if found := regexp.MustCompile(`CapBnd:\s*(\w+)`).FindSubmatch(text); found != nil {
		full, _ = strconv.ParseUint(string(found[1]), 16, 64)
	}
	caps := func(permitted, bounding uint64, noNew int) string {
		return fmt.Sprintf("CapInh:\t%016x\nCapPrm:\t%016x\nCapEff:\t%016x\nCapBnd:\t%016x\nCapAmb:\t%016x\nNoNewPrivs:\t%d\n", 0, permitted, permitted, bounding, 0, noNew)
	}
	for name, want := range map[string]string{
		"all":  "0\n0\n0\n/root    sh\nout\nerr\n" + caps(full, full, 0),
		"web":  "33\n34\n34 77 1234\n/srv b c hunter2 http://" + podAddress + " at " + podAddress + "\nout\nerr\n" + caps(0, 1<<10, 1),
		"root": "0\n5\n5\n/root    sh\nout\nerr\n" + caps(1, 1, 0),
	} {
		m.until("running", m.runs(name))
		m.until("written", func() bool { return strings.Contains(m.log(name), "NoNewPrivs") })
		got := m.log(name)
		// Two pipes: what goes to stderr can be in another place.
		if got = strings.Replace(got, "err\n", "", 1); got != strings.Replace(want, "err\n", "", 1) {
			t.Errorf("%s: got\n%swant\n%s", name, got, want)
		}
		// A command that is run for the controller is the same one.
		entered, _, _ := strings.Cut(m.enter(name, "id -u; id -g; id -G; echo $HOME $KEY; grep -E '^(Cap|NoNew)' /proc/self/status"), "\x00")
		lines := strings.SplitN(want, "\n", 4)
		if !strings.HasPrefix(entered, strings.Join(lines[:3], "\n")+"\n") || !strings.HasSuffix(entered, want[strings.Index(want, "CapInh"):]) || name == "web" && !strings.Contains(entered, "/srv hunter2\n") {
			t.Errorf("entered %s as\n%s", name, entered)
		}
	}
	// No capability is in effect there, and a port below 1024 is open to it as in any container.
	if said := m.enter("web", "httpd -f -p 80 & sleep 0.5; kill $! && echo open"); !strings.Contains(said, "open\n") {
		t.Errorf("it cannot listen on port 80: %s", said)
	}
	if text, _ := os.ReadFile(RunDir + "/agent.log"); strings.Contains(string(text), "hunter2") {
		t.Error("the agent's log has the secret")
	}
}

// Commands that cannot be started end as in a shell, and keep the reason.
func TestKernelContainerThatCannotStart(t *testing.T) {
	never := func(name, user string, command ...string) agentv1.ConfigContainer {
		return agentv1.ConfigContainer{Name: name, Kind: agentv1.KindApp, Restart: agentv1.RestartNever, User: user, Command: command}
	}
	m := newMachine(t, nil,
		never("missing", "", "/no/such", "x"), never("text", "", "/etc/passwd", "x"), never("nobody", "none", "true", "x"),
		never("signal", "", "sh", "-c", "kill -SEGV $$"),
	)
	for name, want := range map[string]struct {
		code, signal int32
		message      string
	}{"missing": {127, 0, "/no/such"}, "text": {126, 0, "permission denied"}, "nobody": {126, 0, `no user "none"`}, "signal": {139, 11, ""}} {
		m.until("held", m.held(name))
		if run := m.container(name).GetRuns()[0]; run.GetExitCode() != want.code || run.GetSignal() != want.signal || !strings.Contains(run.GetMessage(), want.message) || run.GetEndedUnixMs() == 0 {
			t.Errorf("%s: %v", name, run)
		}
	}
}

func TestKernelContainerLastWord(t *testing.T) {
	m := newMachine(t, nil, agentv1.ConfigContainer{Name: "word", Kind: agentv1.KindApp, Restart: agentv1.RestartOnFailure, TerminationLog: "/some/word", User: "web",
		Command: []string{"[ -e /work/again ] && exit 0; : >/work/again; yes 12345678 | head -c 9000 >/some/word; printf end >>/some/word; exit 9"}})
	m.until("held", m.held("word"))
	runs := m.container("word").GetRuns()
	if len(runs) != 2 || runs[0].GetExitCode() != 9 || runs[1].GetMessage() != "" {
		t.Fatalf("runs %v", runs)
	}
	if got := runs[0].GetMessage(); len(got) != 4096 || !strings.HasSuffix(got, "end") {
		t.Errorf("%d bytes were kept: %q", len(got), got)
	}
}

// What a container started goes with it, also what left its session, and its limits are the kernel's.
func TestKernelContainerLimits(t *testing.T) {
	m := newMachine(t, nil,
		agentv1.ConfigContainer{Name: "big", Kind: agentv1.KindApp, Restart: agentv1.RestartNever, MemoryBytes: 32 << 20, Command: []string{"setsid sleep 778 & tail /dev/zero; sleep 5"}},
		agentv1.ConfigContainer{Name: "many", Kind: agentv1.KindApp, Restart: agentv1.RestartNever, CPUMillis: 250, Command: []string{"trap '' TERM; setsid sleep 777 & sleep 777 & while :; do sleep 0.1; done"}},
		agentv1.ConfigContainer{Name: "short", Kind: agentv1.KindApp, Restart: agentv1.RestartNever, Command: []string{"setsid sleep 779 & sleep 0.2"}},
	)
	if warnings := m.status().GetWarnings(); slices.Contains(warnings, "the containers run without limits") {
		log, _ := os.ReadFile(RunDir + "/agent.log")
		t.Fatalf("no cgroups here:\n%s", log)
	}
	m.until("held", m.held("big"))
	if run := m.container("big").GetRuns()[0]; run.GetExitCode() != 137 || !run.GetOomKilled() {
		t.Errorf("out of memory: %v", run)
	}
	m.until("running", m.runs("many"))
	if text, _ := os.ReadFile(containerCgroup("many") + "/cpu.max"); string(text) != "25000 100000\n" {
		t.Errorf("cpu.max %q", text)
	}
	// A runtime in the container finds its limits where it looks for them.
	if got := m.enter("many", `own=$(cat /proc/self/cgroup); cat "/sys/fs/cgroup${own#0::}/cpu.max"`); got != "25000 100000\n" {
		t.Errorf("in the container cpu.max is %q", got)
	}
	m.until("with its processes", func() bool { return len(pidsOf("sleep 777")) >= 2 })
	stats, err := m.Stats(t.Context(), &agentv1.StatsRequest{})
	if err != nil || len(stats.GetContainers()) != 3 {
		t.Fatalf("stats %v, %v", stats, err)
	}
	if got := stats.GetContainers()[1]; got.GetName() != "many" || got.GetCpuUsageCoreNanoseconds() == 0 || got.GetMemoryUsageBytes() == 0 || got.GetMemoryRssBytes() == 0 || got.GetMemoryWorkingSetBytes() > got.GetMemoryUsageBytes() {
		t.Errorf("stats %v", got)
	}
	began := time.Now()
	if _, err := m.Kill(t.Context(), &agentv1.KillRequest{Token: "a", Name: "many", GraceMs: 300}); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(began); took < 300*time.Millisecond || took > 3*time.Second {
		t.Errorf("the kill took %v", took)
	}
	if run := m.container("many").GetRuns()[0]; run.GetExitCode() != 137 || run.GetSignal() != 9 || run.GetOomKilled() {
		t.Errorf("killed: %v", run)
	}
	m.until("held", m.held("short"))
	for _, sleep := range []string{"sleep 777", "sleep 778", "sleep 779"} {
		if left := pidsOf(sleep); len(left) > 0 {
			t.Errorf("%s still runs: %v", sleep, left)
		}
	}
}

// Without cgroups there are no limits, but the pod runs and can be ended.
func TestKernelContainersWithoutCgroups(t *testing.T) {
	m := newMachine(t, func(m *machine) {
		if err := os.MkdirAll(RunDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(cgroupDir, nil, 0o644); err != nil { // nothing can be mounted there
			t.Fatal(err)
		}
	}, agentv1.ConfigContainer{Name: "deaf", Kind: agentv1.KindApp, MemoryBytes: 32 << 20, Command: []string{"trap '' TERM; sleep 781 & while :; do sleep 0.1; done"}})
	m.until("running", m.runs("deaf"))
	m.until("with its processes", func() bool { return len(pidsOf("sleep 781")) > 0 })
	if warnings := m.status().GetWarnings(); !slices.Contains(warnings, "the containers run without limits") {
		t.Errorf("warnings %q", warnings)
	}
	if answer, err := m.End(t.Context(), &agentv1.EndRequest{Token: "a", GraceMs: 200}); err != nil || !slices.Equal(answer.GetKilled(), []string{"deaf"}) {
		t.Errorf("%v, %v", answer, err)
	}
	if left := pidsOf("sleep 781"); len(left) > 0 {
		t.Errorf("still runs: %v", left)
	}
}

// A shim that is killed takes its command with it, and the agent starts the container again.
func TestKernelShimIsKilled(t *testing.T) {
	m := newMachine(t, nil, agentv1.ConfigContainer{Name: "web", Kind: agentv1.KindApp, User: "web", Command: []string{"setsid sleep 782 & exec sleep 783"}})
	m.until("running", func() bool { return m.runs("web")() && len(pidsOf("sleep 782")) == 1 })
	old := append(pidsOf("sleep 782"), pidsOf("sleep 783")...)
	for _, pid := range pidsOf("run --container=web") {
		_ = unix.Kill(pid, unix.SIGKILL)
	}
	m.until("started again", func() bool { return m.container("web").GetRestarts() == 1 && m.runs("web")() })
	if run := m.container("web").GetRuns()[0]; run.GetExitCode() != 137 {
		t.Errorf("run %v", run)
	}
	for _, pid := range old {
		if err := unix.Kill(pid, 0); err == nil {
			t.Errorf("the process %d of the run before goes on", pid)
		}
	}
}

// A container that writes more than anybody reads neither waits nor loses a line.
func TestKernelContainerLogs(t *testing.T) {
	const lines = 200_000
	m := newMachine(t, nil, agentv1.ConfigContainer{Name: "loud", Kind: agentv1.KindApp, Restart: agentv1.RestartNever, Command: []string{fmt.Sprintf("seq %d; printf 'no end'", lines)}})
	follower := m.inPod("logs", "--container=loud", "--follow")
	var out bytes.Buffer
	follower.Stdout = &out
	if err := follower.Run(); err != nil { // it ends by itself, with the container
		t.Fatal(err)
	}
	got := strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
	if len(got) != lines+1 {
		t.Fatalf("%d lines, want %d", len(got), lines+1)
	}
	for i, line := range got {
		want := strconv.Itoa(i + 1)
		if i == lines {
			want = "no end"
		}
		words := strings.SplitN(line, " ", 4)
		if len(words) != 4 || words[1] != "stdout" || words[2] != "F" || words[3] != want {
			t.Fatalf("line %d is %q", i, line)
		}
		if _, err := time.Parse(time.RFC3339Nano, words[0]); err != nil {
			t.Fatal(err)
		}
	}
	if got := m.log("loud", "--tail=2"); got != strconv.Itoa(lines)+"\nno end\n" {
		t.Errorf("the last two lines are %q", got)
	}
}

// Whoever follows a log when the pod ends reads the last lines before the machine may be stopped.
func TestKernelLogsAtTheEnd(t *testing.T) {
	m := newMachine(t, nil, agentv1.ConfigContainer{Name: "web", Kind: agentv1.KindApp, Command: []string{`trap 'echo the last; exit 0' TERM; echo up; while :; do sleep 0.02; done`}})
	m.until("running", m.runs("web"))
	follower := m.inPod("logs", "--container=web", "--follow")
	out, err := follower.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := follower.Start(); err != nil {
		t.Fatal(err)
	}
	read := bufio.NewReader(out)
	if line, err := read.ReadString('\n'); err != nil || !strings.HasSuffix(line, " up\n") {
		t.Fatalf("%q, %v", line, err)
	}
	over := make(chan string, 1)
	go func() { rest, _ := io.ReadAll(read); over <- string(rest) }()
	_ = follower.Process.Signal(unix.SIGSTOP) // it is slow
	go func() {
		m.until("ended", func() bool { run := m.container("web").GetRuns(); return len(run) == 1 && run[0].GetEndedUnixMs() > 0 })
		time.Sleep(200 * time.Millisecond)
		_ = follower.Process.Signal(unix.SIGCONT)
	}()
	if _, err := m.End(t.Context(), &agentv1.EndRequest{Token: m.config.Token, GraceMs: 5000}); err != nil {
		t.Fatal(err)
	}
	select {
	case rest := <-over:
		if !strings.HasSuffix(rest, " the last\n") {
			t.Errorf("the rest of the log is %q", rest)
		}
	default:
		t.Error("the pod has ended, and its log is still being read")
	}
	_ = follower.Wait()
}

func TestKernelSignalNumber(t *testing.T) {
	for name, want := range map[string]unix.Signal{"": 15, "SIGQUIT": 3, "quit": 3, "9": 9, "SIGRTMIN+3": 37, "RTMAX-1": 63, "SIGWINCH": 28} {
		if got, err := signalNumber(name); got != want || err != nil {
			t.Errorf("%q: %d, %v", name, got, err)
		}
	}
	for _, name := range []string{"SIGNONE", "0", "99", "SIGRTMIN+99", "SIGRTMINx"} {
		if got, err := signalNumber(name); got != unix.SIGTERM || err == nil {
			t.Errorf("%q: %d, %v", name, got, err)
		}
	}
}

// The main command with what init cannot give it.
func TestKernelManagedMain(t *testing.T) {
	const plain, memory = "/plain dir", "/memory"
	for _, readOnly := range []bool{false, true} {
		t.Run(fmt.Sprintf("read-only root %v", readOnly), func(t *testing.T) {
			m := newMachine(t, func(m *machine) {
				m.config.EmptyDirs = append(m.config.EmptyDirs, agentv1.ConfigEmptyDir{Path: plain}, agentv1.ConfigEmptyDir{Path: memory, Memory: true})
				m.config.TerminationLog = "/last word"
				m.config.Main = &agentv1.ConfigContainer{Name: "main", User: "4242:4243", Groups: []int64{1234}, NoNewPrivileges: true, ReadOnlyRoot: readOnly,
					DropCapabilities: []string{"ALL"}, KeepCapabilities: []string{"NET_RAW"}, StopSignal: "SIGUSR1"}
			})
			defer func() { _ = os.RemoveAll(plain); _ = unix.Unmount(memory, 0); _ = os.Remove("/last word") }()
			// Anyone may write there, so that what refuses it is the mount.
			if err := os.MkdirAll("/open", 0o777); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod("/open", 0o777); err != nil {
				t.Fatal(err)
			}
			_ = os.Chmod("/tmp", 0o1777)
			_ = os.Chmod("/run", 0o777)
			script := `trap 'echo bye >"/last word"; exit 8' USR1; (id -u; id -g; id -G; pwd; echo $HOME $A $1; grep -E "^(Cap|NoNew)" /proc/self/status
				for at in "` + plain + `" ` + memory + ` /dev/shm /open /tmp /run; do touch "$at/new" 2>/dev/null && echo "$at open" || echo "$at closed"; done) >` + memory + `/report; : >` + memory + `/done; while :; do sleep 0.05; done`
			shim := m.inPod("exec", "--managed", "--message=/last word", "--cwd=/usr", "--", "sh", "-c", script, "sh", "at "+agentv1.PodIPHere)
			shim.Env = []string{"PATH=/usr/bin:/bin", "A=" + agentv1.PodIPHere, "HOME=/root"}
			shim.Stderr = os.Stderr
			if err := shim.Start(); err != nil {
				t.Fatal(err)
			}
			ended := make(chan struct{})
			go func() { _ = shim.Wait(); close(ended) }()
			defer func() { _ = shim.Process.Kill(); <-ended }()
			m.until("written", func() bool { _, err := os.Stat(memory + "/done"); return err == nil })
			report, _ := os.ReadFile(memory + "/report")
			closed := "open"
			if readOnly {
				closed = "closed"
			}
			identity := "4242\n4243\n1234 4243\n"
			caps := fmt.Sprintf("CapInh:\t%016x\nCapPrm:\t%016x\nCapEff:\t%016x\nCapBnd:\t%016x\nCapAmb:\t%016x\nNoNewPrivs:\t1\n", 0, 0, 0, 1<<13, 0)
			want := identity + "/usr\n/ " + podAddress + " at " + podAddress + "\n" + caps +
				plain + " open\n" + memory + " open\n/dev/shm open\n/open " + closed + "\n/tmp " + closed + "\n/run " + closed + "\n"
			if got := strings.Replace(string(report), "4243 1234\n", "1234 4243\n", 1); got != want {
				t.Errorf("got\n%swant\n%s", got, want)
			}
			if err := os.WriteFile("/open/of-the-machine", nil, 0o644); err != nil {
				t.Errorf("the machine itself can no longer write: %v", err)
			}

			// A command for the controller sees what the main command sees.
			got := strings.Replace(m.enter("main", `id -u; id -g; id -G; grep -E "^(Cap|NoNew)" /proc/self/status; touch /open/x 2>/dev/null && echo open || echo closed`), "4243 1234\n", "1234 4243\n", 1)
			if got != identity+caps+closed+"\n" {
				t.Errorf("entered as\n%s", got)
			}
			if out, code := m.run("enter", "--container=main", "--", "/no/such"); code != 127 {
				t.Errorf("a command that is not there: %d, %s", code, out)
			}

			if _, err := m.Kill(t.Context(), &agentv1.KillRequest{Token: "a", GraceMs: 5000}); err != nil {
				t.Fatal(err)
			}
			<-ended
			if run := m.status().GetRuns()[0]; run.GetExitCode() != 8 || run.GetMessage() != "bye\n" || shim.ProcessState.ExitCode() != 8 {
				t.Errorf("the run %v, and the shim ended with %d", run, shim.ProcessState.ExitCode())
			}
			if out, code := m.run("exec", "--managed", "--", "/no/such"); code != 127 || !strings.Contains(out, "/no/such") {
				t.Errorf("a main command that is not there: %d, %s", code, out)
			}
		})
	}
}

func TestKernelGiveToGroup(t *testing.T) {
	system, _ := rig(t)
	dir := "/given"
	if err := os.MkdirAll(dir+"/a/b", 0o700); err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	secret := dir + "/a/secret"
	for _, err := range []error{
		os.WriteFile(dir+"/a/b/file", nil, 0o600), os.WriteFile(dir+"/a/program", nil, 0o600), os.Chmod(dir+"/a/program", 0o711|os.ModeSetuid),
		os.WriteFile("/not-its-own", nil, 0o600), os.Symlink("/not-its-own", dir+"/a/link"),
		os.Mkdir(secret, 0o755), unix.Mount("tmpfs", secret, "tmpfs", 0, "mode=0755"), os.WriteFile(secret+"/file", nil, 0o400),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
	defer unix.Unmount(secret, 0)
	look := func(path string) string {
		info, err := os.Lstat(path)
		if err != nil {
			t.Fatal(err)
		}
		return fmt.Sprintf("%v %d", info.Mode(), info.Sys().(*syscall.Stat_t).Gid)
	}
	if err := system.GiveToGroup(dir, 2000, true); err != nil {
		t.Fatal(err)
	}
	for path, want := range map[string]string{
		dir: "dgrwxrwx--- 2000", dir + "/a": "dgrwxrwx--- 2000", dir + "/a/b": "dgrwxrwx--- 2000", dir + "/a/b/file": "-rw-rw---- 2000", dir + "/a/program": "urwxrwx--x 2000",
		"/not-its-own": "-rw------- 0", secret: "drwxr-xr-x 0", secret + "/file": "-r-------- 0",
	} {
		if got := look(path); got != want {
			t.Errorf("%s is %s, want %s", path, got, want)
		}
	}
	if err := os.WriteFile(dir+"/later", nil, 0o600); err != nil {
		t.Fatal(err)
	}
	_ = os.Chown(dir+"/later", 0, 0)
	if err := system.GiveToGroup(dir, 2000, true); err != nil || !strings.HasSuffix(look(dir+"/later"), " 0") {
		t.Errorf("the top was right, and yet: %s, %v", look(dir+"/later"), err)
	}
	if err := system.GiveToGroup(dir, 2000, false); err != nil || !strings.HasSuffix(look(dir+"/later"), " 2000") {
		t.Errorf("always is always: %s, %v", look(dir+"/later"), err)
	}
}

// terminal gives a command a terminal, and what types on it and what it shows.
func terminal(t *testing.T, command *exec.Cmd) (keys *os.File, shown func() string) {
	t.Helper()
	keys, err := os.OpenFile("/dev/ptmx", os.O_RDWR|unix.O_NOCTTY, 0)
	if err != nil {
		t.Fatal(err)
	}
	n, err := unix.IoctlGetInt(int(keys.Fd()), unix.TIOCGPTN)
	if err := errors.Join(err, unix.IoctlSetPointerInt(int(keys.Fd()), unix.TIOCSPTLCK, 0), unix.IoctlSetWinsize(int(keys.Fd()), unix.TIOCSWINSZ, &unix.Winsize{Col: 91, Row: 17})); err != nil {
		t.Fatal(err)
	}
	screen, err := os.OpenFile(fmt.Sprintf("/dev/pts/%d", n), os.O_RDWR|unix.O_NOCTTY, 0)
	if err != nil {
		t.Fatal(err)
	}
	command.Stdin, command.Stdout, command.Stderr = screen, screen, screen
	command.SysProcAttr = &syscall.SysProcAttr{Setsid: true, Setctty: true}
	var mu sync.Mutex
	var all []byte
	go func() {
		buffer := make([]byte, 4096)
		for {
			n, err := keys.Read(buffer)
			mu.Lock()
			all = append(all, buffer[:n]...)
			mu.Unlock()
			if err != nil {
				return
			}
		}
	}()
	t.Cleanup(func() { screen.Close(); keys.Close() })
	return keys, func() string { mu.Lock(); defer mu.Unlock(); return string(all) }
}

// What kubectl debug -it does: a container that comes to a machine with one container only, with a terminal, to which
// somebody attaches.
func TestKernelEphemeral(t *testing.T) {
	m := newMachine(t, nil)
	busybox, _ := exec.LookPath("busybox")
	add := func(one agentv1.ConfigContainer) {
		m.disk(one.Name, busybox)
		one.Kind, one.Restart = agentv1.KindEphemeral, agentv1.RestartNever
		m.config.Ephemeral = append(m.config.Ephemeral, one)
		m.configure()
	}
	add(agentv1.ConfigContainer{Name: "debugger", Command: []string{"sh"}, Stdin: true, TTY: true, User: "web"})
	m.until("running", m.runs("debugger"))

	attached := m.inPod("attach", "--container=debugger", "--stdin")
	attached.Env = []string{"PATH=/usr/bin:/bin"}
	keys, shown := terminal(t, attached)
	if err := attached.Start(); err != nil {
		t.Fatal(err)
	}
	_, _ = keys.WriteString("echo $TERM $((40+2)); id -u; test -w /dev/stdout && echo writable\n")
	m.until("answered", func() bool {
		return strings.Contains(shown(), "xterm 42") && strings.Contains(shown(), "33\r\n") && strings.Contains(shown(), "writable\r\n")
	})
	_, _ = keys.WriteString("sleep 795\n")
	m.until("at work", func() bool { return len(pidsOf("sleep 795")) > 0 })
	_, _ = keys.WriteString("\x03")
	m.until("interrupted", func() bool { return len(pidsOf("sleep 795")) == 0 })
	if out := m.enter("debugger", "echo marco"); out != "marco\n" {
		t.Errorf("a command in it wrote %q", out)
	}
	_, _ = keys.WriteString("exit 4\n")
	if err := attached.Wait(); err != nil {
		t.Errorf("attach ended with %v: %s", err, shown())
	}
	m.until("ended", m.held("debugger"))
	if run := m.container("debugger").GetRuns()[0]; run.GetExitCode() != 4 {
		t.Errorf("the run %v", run)
	}
	if text := m.log("debugger"); !strings.Contains(text, "xterm 42") {
		t.Errorf("logged %q", text)
	}
	if out, code := m.run("attach", "--container=debugger"); code != 1 || !strings.Contains(out, "does not run") {
		t.Errorf("attached to what has ended: %d, %s", code, out)
	}

	// Another one, without a terminal and an input.
	add(agentv1.ConfigContainer{Name: "second", Command: []string{"sh", "-c", "echo polo; exec sleep 796"}})
	m.until("running", m.runs("second"))
	m.restart()
	m.until("running still", m.runs("second"))
	if text := m.log("second"); text != "polo\n" {
		t.Errorf("logged %q", text)
	}
	if n := len(m.container("debugger").GetRuns()); n != 1 {
		t.Errorf("the first one ran %d times", n)
	}
}

// What kubectl run -it does: the main command has the terminal.
func TestKernelMainWithATerminal(t *testing.T) {
	m := newMachine(t, func(m *machine) {
		m.config.Main = &agentv1.ConfigContainer{Name: "main", User: "4242:4243", Stdin: true, StdinOnce: true, TTY: true}
	})
	shim := m.inPod("exec", "--managed", "--hold=ended", "--cwd=/", "--", "sh")
	shim.Env = []string{"PATH=/usr/bin:/bin", "PS1=>"}
	var log lockedText
	shim.Stdout, shim.Stderr = &log, &log
	if err := shim.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = shim.Process.Kill(); _ = shim.Wait() }()
	m.until("running", func() bool { return len(m.status().GetRuns()) == 1 })
	attached := m.inPod("attach", "--container=main", "--stdin")
	attached.Env = []string{"PATH=/usr/bin:/bin"}
	keys, shown := terminal(t, attached)
	if err := attached.Start(); err != nil {
		t.Fatal(err)
	}
	_, _ = keys.WriteString("id -u; tty; stty size\n")
	m.until("answered", func() bool {
		return strings.Contains(shown(), "4242\r\n/dev/pts/") && strings.Contains(shown(), "17 91\r\n")
	})
	_, _ = keys.WriteString("exit 6\n")
	if err := attached.Wait(); err != nil {
		t.Errorf("attach ended with %v: %s", err, shown())
	}
	m.until("ended", func() bool { return m.status().GetMainHeld() })
	if run := m.status().GetRuns()[0]; run.GetExitCode() != 6 {
		t.Errorf("the run %v", run)
	}
	if !strings.Contains(log.String(), "4242\r\n") {
		t.Errorf("virtax has the log %q", log.String())
	}
}

type lockedText struct {
	mu   sync.Mutex
	text strings.Builder
}

func (l *lockedText) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.text.Write(p)
}

func (l *lockedText) String() string { l.mu.Lock(); defer l.mu.Unlock(); return l.text.String() }
