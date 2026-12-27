package guest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	initpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/init"
)

// The tests here change the kernel's and the machine's state, so they run only in the namespaces and
// the throwaway root that test/netns/agent.sh makes. VXLET_AGENT is the agent's binary there.
func rig(t *testing.T) (Linux, string) {
	t.Helper()
	agent := os.Getenv("VXLET_AGENT")
	if agent == "" {
		t.Skip("runs under test/netns/agent.sh")
	}
	return Linux{Nft: FindNft(filepath.Dir(agent)), Device: "eth0"}, agent
}

func ip(t *testing.T, args string) {
	t.Helper()
	if out, err := exec.Command("ip", strings.Fields(args)...).CombinedOutput(); err != nil {
		t.Fatalf("ip %s: %v: %s", args, err, out)
	}
}

// answering is a UDP server that answers with its own name.
func answering(t *testing.T, address, name string) {
	t.Helper()
	conn, err := net.ListenPacket("udp4", address)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	go func() {
		buffer := make([]byte, 100)
		for {
			_, from, err := conn.ReadFrom(buffer)
			if err != nil {
				return
			}
			_, _ = conn.WriteTo([]byte(name), from)
		}
	}()
}

func ask(t *testing.T, conn net.Conn) (string, error) {
	t.Helper()
	_ = conn.SetDeadline(time.Now().Add(time.Second))
	if _, err := conn.Write([]byte("?")); err != nil {
		return "", err
	}
	buffer := make([]byte, 100)
	n, err := conn.Read(buffer)
	return string(buffer[:n]), err
}

// TestKernelLife takes the agent's binary through a pod's life: cold start, Services, a fork, and an agent
// that is killed.
func TestKernelLife(t *testing.T) {
	_, agent := rig(t)
	ip(t, "link add eth0 type dummy")
	defer ip(t, "link del eth0")
	ip(t, "link set eth0 up")
	ip(t, "addr add 10.64.0.10/32 dev eth0")
	ip(t, "route add default dev eth0")
	for _, address := range []string{"10.64.0.21", "10.64.0.22"} {
		ip(t, "addr add "+address+"/32 dev lo")
		defer ip(t, "addr del "+address+"/32 dev lo")
	}
	answering(t, "10.64.0.21:53", "one")
	answering(t, "10.64.0.22:53", "two")

	const socket = "/run/agent-test.sock"
	var process *exec.Cmd
	start := func() {
		process = exec.Command(agent, socket)
		process.Env = []string{"PATH=/usr/bin:/bin"}
		process.Stderr = os.Stderr
		if err := process.Start(); err != nil {
			t.Fatal(err)
		}
	}
	start()
	defer func() { _ = process.Process.Kill(); _ = process.Wait() }()
	conn, err := grpc.NewClient("unix://"+socket, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.WaitForReady(true)))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	init, controller := initpb.NewGuestClient(conn), agentv1.NewAgentClient(conn)
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	configure := func(config agentv1.Config) {
		t.Helper()
		text, _ := json.Marshal(config)
		_, err := init.Configure(ctx, &initpb.ConfigureRequest{Config: string(text)})
		if status.Code(err) == codes.Unavailable { // sent on the connection to the agent that was killed
			_, err = init.Configure(ctx, &initpb.ConfigureRequest{Config: string(text)})
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	apply := func(version uint64, token, endpoint string) {
		t.Helper()
		if _, err := controller.ApplyServices(ctx, table(version, token, endpoint)); err != nil {
			t.Fatal(err)
		}
	}
	state := func() *agentv1.PodStatus {
		t.Helper()
		got, err := controller.Status(ctx, &agentv1.StatusRequest{})
		if err != nil {
			t.Fatal(err)
		}
		return got
	}

	// The shim holds the main command back until the first table is in force.
	configure(configOf("source", sourceUID, "a", 1))
	shim := exec.Command(agent, "exec", "--", "sh", "-c", "echo started as $0 $1", "x", "y")
	written, _ := shim.StdoutPipe()
	if err := shim.Start(); err != nil {
		t.Fatal(err)
	}
	wrote := make(chan string, 1)
	go func() { out, _ := io.ReadAll(written); wrote <- string(out) }()
	select {
	case out := <-wrote:
		t.Fatalf("the main command did not wait, and wrote %q", out)
	case <-time.After(200 * time.Millisecond):
	}
	apply(1, "a", "10.64.0.21")
	out := <-wrote
	if err := shim.Wait(); err != nil || out != "started as x y\n" {
		t.Errorf("the shim: %q, %v", out, err)
	}
	if name, _ := os.Hostname(); name != "source" {
		t.Errorf("the host name is %q", name)
	}

	// One UDP socket, as a resolver keeps it: when its endpoint is replaced it must go to the new one.
	resolver, err := net.Dial("udp4", "10.43.0.10:53")
	if err != nil {
		t.Fatal(err)
	}
	defer resolver.Close()
	if got, err := ask(t, resolver); got != "one" {
		t.Errorf("the Service answered %q, %v", got, err)
	}
	apply(2, "a", "10.64.0.22")
	if got, err := ask(t, resolver); got != "two" {
		t.Errorf("after its endpoint was replaced the Service answered %q, %v", got, err)
	}

	// An agent that is killed: the next one takes up the table and the identity.
	_ = process.Process.Kill()
	_ = process.Wait()
	start()
	configure(configOf("source", sourceUID, "a", 1))
	if got := state(); got.TableVersion != 2 || got.Generation != 1 || !got.Reidentified {
		t.Errorf("after a restart: %v", got)
	}
	if got, err := ask(t, resolver); got != "two" {
		t.Errorf("after a restart the Service answered %q, %v", got, err)
	}

	// A fork, as init makes one: a new address on the same device, and then the hook.
	if _, err := init.Hook(ctx, &initpb.HookRequest{Moment: initpb.Hook_HOOK_BEFORE_CAPTURE}); err != nil {
		t.Fatal(err)
	}
	ip(t, "addr del 10.64.0.10/32 dev eth0")
	ip(t, "addr add 10.64.0.33/32 dev eth0")
	began := time.Now()
	if _, err := init.Hook(ctx, &initpb.HookRequest{Moment: initpb.Hook_HOOK_AFTER_START_FROM_POINT}); err != nil {
		t.Fatal(err)
	}
	t.Logf("the after-start-from-point hook took %v", time.Since(began))
	if state().Reidentified {
		t.Error("the fork still has its source's identity")
	}
	configure(configOf("fork", forkUID, "b", 2))
	to := identityOf("fork", forkUID, "b", 2)
	to.OnFork = `echo "$VXLET_POD_NAME at $VXLET_POD_IP from $VXLET_FORKED_FROM"`
	answer, err := controller.Reidentify(ctx, to)
	if err != nil || answer.OnForkOutput != "fork at 10.64.0.33 from source\n" {
		t.Fatalf("reidentify: %v, %v", answer, err)
	}
	t.Logf("Reidentify took %d µs with its on-fork command", answer.TookUs)
	if name, _ := os.Hostname(); name != "fork" {
		t.Errorf("the host name is %q", name)
	}
	if hosts, _ := os.ReadFile("/etc/hosts"); !strings.Contains(string(hosts), "10.64.0.33\tfork\n") {
		t.Errorf("/etc/hosts:\n%s", hosts)
	}
	got := state()
	t.Logf("warnings on this kernel: %q", got.Warnings)
	for _, warning := range got.Warnings {
		if warning != "sock_destroy unavailable" { // WSL's kernel is built without it
			t.Errorf("unexpected warning %q", warning)
		}
	}
	if log, _ := os.ReadFile(RunDir + "/agent.log"); !strings.Contains(string(log), `"boottime_ns":`) || strings.Contains(string(log), `"a"`) {
		t.Errorf("the agent's log:\n%s", log)
	}
	stats, err := controller.Stats(ctx, &agentv1.StatsRequest{})
	if err != nil || stats.CpuUsageCoreNanoseconds == 0 || stats.MemoryWorkingSetBytes == 0 || stats.FsCapacityBytes == 0 || stats.Processes == 0 {
		t.Errorf("stats %v, %v", stats, err)
	}
}

// TestKernelSockets finds the sockets of one address among others, IPv4 ones of an IPv6 server too, and
// ends them where the kernel can.
func TestKernelSockets(t *testing.T) {
	system, _ := rig(t)
	ip(t, "addr add 10.64.0.40/32 dev lo")
	defer ip(t, "addr del 10.64.0.40/32 dev lo")
	server, err := net.Listen("tcp", "[::]:7000") // both families, as Go, Java and Node servers do
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	for _, from := range []string{"10.64.0.40", "127.0.0.1"} {
		dialer := net.Dialer{LocalAddr: &net.TCPAddr{IP: net.ParseIP(from)}}
		client, err := dialer.Dial("tcp4", "10.64.0.40:7000")
		if err != nil {
			t.Fatal(err)
		}
		defer client.Close()
		accepted, err := server.Accept()
		if err != nil {
			t.Fatal(err)
		}
		defer accepted.Close()
	}
	n, err := openNetlink(unix.NETLINK_SOCK_DIAG)
	if err != nil {
		t.Fatal(err)
	}
	defer n.close()
	address := netip.MustParseAddr("10.64.0.40")
	found, err := n.socketsOf(address)
	if err != nil {
		t.Fatal(err)
	}
	families := map[uint8]int{}
	for _, socket := range found {
		families[socket.family]++
	}
	// One client from the address, and the two connections the server accepted on it.
	if families[unix.AF_INET] != 1 || families[unix.AF_INET6] != 2 {
		t.Errorf("found %v, want 1 IPv4 and 2 IPv6 sockets", families)
	}
	switch destroyed, err := system.DestroySockets(address); {
	case errors.Is(err, unix.EOPNOTSUPP):
		t.Log("NOT TESTED: this kernel cannot destroy sockets")
	case err != nil || destroyed == 0:
		t.Errorf("destroyed %d, %v", destroyed, err)
	default:
		if left, _ := n.socketsOf(address); len(left) > 0 {
			t.Errorf("%d sockets are left", len(left))
		}
	}
}

// TestKernelSilence shows that nothing leaves from the address a machine had, a reset included, by the
// guard and by silence. It shows as well that the check can fail: with neither, the peer sees the reset
// while the address is there.
func TestKernelSilence(t *testing.T) {
	system, _ := rig(t)
	const old, peerAddress = "10.64.0.50", "10.64.0.51"
	ip(t, "addr add "+peerAddress+"/32 dev lo")
	defer ip(t, "addr del "+peerAddress+"/32 dev lo")
	// Packets from an address that is gone are dropped by routing on most paths too. The rules alone are to be
	// seen here, so for silence the address stays.
	server, err := net.Listen("tcp4", peerAddress+":7001")
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	for _, c := range []struct {
		name, rules string
		gone, reset bool
	}{
		{"no rule", "", false, true},
		{"the guard, in the machine itself", guard, false, true},
		{"the guard, in a fork", guard, true, false},
		{"silence", silence("10.64.0.49", old), false, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			ip(t, "addr add "+old+"/32 dev lo")
			dialer := net.Dialer{LocalAddr: &net.TCPAddr{IP: net.ParseIP(old)}}
			client, err := dialer.Dial("tcp4", peerAddress+":7001")
			if err != nil {
				t.Fatal(err)
			}
			peer, err := server.Accept()
			if err != nil {
				t.Fatal(err)
			}
			defer peer.Close()
			if c.rules != "" {
				if err := system.NFT(t.Context(), c.rules); err != nil {
					t.Fatal(err)
				}
				defer system.NFT(context.Background(), "delete table ip vxlet-fork\n")
			}
			if c.gone {
				ip(t, "addr del "+old+"/32 dev lo")
			} else {
				defer ip(t, "addr del "+old+"/32 dev lo")
			}
			_ = client.(*net.TCPConn).SetLinger(0) // closing sends a reset, as destroying does
			client.Close()
			_ = peer.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
			_, err = peer.Read(make([]byte, 1))
			if reset := errors.Is(err, syscall.ECONNRESET); reset != c.reset {
				t.Errorf("the peer saw %v", err)
			}
		})
	}
}

// TestKernelGuard counts what the guard drops, since routing would hide a rule that does nothing.
func TestKernelGuard(t *testing.T) {
	system, _ := rig(t)
	if err := system.NFT(t.Context(), strings.Replace(guard, "local drop", "local counter drop", 1)); err != nil {
		t.Fatal(err)
	}
	defer system.NFT(context.Background(), "delete table ip vxlet-fork\n")
	dropped := func() string {
		out, err := exec.Command(system.Nft[0], append(system.Nft[1:len(system.Nft):len(system.Nft)], "list", "table", "ip", "vxlet-fork")...).CombinedOutput()
		if err != nil {
			t.Fatalf("%v: %s", err, out)
		}
		_, after, _ := strings.Cut(string(out), "counter packets ")
		count, _, _ := strings.Cut(after, " ")
		return count
	}
	send := func(from string) {
		t.Helper()
		// IP_TRANSPARENT lets a socket send from an address that is not the machine's.
		control := net.ListenConfig{Control: func(_, _ string, c syscall.RawConn) (err error) {
			_ = c.Control(func(fd uintptr) { err = unix.SetsockoptInt(int(fd), unix.SOL_IP, unix.IP_TRANSPARENT, 1) })
			return err
		}}
		conn, err := control.ListenPacket(t.Context(), "udp4", from+":0")
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		_, _ = conn.WriteTo([]byte("x"), &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 7003})
	}
	send("127.0.0.1")
	if got := dropped(); got != "0" {
		t.Errorf("dropped %q packets of the machine's own", got)
	}
	send("10.64.0.99")
	if got := dropped(); got != "1" {
		t.Errorf("dropped %q packets from an address that is not the machine's, want 1", got)
	}
}

func TestKernelMounts(t *testing.T) {
	system, _ := rig(t)
	image, backing, memory := "/image dir", "/backing", "/memory"
	for _, dir := range []string{image, backing, memory} {
		if err := os.MkdirAll(dir, 0o777); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(image+"/of-the-image", nil, 0o644); err != nil {
		t.Fatal(err)
	}
	for path, from := range map[string]string{image: backing, memory: ""} {
		if system.Mounted(path) {
			t.Errorf("%s is mounted before it is", path)
		}
		if err := system.MountEmpty(path, from, 1<<20); err != nil {
			t.Fatal(err)
		}
		defer unix.Unmount(path, 0)
		has, err := os.ReadDir(path)
		if !system.Mounted(path) || err != nil || len(has) != 0 {
			t.Errorf("%s: mounted %v, holds %v, %v", path, system.Mounted(path), has, err)
		}
	}
	if err := os.WriteFile(memory+"/big", make([]byte, 2<<20), 0o644); !errors.Is(err, unix.ENOSPC) {
		t.Errorf("wrote 2 MiB to a volume of 1 MiB: %v", err)
	}
	// One file of a volume, at a place where it can only be read.
	source, place := memory+"/file", backing+"/file"
	if err := errors.Join(os.Truncate(memory+"/big", 0), os.WriteFile(source, []byte("one"), 0o644), os.WriteFile(place, nil, 0o644), system.Bind(source, place, true)); err != nil {
		t.Fatal(err)
	}
	defer unix.Unmount(place, 0)
	text, err := os.ReadFile(place)
	if !system.Mounted(place) || string(text) != "one" || err != nil {
		t.Errorf("the file has %q there, %v", text, err)
	}
	if err := os.WriteFile(place, []byte("two"), 0o644); !errors.Is(err, unix.EROFS) {
		t.Errorf("wrote where it can only be read: %v", err)
	}
	if err := os.WriteFile(source, []byte("two"), 0o644); err != nil {
		t.Errorf("the volume itself can no longer be written: %v", err)
	}
	if err := system.Sync(); err != nil {
		t.Error(err)
	}
}

// virtax runs the agent in another mount namespace than the pod's processes, and that one gets what is mounted in the
// agent's. What a mount is changed to after that stays unknown there.
func TestKernelReadOnlyInThePodsNamespace(t *testing.T) {
	system, _ := rig(t)
	top := "/shared"
	if err := errors.Join(os.MkdirAll(top, 0o755), unix.Mount("tmpfs", top, "tmpfs", 0, ""), unix.Mount("", top, "", unix.MS_SHARED, "")); err != nil {
		t.Fatal(err)
	}
	defer unix.Unmount(top, unix.MNT_DETACH)
	for _, dir := range []string{"/volume", "/read", "/write"} {
		if err := os.Mkdir(top+dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	pod := exec.Command("unshare", "--mount", "--propagation", "slave", "sh", "-c", "echo there; exec sleep 60")
	said, err := pod.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := pod.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = pod.Process.Kill(); _ = pod.Wait() }()
	if _, err := said.Read(make([]byte, 6)); err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(system.Bind(top+"/volume", top+"/read", true), system.Bind(top+"/volume", top+"/write", false)); err != nil {
		t.Fatal(err)
	}
	inPod := fmt.Sprintf("/proc/%d/root%s", pod.Process.Pid, top)
	if err := os.WriteFile(inPod+"/write/file", []byte("x"), 0o644); err != nil {
		t.Errorf("the volume cannot be written: %v", err)
	}
	if text, err := os.ReadFile(inPod + "/read/file"); string(text) != "x" {
		t.Errorf("the other place has %q, %v", text, err)
	}
	if err := os.WriteFile(inPod+"/read/file", nil, 0o644); !errors.Is(err, unix.EROFS) {
		t.Errorf("wrote where it can only be read: %v", err)
	}
}

// A volume of files hides what the image has at its place and can only be read there. Init replaces a file by a rename,
// which shows, and another volume can be inside.
func TestKernelFilesOfAVolume(t *testing.T) {
	system, _ := rig(t)
	from, inner := agentv1.FilesDir+"/main/test", agentv1.FilesDir+"/main/inner"
	const at = "/etc/of the image"
	if err := errors.Join(os.MkdirAll(from, 0o755), os.MkdirAll(inner, 0o755), os.MkdirAll(at, 0o755),
		os.WriteFile(at+"/default.conf", nil, 0o644), os.WriteFile(from+"/ours", []byte("one"), 0o400), os.WriteFile(inner+"/file", []byte("in"), 0o644)); err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(agentv1.FilesDir)
	s := New(Options{System: system})
	defer s.Close()
	config := &agentv1.Config{Binds: []agentv1.ConfigBind{{Path: at + "/x/y", From: inner, ReadOnly: true}, {Path: at, From: from, ReadOnly: true}}}
	defer unix.Unmount(at, unix.MNT_DETACH)
	for range 2 {
		if err := s.mountVolumes(config); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := os.Stat(at + "/default.conf"); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the image's file is still there: %v", err)
	}
	if err := os.WriteFile(at+"/new", nil, 0o644); !errors.Is(err, unix.EROFS) {
		t.Errorf("wrote where it can only be read: %v", err)
	}
	if err := errors.Join(os.WriteFile(from+"/.ours", []byte("two"), 0o400), os.Rename(from+"/.ours", from+"/ours")); err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]string{"/ours": "two", "/x/y/file": "in"} {
		if text, err := os.ReadFile(at + name); err != nil || string(text) != want {
			t.Errorf("%s has %q, %v", name, text, err)
		}
	}
	var on unix.Statfs_t
	if err := unix.Statfs(at, &on); err != nil || on.Type != unix.TMPFS_MAGIC {
		t.Errorf("it is not in memory: %v", err)
	}
}

func TestKernelShell(t *testing.T) {
	system, _ := rig(t)
	if out, exit, err := system.Shell(t.Context(), "echo $A; exit 4", []string{"A=b"}); string(out) != "b\n" || exit != 4 || err != nil {
		t.Errorf("got %q, %d, %v", out, exit, err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	began := time.Now()
	_, exit, err := system.Shell(ctx, "sleep 77 & sleep 77", []string{"PATH=/usr/bin:/bin"})
	if exit != -1 || !errors.Is(err, context.DeadlineExceeded) || time.Since(began) > 2*time.Second {
		t.Errorf("a command that takes too long: %d, %v, after %v", exit, err, time.Since(began))
	}
	if out, _ := exec.Command("pgrep", "-fx", "sleep 77").Output(); len(out) > 0 {
		t.Errorf("still running: %s", out)
	}
}

// An on-fork command signals the application by the process id that the application itself knows, as kubectl exec does.
func TestKernelShellIsWithTheMainContainer(t *testing.T) {
	system, _ := rig(t)
	at := t.TempDir()
	// Like the shim, it is process 1 there, and called "agent exec": the shell takes the second for the name of its script.
	script := `mount --make-rprivate / && mount -t proc proc /proc
		sh -c 'trap "echo told >told" HUP; echo $$ >pid; while :; do sleep 0.05; done' & wait`
	if err := os.WriteFile(at+"/"+ShimMain, []byte(script), 0o600); err != nil {
		t.Fatal(err)
	}
	main := &exec.Cmd{Path: "/bin/sh", Args: []string{"/there/agent", ShimMain}, Dir: at,
		SysProcAttr: &syscall.SysProcAttr{Cloneflags: syscall.CLONE_NEWPID | syscall.CLONE_NEWNS}}
	if err := main.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = main.Process.Kill(); _ = main.Wait() })
	there := func(name string) bool {
		for end := time.Now().Add(10 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
			if text, _ := os.ReadFile(at + "/" + name); len(text) > 0 {
				return true
			}
		}
		return false
	}
	if !there("pid") {
		t.Fatal("the main command does not run")
	}
	out, exit, err := system.Shell(t.Context(), "kill -HUP $(cat "+at+"/pid) && tr '\\0' ' ' </proc/1/cmdline", []string{"PATH=/usr/bin:/bin"})
	if exit != 0 || err != nil || string(out) != "/there/agent exec " {
		t.Errorf("got %q, %d, %v", out, exit, err)
	}
	if !there("told") {
		t.Error("the signal did not reach the application")
	}
}

// TestKernelPassOn: the kernel forwards, takes the rules of an entry, and keeps nothing of the trial.
func TestKernelPassOn(t *testing.T) {
	system, _ := rig(t)
	if err := system.PassOn(t.Context()); err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]string{"ip_forward": "1", "conf/all/send_redirects": "0", "conf/default/send_redirects": "0"} {
		if text, err := os.ReadFile("/proc/sys/net/ipv4/" + name); err != nil || strings.TrimSpace(string(text)) != want {
			t.Errorf("%s is %q (%v), want %s", name, text, err, want)
		}
	}
	tables, err := exec.Command(system.Nft[0], append(system.Nft[1:], "list", "tables")...).CombinedOutput()
	if err != nil || strings.Contains(string(tables), "trial") {
		t.Errorf("tables: %s (%v)", tables, err)
	}
}
