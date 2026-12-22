//go:build linux

// Command agent is vxlet's guest service. Init runs it in every pod's machine as "agent SOCKET".
//
// "agent exec -- COMMAND ARGS…" is the shim a pod's main command can be started through: it waits until
// the pod has its DNS and its Services, and becomes the command.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
	"google.golang.org/grpc"

	"github.com/Manuel-dev01/vxlet/agent/guest"
)

// version is set when the binary is built: -ldflags '-X main.version=…'.
var version = "dev"

const (
	shimWait = 5 * time.Second
	maxLog   = 1 << 20
	// The Service table of a large cluster is more than grpc-go's 4 MiB.
	maxRequest = 64 << 20
)

func main() {
	args := os.Args[1:]
	var err error
	switch {
	case len(args) == 1 && args[0] == "version":
		fmt.Println("vxlet-agent", version)
	case len(args) > 0 && args[0] == "exec":
		err = become(args[1:])
	case len(args) > 0 && strings.HasPrefix(args[len(args)-1], "/"):
		err = serve(args[len(args)-1]) // init adds the socket as the last argument
	default:
		err = errors.New("usage: agent SOCKET, agent exec -- COMMAND ARGS..., or agent version")
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "vxlet-agent:", err)
		// As a shell says it: 127 for a command that is not there, 126 for one that cannot be run.
		switch {
		case errors.Is(err, exec.ErrNotFound), errors.Is(err, fs.ErrNotExist):
			os.Exit(127)
		case errors.Is(err, fs.ErrPermission):
			os.Exit(126)
		}
		os.Exit(1)
	}
}

// become waits for the pod to be ready and turns into the command, which keeps the process id, the
// variables and the user. When the pod is not ready in time the command starts all the same.
func become(command []string) error {
	if len(command) > 0 && command[0] == "--" {
		command = command[1:]
	}
	if len(command) == 0 {
		return errors.New("exec was given no command")
	}
	boot := guest.Linux{}.BootID()
	ready := false
	for first := true; !ready && (first || guest.Held("", boot)); first = false {
		ctx, cancel := context.WithTimeout(context.Background(), shimWait)
		ready = guest.WaitReady(ctx, "", boot)
		cancel()
	}
	if !ready {
		fmt.Fprintf(os.Stderr, "vxlet-agent: the pod's DNS and Services were not there after %v; starting anyway\n", shimWait)
	}
	path, err := exec.LookPath(command[0])
	if err != nil {
		return err
	}
	return &fs.PathError{Op: "exec", Path: path, Err: syscall.Exec(path, command, os.Environ())}
}

func serve(socket string) error {
	log := slog.New(boottime{slog.NewJSONHandler(io.MultiWriter(os.Stderr, &logFile{path: guest.RunDir + "/agent.log"}), nil)})
	log.Info("started", "version", version, "pid", os.Getpid(), "capabilities", capabilities())

	// nft is beside this program in the image.
	self, err := os.Executable()
	if err != nil {
		return err
	}
	server := guest.New(guest.Options{
		System: guest.Linux{Nft: guest.FindNft(filepath.Dir(self)), Device: "eth0"},
		Log:    log,
	})

	// An agent that was killed leaves its socket behind.
	if err := os.Remove(socket); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	listener, err := net.Listen("unix", socket)
	if err != nil {
		return err
	}
	to := grpc.NewServer(grpc.MaxRecvMsgSize(maxRequest))
	server.Register(to)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	context.AfterFunc(ctx, to.Stop)
	return to.Serve(listener)
}

// boottime adds the time since the boot to every line. The clock is set anew after a fork and a wake, and
// the main command's start is known by the time since the boot alone.
type boottime struct{ slog.Handler }

func (h boottime) Handle(ctx context.Context, record slog.Record) error {
	var now unix.Timespec
	if unix.ClockGettime(unix.CLOCK_BOOTTIME, &now) == nil {
		record.AddAttrs(slog.Int64("boottime_ns", now.Nano()))
	}
	return h.Handler.Handle(ctx, record)
}

func capabilities() string {
	text, _ := os.ReadFile("/proc/self/status")
	for line := range strings.Lines(string(text)) {
		if value, found := strings.CutPrefix(line, "CapEff:"); found {
			return strings.TrimSpace(value)
		}
	}
	return "unknown"
}

// logFile is a file that starts again when it is full. It is on a tmpfs, so it takes the pod's memory.
type logFile struct {
	path string
	file *os.File
	size int
}

// Write never fails: the log is not worth ending a hook for. slog calls it one at a time.
func (l *logFile) Write(line []byte) (int, error) {
	if l.file == nil || l.size+len(line) > maxLog {
		if l.file != nil {
			l.file.Close()
			l.file = nil
			_ = os.Remove(l.path)
		}
		_ = os.MkdirAll(filepath.Dir(l.path), 0o755)
		file, err := os.OpenFile(l.path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
		if err != nil {
			return len(line), nil
		}
		l.file, l.size = file, 0
		if at, err := file.Stat(); err == nil {
			l.size = int(at.Size())
		}
	}
	n, _ := l.file.Write(line)
	l.size += n
	return len(line), nil
}
