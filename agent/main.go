//go:build linux

// Command agent is vxlet's guest service. Init runs it in every pod's machine as "agent SOCKET".
//
// "agent exec -- COMMAND ARGS…" is the shim that a pod's main command is started through: it waits until the
// pod has its DNS and its Services, runs the command, and keeps how it ended for the controller.
//
// "agent run" is the same for each of the pod's other containers. The agent starts it, and it starts "agent start",
// which turns into the container's command. "agent enter" and "agent logs" are for the controller's Exec.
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
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"
	"google.golang.org/grpc"

	"github.com/Manuel-dev01/vxlet/agent/guest"
	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
)

// version is set when the binary is built: -ldflags '-X main.version=…'.
var version = "dev"

const (
	// device is the net device that every pod's machine has.
	device = "eth0"
	maxLog = 1 << 20
	// The Service table of a large cluster is more than grpc-go's 4 MiB.
	maxRequest = 64 << 20
)

func main() {
	args := os.Args[1:]
	var err error
	switch {
	case len(args) == 1 && args[0] == "version":
		fmt.Println("vxlet-agent", version)
	case len(args) > 0 && args[0] == guest.ShimMain:
		os.Exit(shim(args[1:]))
	case len(args) > 0 && args[0] == guest.ShimContainer:
		os.Exit(runContainer(args[1:]))
	case len(args) > 0 && args[0] == commandStart:
		os.Exit(becomeContainer(args[1:]))
	case len(args) > 0 && args[0] == agentv1.CommandEnter:
		os.Exit(enter(args[1:]))
	case len(args) > 0 && args[0] == agentv1.CommandLogs:
		os.Exit(logs(args[1:]))
	case len(args) > 0 && args[0] == agentv1.CommandAttach:
		os.Exit(attach(args[1:]))
	case len(args) > 0 && strings.HasPrefix(args[len(args)-1], "/"):
		err = serve(args[len(args)-1]) // init adds the socket as the last argument
	default:
		err = errors.New("usage: agent SOCKET, agent exec [--hold=ended|succeeded] [--message=FILE] [--cwd=DIR] [--managed] -- COMMAND ARGS..., " +
			"agent enter --container=NAME [--cwd=DIR] -- COMMAND ARGS..., agent logs --container=NAME [--run=N] [--tail=N] [--follow], or agent version")
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "vxlet-agent:", err)
		os.Exit(1)
	}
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
		System: guest.Linux{Nft: guest.FindNft(filepath.Dir(self)), Device: device},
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
	context.AfterFunc(ctx, func() { server.Close(); to.Stop() })
	go server.KeepNames(ctx)
	if err := openDoor(ctx, log); err != nil {
		log.Error("no command can be run in the containers besides the main one", "error", err)
	}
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
