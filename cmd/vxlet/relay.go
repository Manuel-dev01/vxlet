package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/netip"
	"os"
	"os/signal"
	"strconv"
	"syscall"

	"github.com/Manuel-dev01/vxlet/internal/relay"
)

// kubeletPort is the port a virtual node's kubelet is reached on.
const kubeletPort = 10250

// relayConfig is the host service's `config` in cluster.toml.
type relayConfig struct {
	// Target is where vxlet's kubelet server listens, such as 127.0.0.1:10250.
	Target string `json:"target"`
}

func runRelay(args []string, _, stderr io.Writer) error {
	flags := flag.NewFlagSet("relay", flag.ContinueOnError)
	at := flags.String("listen", "", "the `address` to listen on, without a port: the host service's \"at\"")
	config := flags.String("config", "", "a `file` with the service's config as JSON: {\"target\": \"host:port\"}")
	// virtax gives this to every host service. The relay asks the worker nothing.
	flags.String("worker", "", "the worker's `socket` (accepted and not used)")
	if err := parse(flags, args, stderr); err != nil {
		return err
	}
	listen, err := listenAddress(*at)
	if err != nil {
		return err
	}
	target, err := readTarget(*config)
	if err != nil {
		return err
	}

	log := slog.New(slog.NewTextHandler(stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", listen)
	if err != nil {
		return err
	}
	log.Info("relaying kubelet connections", "version", version, "listen", ln.Addr(), "target", target)
	if err := (&relay.Relay{Target: target, Log: log}).Serve(ctx, ln); err != nil {
		return err
	}
	log.Info("stopped")
	return nil
}

func listenAddress(at string) (string, error) {
	if at == "" {
		return "", errors.New("--listen is missing: give the address to listen on")
	}
	addr, err := netip.ParseAddr(at)
	if err != nil {
		return "", fmt.Errorf("--listen=%s is not an IP address without a port", at)
	}
	// Every address of the host would put the relay on its public one too.
	if addr.IsUnspecified() {
		return "", fmt.Errorf("--listen=%s means every address: give the service's own", at)
	}
	return netip.AddrPortFrom(addr, kubeletPort).String(), nil
}

func readTarget(path string) (string, error) {
	if path == "" {
		return "", errors.New("--config is missing: give the file that holds the service's config")
	}
	text, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	var config relayConfig
	if err := json.Unmarshal(text, &config); err != nil {
		return "", fmt.Errorf("%s: %w", path, err)
	}
	if config.Target == "" {
		return "", fmt.Errorf(`%s has no target: set config = { target = "127.0.0.1:10250" } on the host service`, path)
	}
	host, port, err := net.SplitHostPort(config.Target)
	if n, bad := strconv.ParseUint(port, 10, 16); err != nil || host == "" || bad != nil || n == 0 {
		return "", fmt.Errorf("%s: target %q is not host:port", path, config.Target)
	}
	return config.Target, nil
}
