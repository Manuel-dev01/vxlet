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
	"sync"
	"syscall"

	"github.com/Manuel-dev01/vxlet/internal/relay"
)

// kubeletPort is the port a virtual node's kubelet is reached on.
const kubeletPort = 10250

// relayConfig is the host service's `config` in cluster.toml.
type relayConfig struct {
	// Target is where vxlet's kubelet server listens, such as 127.0.0.1:10250.
	Target string `json:"target"`
	// WakePorts are more ports to listen on, such as 20000-20511, and WakeTarget is where vxlet takes the
	// connections that come to them: those to Services whose pods sleep. Without them there are none.
	WakePorts  string `json:"wake_ports"`
	WakeTarget string `json:"wake_target"`
}

func runRelay(args []string, _, stderr io.Writer) error {
	flags := flag.NewFlagSet("relay", flag.ContinueOnError)
	at := flags.String("listen", "", "the `address` to listen on, without a port: the host service's \"at\"")
	config := flags.String("config", "", "a `file` with the service's config as JSON: {\"target\": \"host:port\"}, and wake_ports and wake_target")
	// virtax gives this to every host service. The relay asks the worker nothing.
	flags.String("worker", "", "the worker's `socket` (accepted and not used)")
	if err := parse(flags, args, stderr); err != nil {
		return err
	}
	listen, err := listenAddress(*at)
	if err != nil {
		return err
	}
	settings, ports, err := readConfig(*config)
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
	var parts sync.WaitGroup
	defer parts.Wait()
	defer stop()
	if ports.Empty() {
		log.Info("no pod can be put to sleep: the config has no wake_ports and wake_target")
	} else if wake, err := listenAll(ctx, listen, ports); err != nil {
		// kubectl and the API server need the rest of the relay, whatever becomes of this part.
		log.Error("no pod can be put to sleep: a port cannot be listened on", "error", err)
	} else {
		log.Info("relaying connections to pods that sleep", "ports", ports, "target", settings.WakeTarget)
		parts.Go(func() {
			err := (&relay.Relay{Target: settings.WakeTarget, Announce: true, Log: log.With("part", "wake")}).Serve(ctx, wake)
			if err != nil {
				log.Error("connections to pods that sleep are not relayed any more", "error", err)
			}
		})
	}
	log.Info("relaying kubelet connections", "version", version, "listen", ln.Addr(), "target", settings.Target)
	if err := (&relay.Relay{Target: settings.Target, Log: log}).Serve(ctx, ln); err != nil {
		return err
	}
	log.Info("stopped")
	return nil
}

// listenAll listens on each port of a range, at the address of the kubelet's.
func listenAll(ctx context.Context, at string, ports relay.PortRange) (net.Listener, error) {
	host, _, err := net.SplitHostPort(at)
	if err != nil {
		return nil, err
	}
	var lc net.ListenConfig
	var all []net.Listener
	for port := int(ports.First); port <= int(ports.Last); port++ {
		ln, err := lc.Listen(ctx, "tcp", net.JoinHostPort(host, strconv.Itoa(port)))
		if err != nil {
			for _, one := range all {
				_ = one.Close()
			}
			return nil, err
		}
		all = append(all, ln)
	}
	return relay.Join(all...), nil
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

func readConfig(path string) (config relayConfig, ports relay.PortRange, err error) {
	bad := func(err error) (relayConfig, relay.PortRange, error) { return relayConfig{}, relay.PortRange{}, err }
	if path == "" {
		return bad(errors.New("--config is missing: give the file that holds the service's config"))
	}
	text, err := os.ReadFile(path)
	if err != nil {
		return bad(err)
	}
	if err := json.Unmarshal(text, &config); err != nil {
		return bad(fmt.Errorf("%s: %w", path, err))
	}
	if config.Target == "" {
		return bad(fmt.Errorf(`%s has no target: set config = { target = "127.0.0.1:10250" } on the host service`, path))
	}
	if !hostPort(config.Target) {
		return bad(fmt.Errorf("%s: target %q is not host:port", path, config.Target))
	}
	if (config.WakePorts == "") != (config.WakeTarget == "") {
		return bad(fmt.Errorf("%s: wake_ports and wake_target go together", path))
	}
	if config.WakePorts == "" {
		return config, ports, nil
	}
	if !hostPort(config.WakeTarget) {
		return bad(fmt.Errorf("%s: wake_target %q is not host:port", path, config.WakeTarget))
	}
	if ports, err = relay.ParsePortRange(config.WakePorts); err != nil {
		return bad(fmt.Errorf("%s: wake_ports: %w", path, err))
	}
	if ports.Has(kubeletPort) {
		return bad(fmt.Errorf("%s: wake_ports has %d in it, the kubelet's", path, kubeletPort))
	}
	return config, ports, nil
}

func hostPort(text string) bool {
	host, port, err := net.SplitHostPort(text)
	n, bad := strconv.ParseUint(port, 10, 16)
	return err == nil && host != "" && bad == nil && n != 0
}
