// Package relay copies TCP connections to one target, byte for byte.
//
// vxlet needs it because a virtax machine cannot open a connection to its own
// host: the k3s API server runs in a machine, and vxlet's kubelet server runs on
// the host. A virtax host service is the one address on the host that machines do
// reach, so the relay listens there and dials the host's loopback. TLS passes
// through untouched, between the API server and vxlet.
package relay

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"time"
)

// Defaults for the fields of Relay that are left at zero.
const (
	DefaultDialTimeout  = 5 * time.Second
	DefaultDrainTimeout = 5 * time.Second
	DefaultMaxConns     = 1024
)

const (
	firstBackoff = 5 * time.Millisecond
	mostBackoff  = time.Second
)

// keepAlive finds a dead peer within about a minute. A quiet `kubectl logs -f`
// has no traffic of its own that would show it.
var keepAlive = net.KeepAliveConfig{
	Enable:   true,
	Idle:     30 * time.Second,
	Interval: 10 * time.Second,
	Count:    3,
}

// Relay sends every connection it accepts to Target.
type Relay struct {
	Target      string        // host:port
	DialTimeout time.Duration // for reaching Target
	// DrainTimeout is how long open connections may finish once Serve is told to
	// stop. A log follow or an exec never finishes by itself, so with one open the
	// whole span is used.
	DrainTimeout time.Duration
	// MaxConns is how many connections may be open at once. One over the limit is
	// closed at once: a caller left waiting could not tell why.
	MaxConns int
	// Announce has the target told first where each connection is from and which port it came to (Header).
	Announce bool
	Log      *slog.Logger
}

// Serve relays what ln accepts until ctx ends, then closes ln, lets open
// connections finish for DrainTimeout, and closes the rest. It returns nil after
// such a stop, and an error if ln fails for good before it.
func (r *Relay) Serve(ctx context.Context, ln net.Listener) error {
	log := r.Log
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	slots := make(chan struct{}, orDefault(r.MaxConns, DefaultMaxConns))

	// Connections outlive ctx while they drain, so they have a context of their own.
	conns, closeConns := context.WithCancel(context.WithoutCancel(ctx))
	defer closeConns()
	var open sync.WaitGroup

	stop := context.AfterFunc(ctx, func() { ln.Close() })
	defer stop()
	defer ln.Close()

	var failed error
	backoff := firstBackoff
	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			if errors.Is(err, net.ErrClosed) {
				failed = fmt.Errorf("the listener was closed: %w", err)
				break
			}
			// Most often the process is out of file descriptors, which passes.
			log.Warn("accept failed", "error", err, "retry_in", backoff)
			select {
			case <-time.After(backoff):
			case <-ctx.Done():
			}
			backoff = min(2*backoff, mostBackoff)
			continue
		}
		backoff = firstBackoff

		client, ok := conn.(*net.TCPConn)
		if !ok {
			conn.Close()
			failed = fmt.Errorf("the listener gives %T, not TCP connections", conn)
			break
		}
		select {
		case slots <- struct{}{}:
		default:
			log.Warn("connection refused: too many are open", "client", client.RemoteAddr(), "limit", cap(slots))
			client.Close()
			continue
		}
		open.Go(func() {
			defer func() { <-slots }()
			r.relay(conns, log, client)
		})
	}

	drained := make(chan struct{})
	go func() {
		open.Wait()
		close(drained)
	}()
	select {
	case <-drained:
	case <-time.After(orDefault(r.DrainTimeout, DefaultDrainTimeout)):
		log.Info("closing connections that did not finish", "open", len(slots))
		closeConns()
		<-drained
	}
	return failed
}

// relay carries one connection until both directions end, one fails, or ctx ends.
func (r *Relay) relay(ctx context.Context, log *slog.Logger, client *net.TCPConn) {
	defer client.Close()
	log = log.With("client", client.RemoteAddr())

	dialer := net.Dialer{Timeout: orDefault(r.DialTimeout, DefaultDialTimeout)}
	conn, err := dialer.DialContext(ctx, "tcp", r.Target)
	if err != nil {
		log.Warn("the target cannot be reached", "target", r.Target, "error", err)
		return
	}
	defer conn.Close()
	target := conn.(*net.TCPConn) // the network is "tcp", so it is one

	for _, c := range []*net.TCPConn{client, target} {
		if err := c.SetKeepAliveConfig(keepAlive); err != nil {
			log.Warn("keepalive could not be set", "error", err)
		}
	}
	stop := context.AfterFunc(ctx, func() { abort(client, target) })
	defer stop()
	if r.Announce {
		if _, err := io.WriteString(target, Header(client.RemoteAddr(), client.LocalAddr())); err != nil {
			log.Warn("the target did not take the connection", "target", r.Target, "error", err)
			abort(client)
			return
		}
	}

	log.Debug("connection opened")
	var both sync.WaitGroup
	both.Go(func() { copyOneWay(log, target, client) })
	both.Go(func() { copyOneWay(log, client, target) })
	both.Wait()
	log.Debug("connection closed")
}

// copyOneWay copies src to dst until src has said all it will, then says so to
// dst and leaves the other direction open: an exec whose standard input has ended
// still has output to come.
func copyOneWay(log *slog.Logger, dst, src *net.TCPConn) {
	// Between two TCP connections Linux moves the bytes inside the kernel (splice).
	_, err := io.Copy(dst, src)
	if err == nil {
		err = dst.CloseWrite()
	}
	if err != nil {
		// One side is gone, so the other direction has no use either.
		log.Debug("connection broken", "error", err)
		abort(dst, src)
	}
}

// abort closes connections with a reset, so that a peer never takes a stream
// that was cut short for one that ended.
func abort(conns ...*net.TCPConn) {
	for _, c := range conns {
		_ = c.SetLinger(0) // fails only on a connection that is closed already
		c.Close()
	}
}

func orDefault[T int | time.Duration](given, otherwise T) T {
	if given > 0 {
		return given
	}
	return otherwise
}
