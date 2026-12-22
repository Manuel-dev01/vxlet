package relay

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// patience bounds every wait, so that a broken relay fails a test and never hangs it.
const patience = 5 * time.Second

// running is a relay under test. stop ends it and returns what Serve returned.
type running struct {
	addr string
	stop func() error
}

func start(t *testing.T, r *Relay) running {
	t.Helper()
	return startOn(t, r, listen(t))
}

func startOn(t *testing.T, r *Relay, ln net.Listener) running {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() { served <- r.Serve(ctx, ln) }()
	stop := sync.OnceValue(func() error {
		cancel()
		select {
		case err := <-served:
			return err
		case <-time.After(patience):
			return errors.New("Serve did not return")
		}
	})
	t.Cleanup(func() {
		if err := stop(); err != nil {
			t.Errorf("Serve: %v", err)
		}
	})
	return running{addr: ln.Addr().String(), stop: stop}
}

func listen(t *testing.T) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return ln
}

// target is a server that runs handle for each connection, then closes it.
func target(t *testing.T, handle func(*net.TCPConn)) string {
	t.Helper()
	ln := listen(t)
	var open sync.WaitGroup
	open.Go(func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			conn.SetDeadline(time.Now().Add(patience))
			open.Go(func() {
				defer conn.Close()
				handle(conn.(*net.TCPConn))
			})
		}
	})
	t.Cleanup(func() {
		ln.Close()
		open.Wait()
	})
	return ln.Addr().String()
}

func echo(c *net.TCPConn) { io.Copy(c, c) }

func dial(t *testing.T, addr string) *net.TCPConn {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, patience)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	conn.SetDeadline(time.Now().Add(patience))
	return conn.(*net.TCPConn)
}

// roundTrip sends text and wants it back, with the connection left open.
func roundTrip(c net.Conn, text string) error {
	if _, err := io.WriteString(c, text); err != nil {
		return err
	}
	got := make([]byte, len(text))
	if _, err := io.ReadFull(c, got); err != nil {
		return err
	}
	if string(got) != text {
		return fmt.Errorf("got %q back, want %q", got, text)
	}
	return nil
}

// noLeaks fails the test if goroutines are left once everything else is cleaned
// up. It must be called first, since cleanups run last to first.
func noLeaks(t *testing.T) {
	t.Helper()
	before := runtime.NumGoroutine()
	t.Cleanup(func() {
		deadline := time.Now().Add(patience)
		for runtime.NumGoroutine() > before {
			if time.Now().After(deadline) {
				stacks := make([]byte, 1<<16)
				t.Errorf("%d goroutines, %d before the test:\n%s", runtime.NumGoroutine(), before,
					stacks[:runtime.Stack(stacks, true)])
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	})
}

func TestBytesBothWays(t *testing.T) {
	noLeaks(t)
	r := start(t, &Relay{Target: target(t, echo)})
	c := dial(t, r.addr)

	sent := make([]byte, 4<<20)
	rand.Read(sent)
	go func() {
		c.Write(sent)
		c.CloseWrite()
	}()
	got, err := io.ReadAll(c)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, sent) {
		t.Fatalf("%d bytes came back and differ from the %d sent", len(got), len(sent))
	}
}

func TestClientHalfClose(t *testing.T) {
	noLeaks(t)
	r := start(t, &Relay{Target: target(t, func(c *net.TCPConn) {
		// Answers only once the client has said all it will.
		all, err := io.ReadAll(c)
		fmt.Fprintf(c, "read %q, %v", all, err)
	})})
	c := dial(t, r.addr)
	io.WriteString(c, "stdin")
	c.CloseWrite()
	got, err := io.ReadAll(c)
	if want := `read "stdin", <nil>`; err != nil || string(got) != want {
		t.Fatalf("got %q, %v; want %q", got, err, want)
	}
}

func TestTargetHalfClose(t *testing.T) {
	noLeaks(t)
	heard := make(chan string, 1)
	r := start(t, &Relay{Target: target(t, func(c *net.TCPConn) {
		io.WriteString(c, "done")
		c.CloseWrite()
		all, _ := io.ReadAll(c)
		heard <- string(all)
	})})
	c := dial(t, r.addr)
	if got, err := io.ReadAll(c); err != nil || string(got) != "done" {
		t.Fatalf("got %q, %v; want the target's words, then its end", got, err)
	}
	io.WriteString(c, "still talking")
	c.CloseWrite()
	select {
	case got := <-heard:
		if got != "still talking" {
			t.Fatalf("after its own half-close the target heard %q", got)
		}
	case <-time.After(patience):
		t.Fatal("after its own half-close the target heard nothing")
	}
}

// A stream the target cut short must not look to the client like one that ended.
func TestResetIsPassedOn(t *testing.T) {
	noLeaks(t)
	r := start(t, &Relay{Target: target(t, func(c *net.TCPConn) {
		io.ReadFull(c, make([]byte, 1))
		c.SetLinger(0)
	})})
	c := dial(t, r.addr)
	io.WriteString(c, "x")
	if _, err := io.ReadAll(c); err == nil {
		t.Fatal("the target reset the connection and the client saw a clean end")
	}
}

func TestTargetDown(t *testing.T) {
	noLeaks(t)
	ln := listen(t)
	addr := ln.Addr().String()
	ln.Close()
	r := start(t, &Relay{Target: addr, DialTimeout: 500 * time.Millisecond})

	c := dial(t, r.addr)
	if _, err := c.Read(make([]byte, 1)); err == nil {
		t.Fatal("the target is down and the client read something")
	} else if e := net.Error(nil); errors.As(err, &e) && e.Timeout() {
		t.Fatal("the target is down and the client was left waiting")
	}

	// The relay goes on: once the target is up, the next connection works.
	up, err := net.Listen("tcp", addr)
	if err != nil {
		t.Skipf("the target's port was taken meanwhile: %v", err)
	}
	defer up.Close()
	go func() {
		if conn, err := up.Accept(); err == nil {
			defer conn.Close()
			io.Copy(conn, conn)
		}
	}()
	c = dial(t, r.addr)
	if err := roundTrip(c, "back"); err != nil {
		t.Fatal(err)
	}
	c.Close()
}

func TestManyAtOnce(t *testing.T) {
	noLeaks(t)
	const clients = 200
	r := start(t, &Relay{Target: target(t, echo), MaxConns: clients})
	var ready, done sync.WaitGroup
	ready.Add(clients)
	for i := range clients {
		c := dial(t, r.addr)
		done.Go(func() {
			// Every connection is open and in use before any may end.
			err := roundTrip(c, fmt.Sprintf("first %d", i))
			ready.Done()
			ready.Wait()
			if err == nil {
				err = roundTrip(c, fmt.Sprintf("second %d", i))
			}
			c.Close()
			if err != nil {
				t.Errorf("client %d: %v", i, err)
			}
		})
	}
	done.Wait()
}

func TestConnectionLimit(t *testing.T) {
	noLeaks(t)
	r := start(t, &Relay{Target: target(t, echo), MaxConns: 1})
	first := dial(t, r.addr)
	if err := roundTrip(first, "in"); err != nil {
		t.Fatal(err)
	}
	if err := roundTrip(dial(t, r.addr), "over"); err == nil {
		t.Fatal("a second connection got through a limit of one")
	}
	if err := roundTrip(first, "still in"); err != nil {
		t.Fatalf("the first connection broke: %v", err)
	}

	// Its place is free again once it ends.
	first.Close()
	for deadline := time.Now().Add(patience); ; time.Sleep(5 * time.Millisecond) {
		c := dial(t, r.addr)
		err := roundTrip(c, "next")
		c.Close()
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("no place came free: %v", err)
		}
	}
}

func TestStopWithNothingOpen(t *testing.T) {
	noLeaks(t)
	r := start(t, &Relay{Target: target(t, echo), DrainTimeout: time.Minute})
	c := dial(t, r.addr)
	if err := roundTrip(c, "hello"); err != nil {
		t.Fatal(err)
	}
	c.Close()
	if err := r.stop(); err != nil {
		t.Fatal(err)
	}
	if c, err := net.DialTimeout("tcp", r.addr, time.Second); err == nil {
		c.Close()
		t.Fatal("the relay still accepts after its stop")
	}
}

func TestStopLetsConnectionsFinish(t *testing.T) {
	noLeaks(t)
	r := start(t, &Relay{Target: target(t, echo), DrainTimeout: time.Minute})
	c := dial(t, r.addr)
	if err := roundTrip(c, "before"); err != nil {
		t.Fatal(err)
	}
	stopped := make(chan error, 1)
	go func() { stopped <- r.stop() }()
	waitRefused(t, r.addr)
	if err := roundTrip(c, "while draining"); err != nil {
		t.Fatalf("an open connection broke while draining: %v", err)
	}
	c.Close()
	if err := <-stopped; err != nil {
		t.Fatal(err)
	}
}

func TestStopCutsWhatDoesNotFinish(t *testing.T) {
	noLeaks(t)
	r := start(t, &Relay{Target: target(t, echo), DrainTimeout: 50 * time.Millisecond})
	c := dial(t, r.addr)
	if err := roundTrip(c, "hello"); err != nil {
		t.Fatal(err)
	}
	if err := r.stop(); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Read(make([]byte, 1)); err == nil || errors.Is(err, io.EOF) {
		t.Fatalf("a connection that was cut ended with %v, want a reset", err)
	}
}

func waitRefused(t *testing.T, addr string) {
	t.Helper()
	for deadline := time.Now().Add(patience); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		c, err := net.DialTimeout("tcp", addr, time.Second)
		if err != nil {
			return
		}
		c.Close()
	}
	t.Fatal("the relay still accepts after its stop")
}

// flaky fails its first accepts, as a process out of file descriptors does.
type flaky struct {
	net.Listener
	left atomic.Int32
}

func (f *flaky) Accept() (net.Conn, error) {
	if f.left.Add(-1) >= 0 {
		return nil, errors.New("too many open files")
	}
	return f.Listener.Accept()
}

func TestAcceptErrorsAreRetried(t *testing.T) {
	noLeaks(t)
	ln := &flaky{Listener: listen(t)}
	ln.left.Store(4)
	r := startOn(t, &Relay{Target: target(t, echo)}, ln)
	if err := roundTrip(dial(t, r.addr), "hello"); err != nil {
		t.Fatal(err)
	}
}

func TestListenerClosedByOthers(t *testing.T) {
	noLeaks(t)
	ln := listen(t)
	ln.Close()
	r := &Relay{Target: "127.0.0.1:1"}
	if err := r.Serve(context.Background(), ln); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("got %v, want net.ErrClosed", err)
	}
}
