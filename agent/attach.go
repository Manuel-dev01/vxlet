//go:build linux

package main

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"

	"github.com/Manuel-dev01/vxlet/agent/guest"
	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
)

// A container with an input or a terminal of its own has them from its shim, which reads what it writes in any case. Who
// attaches asks the shim, by a socket that is there as long as the run is. All who are attached see the same output, and
// all their inputs become one, as under a container runtime.

const (
	// slowTime is how long one who is attached may take to read before it is let go. The container waits meanwhile.
	slowTime = 10 * time.Second
	// socketTime is how long an attach waits for the shim of a run that is about to start.
	socketTime = 2 * time.Second
	// maxFrame is the longest text of one message between the two.
	maxFrame = 32 << 10
)

// The kinds of messages: a byte for the kind, four for the length, and the text.
const (
	frameHello  = 'h' // from who attaches, first: "i" when it has an input
	frameInput  = 'i'
	frameEnd    = 'e' // of the input, or of the run
	frameSize   = 's' // of the window: columns and rows
	frameOutput = 'o'
	frameErrors = 'r'
)

func sendFrame(to io.Writer, kind byte, text []byte) error {
	frame := append(binary.BigEndian.AppendUint32([]byte{kind}, uint32(len(text))), text...)
	_, err := to.Write(frame)
	return err
}

func readFrame(from io.Reader) (kind byte, text []byte, err error) {
	var head [5]byte
	if _, err := io.ReadFull(from, head[:]); err != nil {
		return 0, nil, err
	}
	size := binary.BigEndian.Uint32(head[1:])
	if size > maxFrame {
		return 0, nil, fmt.Errorf("a message of %d bytes", size)
	}
	text = make([]byte, size)
	_, err = io.ReadFull(from, text)
	return head[0], text, err
}

// attachSocket is where the shim of a container listens. The main one's has no directory of its own.
func attachSocket(name string, main bool) string {
	if main {
		return root + guest.RunDir + "/attach.sock"
	}
	return root + guest.ContainerDir(name) + "/attach.sock"
}

// console is what a run's command has for its input and outputs: a terminal, or pipes.
type console struct {
	tty, once bool
	input     *os.File // the terminal, or the pipe's end; nil without an input
	output    *os.File
	errors    *os.File // nil with a terminal
	theirs    [3]*os.File

	door *net.UnixListener

	mu    sync.Mutex // of what follows
	conns []*net.UnixConn
	over  bool

	writing sync.Mutex // one input after the other
}

// newConsole makes a run's console, and lets others attach at a socket. An error to do with the socket alone is only
// told: the container can do without.
func newConsole(config agentv1.ConfigContainer, socket string) (_ *console, err error) {
	c := &console{tty: config.TTY, once: config.StdinOnce && !config.TTY}
	defer func() {
		if err != nil {
			c.closeTheirs()
			for _, file := range []*os.File{c.output, c.errors, c.input} {
				file.Close()
			}
		}
	}()
	if c.tty {
		master, slave, err := openTerminal()
		if err != nil {
			return nil, fmt.Errorf("its terminal: %w", err)
		}
		c.output, c.theirs = master, [3]*os.File{slave, slave, slave}
		if config.Stdin {
			c.input = master
		}
	} else {
		if config.Stdin {
			if c.theirs[0], c.input, err = os.Pipe(); err != nil {
				return nil, err
			}
		}
		if c.output, c.theirs[1], err = os.Pipe(); err != nil {
			return nil, err
		}
		if c.errors, c.theirs[2], err = os.Pipe(); err != nil {
			return nil, err
		}
	}
	if err := c.listen(socket); err != nil {
		fmt.Fprintln(os.Stderr, "vxlet-agent: nobody can attach to the container:", err)
	}
	return c, nil
}

// openTerminal makes a new terminal.
func openTerminal() (master, slave *os.File, err error) {
	if master, err = os.OpenFile("/dev/ptmx", os.O_RDWR|unix.O_NOCTTY, 0); err != nil {
		return nil, nil, err
	}
	raw, err := master.SyscallConn()
	if err != nil {
		master.Close()
		return nil, nil, err
	}
	number := 0
	// Not by Fd, which would have a read that waits go on for ever.
	if err1 := raw.Control(func(fd uintptr) {
		if err = unix.IoctlSetPointerInt(int(fd), unix.TIOCSPTLCK, 0); err == nil {
			number, err = unix.IoctlGetInt(int(fd), unix.TIOCGPTN)
		}
		_ = unix.IoctlSetWinsize(int(fd), unix.TIOCSWINSZ, &unix.Winsize{Col: 80, Row: 24})
	}); err1 != nil {
		err = err1
	}
	if err == nil {
		slave, err = os.OpenFile("/dev/pts/"+strconv.Itoa(number), os.O_RDWR|unix.O_NOCTTY, 0)
	}
	if err != nil {
		master.Close()
		return nil, nil, err
	}
	return master, slave, nil
}

// give gives a command the console. A terminal is the command's own, with a session to it.
func (c *console) give(command *exec.Cmd) {
	if c.theirs[0] != nil { // or else its input is empty
		command.Stdin = c.theirs[0]
	}
	command.Stdout, command.Stderr = c.theirs[1], c.theirs[2]
	if c.tty {
		attributes := command.SysProcAttr
		attributes.Setsid, attributes.Setpgid, attributes.Setctty, attributes.Ctty = true, false, true, 0
	}
}

// closeTheirs closes what the command has by now.
func (c *console) closeTheirs() {
	for i, file := range c.theirs {
		if file != nil && (i == 0 || file != c.theirs[0]) {
			file.Close()
		}
	}
	c.theirs = [3]*os.File{}
}

func (c *console) listen(socket string) (err error) {
	if err := os.Remove(socket); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if c.door, err = net.ListenUnix("unix", &net.UnixAddr{Name: socket, Net: "unix"}); err != nil {
		return err
	}
	if err := os.Chmod(socket, 0o600); err != nil {
		c.door.Close()
		return err
	}
	go func() {
		for {
			conn, err := c.door.AcceptUnix()
			if errors.Is(err, net.ErrClosed) {
				return
			} else if err != nil {
				time.Sleep(100 * time.Millisecond)
				continue
			}
			go c.serve(conn)
		}
	}()
	return nil
}

// serve is for one who is attached, until it goes.
func (c *console) serve(conn *net.UnixConn) {
	if uid, err := peer(conn); err != nil || uid != 0 {
		conn.Close()
		return
	}
	_ = conn.SetReadDeadline(time.Now().Add(slowTime))
	kind, hello, err := readFrame(conn)
	if err != nil || kind != frameHello {
		conn.Close()
		return
	}
	_ = conn.SetReadDeadline(time.Time{})
	c.mu.Lock()
	if c.over {
		c.mu.Unlock()
		c.bye(conn)
		return
	}
	c.conns = append(c.conns, conn)
	c.mu.Unlock()
	types := string(hello) == "i"
	for {
		kind, text, err := readFrame(conn)
		switch {
		case err != nil:
			c.drop(conn)
			conn.Close()
			if types && c.once {
				c.endInput()
			}
			return
		case kind == frameInput && c.input != nil:
			c.writing.Lock()
			_, _ = c.input.Write(text) // one who has closed its input wants none
			c.writing.Unlock()
		case kind == frameEnd && types && c.once:
			c.endInput() // and what the command writes then is still for this one
			types = false
		case kind == frameEnd && types:
			// The input stays open for the next, so this one would wait without end.
			c.drop(conn)
			c.bye(conn)
			return
		case kind == frameSize && c.tty && len(text) == 4:
			size := unix.Winsize{Col: binary.BigEndian.Uint16(text), Row: binary.BigEndian.Uint16(text[2:])}
			if raw, err := c.output.SyscallConn(); err == nil {
				_ = raw.Control(func(fd uintptr) { _ = unix.IoctlSetWinsize(int(fd), unix.TIOCSWINSZ, &size) })
			}
		}
	}
}

func (c *console) endInput() {
	c.writing.Lock()
	defer c.writing.Unlock()
	if c.input != nil {
		c.input.Close()
	}
}

func (c *console) drop(conn *net.UnixConn) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.conns = slices.DeleteFunc(c.conns, func(one *net.UnixConn) bool { return one == conn })
}

// bye says that there is no more to come.
func (c *console) bye(conn *net.UnixConn) {
	_ = conn.SetWriteDeadline(time.Now().Add(slowTime))
	_ = sendFrame(conn, frameEnd, nil)
	conn.Close()
}

// told is a reader that also gives all who are attached what is read from it.
type told struct {
	*console
	from io.Reader
	kind byte
}

func (t told) Read(p []byte) (int, error) {
	n, err := t.from.Read(p[:min(len(p), maxFrame)])
	if n > 0 {
		t.mu.Lock()
		conns := slices.Clone(t.conns)
		t.mu.Unlock()
		for _, conn := range conns {
			_ = conn.SetWriteDeadline(time.Now().Add(slowTime))
			if sendFrame(conn, t.kind, p[:n]) != nil {
				t.drop(conn)
				conn.Close()
			}
		}
	}
	return n, err
}

// read has what the command writes go to who is attached and to a log each, and gives what waits for the rest of it once
// the command has ended. Then those who are attached are told so.
func (c *console) read(output, errors func(io.Reader)) (drain func()) {
	c.closeTheirs()
	var reading sync.WaitGroup
	reading.Go(func() { output(told{c, c.output, frameOutput}) })
	if c.errors != nil {
		reading.Go(func() { errors(told{c, c.errors, frameErrors}) })
	}
	return func() {
		if c.door != nil {
			c.door.Close() // with its file
		}
		late := time.AfterFunc(drainTime, func() {
			for _, file := range []*os.File{c.output, c.errors} {
				_ = file.SetReadDeadline(time.Now())
			}
		})
		reading.Wait()
		late.Stop()
		c.mu.Lock()
		c.over = true
		conns := c.conns
		c.conns = nil
		c.mu.Unlock()
		for _, conn := range conns {
			c.bye(conn)
		}
		for _, file := range []*os.File{c.output, c.errors, c.input} {
			file.Close()
		}
	}
}

// attach connects this process with a container's run: see agentv1.CommandAttach.
func attach(args []string) int {
	name, input := "", false
	for _, arg := range args {
		if value, is := strings.CutPrefix(arg, "--container="); is {
			name = value
		} else if arg == "--stdin" {
			input = true
		} else {
			name = ""
			break
		}
	}
	if !guest.ContainerName(name) {
		fmt.Fprintln(os.Stderr, "usage: agent attach --container=NAME [--stdin]")
		return 2
	}
	main, known := guest.ReadMain(root, guest.Linux{}.BootID())
	socket := attachSocket(name, known && main.Container.Name == name)
	conn, err := net.DialUnix("unix", nil, &net.UnixAddr{Name: socket, Net: "unix"})
	for late := time.Now().Add(socketTime); err != nil && time.Now().Before(late); {
		time.Sleep(20 * time.Millisecond)
		conn, err = net.DialUnix("unix", nil, &net.UnixAddr{Name: socket, Net: "unix"})
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "vxlet-agent: the container %s does not run: %v\n", name, err)
		return 1
	}
	defer conn.Close()
	var sending sync.Mutex
	send := func(kind byte, text []byte) error {
		sending.Lock()
		defer sending.Unlock()
		return sendFrame(conn, kind, text)
	}
	hello := []byte(nil)
	if input {
		hello = []byte("i")
	}
	_ = send(frameHello, hello)
	if onTerminal() {
		// The container's terminal does what this one would, such as the echo.
		if was, err := rawTerminal(); err == nil {
			defer func() { _ = unix.IoctlSetTermios(0, unix.TCSETS, was) }()
		}
		sizes := make(chan os.Signal, 1)
		signal.Notify(sizes, unix.SIGWINCH)
		tell := func() {
			if size, err := unix.IoctlGetWinsize(0, unix.TIOCGWINSZ); err == nil && size.Col > 0 && size.Row > 0 {
				_ = send(frameSize, binary.BigEndian.AppendUint16(binary.BigEndian.AppendUint16(nil, size.Col), size.Row))
			}
		}
		tell()
		go func() {
			for range sizes {
				tell()
			}
		}()
	}
	if input {
		go func() {
			buffer := make([]byte, maxFrame)
			for {
				n, err := os.Stdin.Read(buffer)
				if n > 0 && send(frameInput, buffer[:n]) != nil {
					return
				}
				if err != nil {
					_ = send(frameEnd, nil)
					return
				}
			}
		}()
	}
	for {
		kind, text, err := readFrame(conn)
		if err != nil {
			fmt.Fprintln(os.Stderr, "vxlet-agent: the container let go:", err)
			return 1
		}
		switch kind {
		case frameOutput:
			_, err = os.Stdout.Write(text)
		case frameErrors:
			_, err = os.Stderr.Write(text)
		case frameEnd:
			return 0
		}
		if err != nil {
			return 1
		}
	}
}

// rawTerminal has this process's terminal pass everything on as it is, and gives how it was.
func rawTerminal() (*unix.Termios, error) {
	was, err := unix.IoctlGetTermios(0, unix.TCGETS)
	if err != nil {
		return nil, err
	}
	raw := *was
	raw.Iflag &^= unix.IGNBRK | unix.BRKINT | unix.PARMRK | unix.ISTRIP | unix.INLCR | unix.IGNCR | unix.ICRNL | unix.IXON
	raw.Oflag &^= unix.OPOST
	raw.Lflag &^= unix.ECHO | unix.ECHONL | unix.ICANON | unix.ISIG | unix.IEXTEN
	raw.Cflag = raw.Cflag&^(unix.CSIZE|unix.PARENB) | unix.CS8
	raw.Cc[unix.VMIN], raw.Cc[unix.VTIME] = 1, 0
	return was, unix.IoctlSetTermios(0, unix.TCSETS, &raw)
}

// hasConsole says whether a container's run needs one. Any other has its outputs from where they go.
func hasConsole(config agentv1.ConfigContainer) bool { return config.Stdin || config.TTY }

// terminalName is TERM for a command with a terminal, as container runtimes have it.
func terminalName(config agentv1.ConfigContainer) []string {
	if config.TTY {
		return []string{"TERM=xterm"}
	}
	return nil
}
