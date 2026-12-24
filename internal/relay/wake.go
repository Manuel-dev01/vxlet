package relay

import (
	"bufio"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"sync"
)

// maxHeader is the longest line that version 1 of the PROXY protocol allows.
const maxHeader = 107

// ErrHeader says that a connection did not begin with a line of Header's.
var ErrHeader = errors.New("the connection does not begin with a PROXY line")

// Header is the line in front of a connection that the relay announces: version 1 of the PROXY protocol.
func Header(from, to net.Addr) string {
	client, port := addrPort(from), addrPort(to)
	return fmt.Sprintf("PROXY TCP4 %s %s %d %d\r\n", client.Addr(), port.Addr(), client.Port(), port.Port())
}

func addrPort(a net.Addr) netip.AddrPort {
	if tcp, ok := a.(*net.TCPAddr); ok {
		at := tcp.AddrPort()
		return netip.AddrPortFrom(at.Addr().Unmap(), at.Port())
	}
	return netip.AddrPort{}
}

// ReadHeader takes the line of Header off the front of a connection. from is the client, and to what it
// connected to.
func ReadHeader(r *bufio.Reader) (from, to netip.AddrPort, err error) {
	var line []byte
	for len(line) < maxHeader && (len(line) == 0 || line[len(line)-1] != '\n') {
		b, err := r.ReadByte()
		if err != nil {
			return from, to, err
		}
		line = append(line, b)
	}
	text, whole := strings.CutSuffix(string(line), "\r\n")
	words := strings.Split(text, " ")
	if !whole || len(words) != 6 || words[0] != "PROXY" || words[1] != "TCP4" {
		return from, to, ErrHeader
	}
	from, errFrom := netip.ParseAddrPort(net.JoinHostPort(words[2], words[4]))
	to, errTo := netip.ParseAddrPort(net.JoinHostPort(words[3], words[5]))
	if errFrom != nil || errTo != nil {
		return netip.AddrPort{}, netip.AddrPort{}, ErrHeader
	}
	return from, to, nil
}

// PortRange is a range of ports, with both ends. The zero value is none.
type PortRange struct{ First, Last uint16 }

// ParsePortRange reads "20000-20511". An empty text is no port at all.
func ParsePortRange(text string) (PortRange, error) {
	if text == "" {
		return PortRange{}, nil
	}
	low, high, _ := strings.Cut(text, "-")
	first, errFirst := strconv.ParseUint(low, 10, 16)
	last, errLast := strconv.ParseUint(high, 10, 16)
	if errFirst != nil || errLast != nil || first == 0 || last <= first {
		return PortRange{}, fmt.Errorf("%q is not a range of ports such as 20000-20511", text)
	}
	return PortRange{uint16(first), uint16(last)}, nil
}

// Has says whether a port is one of the range.
func (r PortRange) Has(port uint16) bool { return port != 0 && r.First <= port && port <= r.Last }

// Empty says whether there is no port in the range.
func (r PortRange) Empty() bool { return r.First == 0 }

func (r PortRange) String() string { return fmt.Sprintf("%d-%d", r.First, r.Last) }

// joined is several listeners as one, so that one limit holds for all of them.
type joined struct {
	all      []net.Listener
	accepted chan accepted
	closed   chan struct{}
	once     sync.Once
}

type accepted struct {
	conn net.Conn
	err  error
}

// Join makes one listener of several. Its connections say by their LocalAddr which one they came to.
func Join(all ...net.Listener) net.Listener {
	j := &joined{all: all, accepted: make(chan accepted), closed: make(chan struct{})}
	for _, ln := range all {
		go j.accept(ln)
	}
	return j
}

func (j *joined) accept(ln net.Listener) {
	for {
		conn, err := ln.Accept()
		select {
		case j.accepted <- accepted{conn, err}: // after an error Serve waits, and so does this
		case <-j.closed:
			if conn != nil {
				conn.Close()
			}
			return
		}
		if errors.Is(err, net.ErrClosed) {
			return
		}
	}
}

func (j *joined) Accept() (net.Conn, error) {
	select {
	case one := <-j.accepted:
		return one.conn, one.err
	case <-j.closed:
		return nil, net.ErrClosed
	}
}

func (j *joined) Close() error {
	var err error
	j.once.Do(func() {
		close(j.closed)
		for _, ln := range j.all {
			err = errors.Join(err, ln.Close())
		}
	})
	return err
}

// Addr is that of the first listener.
func (j *joined) Addr() net.Addr { return j.all[0].Addr() }
