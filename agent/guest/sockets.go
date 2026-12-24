package guest

import (
	"encoding/hex"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"slices"
	"strconv"
	"strings"
)

// visitors counts the TCP connections that others opened to servers in the pod and that are still open. One from the
// pod's own address is its own, such as a probe.
func (s *Server) visitors() (uint32, error) {
	own, err := s.system.Address()
	if err != nil {
		return 0, err
	}
	var sockets []socket
	for _, path := range []string{"/proc/net/tcp", "/proc/net/tcp6"} {
		text, err := os.ReadFile(s.path(path))
		if errors.Is(err, os.ErrNotExist) && path == "/proc/net/tcp6" { // a kernel without IPv6
			break
		}
		if err != nil {
			return 0, err
		}
		more, err := readSockets(string(text))
		if err != nil {
			return 0, fmt.Errorf("%s: %w", path, err)
		}
		sockets = append(sockets, more...)
	}
	return visitorsAmong(sockets, own), nil
}

// The states of a socket in /proc/net/tcp that matter here. In closeWait the client has ended its side, and the
// server may still answer.
const (
	established = "01"
	closeWait   = "08"
	listening   = "0A"
)

type socket struct {
	local, remote netip.AddrPort
	state         string
}

// readSockets reads /proc/net/tcp or tcp6. A file without its heading is not one: nothing was read.
func readSockets(text string) ([]socket, error) {
	lines := strings.Split(strings.TrimSpace(text), "\n")
	if !strings.Contains(lines[0], "local_address") {
		return nil, errors.New("the table has no heading")
	}
	var sockets []socket
	for _, line := range lines[1:] {
		words := strings.Fields(line)
		if len(words) < 4 {
			return nil, errors.New("a line is cut off")
		}
		local, errLocal := hexAddrPort(words[1])
		remote, errRemote := hexAddrPort(words[2])
		if err := errors.Join(errLocal, errRemote); err != nil {
			return nil, err
		}
		sockets = append(sockets, socket{local, remote, words[3]})
	}
	return sockets, nil
}

// hexAddrPort reads an address as the kernel writes it: words of four bytes, each with the last byte first.
func hexAddrPort(text string) (netip.AddrPort, error) {
	address, port, _ := strings.Cut(text, ":")
	raw, err := hex.DecodeString(address)
	number, bad := strconv.ParseUint(port, 16, 16)
	if err != nil || bad != nil || len(raw)%4 != 0 {
		return netip.AddrPort{}, fmt.Errorf("%q is no address", text)
	}
	for word := range slices.Chunk(raw, 4) {
		slices.Reverse(word)
	}
	ip, ok := netip.AddrFromSlice(raw)
	if !ok {
		return netip.AddrPort{}, fmt.Errorf("%q is no address", text)
	}
	return netip.AddrPortFrom(ip.Unmap(), uint16(number)), nil
}

func visitorsAmong(sockets []socket, own netip.Addr) (n uint32) {
	servers := map[uint16]bool{}
	for _, one := range sockets {
		if one.state == listening {
			servers[one.local.Port()] = true
		}
	}
	for _, one := range sockets {
		from := one.remote.Addr()
		if (one.state == established || one.state == closeWait) && servers[one.local.Port()] && from != own && !from.IsLoopback() {
			n++
		}
	}
	return n
}
