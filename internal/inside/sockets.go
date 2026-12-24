package inside

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"slices"
	"strconv"
	"strings"

	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	fspb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/fs"
)

// maxSockets is the most that is read of a table of sockets. A machine with more is in use.
const maxSockets = 1 << 20

// ErrSockets says that the machine's table of sockets could not be read as one.
var ErrSockets = errors.New("the machine's connections could not be read")

// Visitors counts the TCP connections that others opened to servers in a machine and that are still open. own is
// the machine's address: a connection from there is one of its own, such as a probe.
//
// It reads the kernel's files through the cluster. That Fs reads files of /proc, whose size is 0, is unverified.
func (s *Streams) Visitors(ctx context.Context, machine string, own netip.Addr) (int, error) {
	var sockets []socket
	for _, path := range []string{"/proc/net/tcp", "/proc/net/tcp6"} {
		text, err := s.read(ctx, machine, path)
		if err != nil && path == "/proc/net/tcp6" { // a kernel without IPv6
			break
		}
		if err != nil {
			return 0, fmt.Errorf("%w: %w", ErrSockets, err)
		}
		more, err := readSockets(text)
		if err != nil {
			return 0, err
		}
		sockets = append(sockets, more...)
	}
	return visitors(sockets, own), nil
}

func (s *Streams) read(ctx context.Context, machine, path string) (string, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := s.client.Fs.Read(ctx, &fspb.ReadRequest{Machine: machine, Path: []byte(path)})
	if err != nil {
		return "", client.FromError(err)
	}
	var text strings.Builder
	for text.Len() < maxSockets {
		part, err := stream.Recv()
		if err == io.EOF || err == nil && part.GetEnd() != nil {
			return text.String(), nil
		}
		if err != nil {
			return "", client.FromError(err)
		}
		text.Write(part.GetBytes())
	}
	return "", fmt.Errorf("%s is too long", path)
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
		return nil, fmt.Errorf("%w: the table has no heading", ErrSockets)
	}
	var sockets []socket
	for _, line := range lines[1:] {
		words := strings.Fields(line)
		if len(words) < 4 {
			return nil, fmt.Errorf("%w: a line is cut off", ErrSockets)
		}
		local, errLocal := hexAddrPort(words[1])
		remote, errRemote := hexAddrPort(words[2])
		if err := errors.Join(errLocal, errRemote); err != nil {
			return nil, fmt.Errorf("%w: %w", ErrSockets, err)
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

func visitors(sockets []socket, own netip.Addr) int {
	servers := map[uint16]bool{}
	for _, one := range sockets {
		if one.state == listening {
			servers[one.local.Port()] = true
		}
	}
	n := 0
	for _, one := range sockets {
		from := one.remote.Addr()
		if (one.state == established || one.state == closeWait) && servers[one.local.Port()] && from != own && !from.IsLoopback() {
			n++
		}
	}
	return n
}
