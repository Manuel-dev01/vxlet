package guest

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

// The agent asks the kernel for two things that no file and no program in the image offers: ending
// other processes' sockets (sock_diag), and dropping conntrack entries (ctnetlink). The layouts are
// those of linux/inet_diag.h and linux/netfilter/nfnetlink_conntrack.h.

// netlink is a socket for one family of requests, used by one goroutine.
type netlink struct {
	fd       int
	sequence uint32
}

func openNetlink(family int) (*netlink, error) {
	fd, err := unix.Socket(unix.AF_NETLINK, unix.SOCK_RAW|unix.SOCK_CLOEXEC, family)
	if err != nil {
		return nil, os.NewSyscallError("socket", err)
	}
	// A kernel that does not answer must not hold a hook up.
	err = unix.SetsockoptTimeval(fd, unix.SOL_SOCKET, unix.SO_RCVTIMEO, &unix.Timeval{Sec: 2})
	if err == nil {
		err = unix.Bind(fd, &unix.SockaddrNetlink{Family: unix.AF_NETLINK})
	}
	if err != nil {
		unix.Close(fd)
		return nil, err
	}
	return &netlink{fd: fd}, nil
}

func (n *netlink) close() { unix.Close(n.fd) }

// ask sends one request and gives each to every answer, until the kernel has said all.
func (n *netlink) ask(kind uint16, flags uint16, body []byte, each func(body []byte)) error {
	n.sequence++
	message := make([]byte, unix.SizeofNlMsghdr, unix.SizeofNlMsghdr+len(body))
	native := binary.NativeEndian
	native.PutUint32(message[0:], uint32(cap(message)))
	native.PutUint16(message[4:], kind)
	native.PutUint16(message[6:], unix.NLM_F_REQUEST|flags)
	native.PutUint32(message[8:], n.sequence)
	message = append(message, body...)
	if err := unix.Sendto(n.fd, message, 0, &unix.SockaddrNetlink{Family: unix.AF_NETLINK}); err != nil {
		return os.NewSyscallError("sendto", err)
	}
	buffer := make([]byte, 64<<10)
	for {
		size, _, err := unix.Recvfrom(n.fd, buffer, 0)
		if err == unix.EINTR {
			continue
		}
		if err != nil {
			return os.NewSyscallError("recvfrom", err)
		}
		answers, err := syscall.ParseNetlinkMessage(buffer[:size])
		if err != nil {
			return err
		}
		for _, answer := range answers {
			if answer.Header.Seq != n.sequence {
				continue // of a request that was given up
			}
			switch answer.Header.Type {
			case unix.NLMSG_DONE, unix.NLMSG_ERROR:
				// The end of a dump carries an error too, such as that the kernel has nothing to list from.
				if len(answer.Data) < 4 {
					return errors.New("netlink: an end that is too short")
				}
				if code := int32(native.Uint32(answer.Data)); code != 0 {
					return unix.Errno(-code)
				}
				return nil
			}
			if each != nil {
				each(answer.Data)
			}
		}
	}
}

const (
	sockDestroy = 21 // SOCK_DESTROY
	diagIDSize  = 48 // struct inet_diag_sockid
	diagReqSize = 8 + diagIDSize
	diagIDAt    = 4 // in struct inet_diag_msg, after four one-byte fields
	diagSrcAt   = 4 // in the id, after the two ports
)

// diagRequest is struct inet_diag_req_v2.
func diagRequest(family, protocol uint8, id []byte) []byte {
	request := make([]byte, diagReqSize)
	request[0], request[1] = family, protocol
	binary.NativeEndian.PutUint32(request[4:], 0xffffffff) // in every state
	copy(request[8:], id)
	return request
}

type diagSocket struct {
	family, protocol uint8
	id               []byte
}

// socketsOf finds the TCP and UDP sockets whose own address is addr. A server that listens for IPv6 and
// IPv4 at once has its IPv4 connections as IPv6 sockets, with the address in its mapped form.
func (n *netlink) socketsOf(addr netip.Addr) ([]diagSocket, error) {
	four, mapped := addr.As4(), addr.As16()
	var found []diagSocket
	for _, kind := range []struct {
		family uint8
		own    []byte
	}{{unix.AF_INET, four[:]}, {unix.AF_INET6, mapped[:]}} {
		for _, protocol := range []uint8{unix.IPPROTO_TCP, unix.IPPROTO_UDP} {
			err := n.ask(unix.SOCK_DIAG_BY_FAMILY, unix.NLM_F_DUMP, diagRequest(kind.family, protocol, nil), func(body []byte) {
				if len(body) < diagIDAt+diagIDSize {
					return
				}
				id := body[diagIDAt : diagIDAt+diagIDSize]
				if bytes.HasPrefix(id[diagSrcAt:], kind.own) {
					found = append(found, diagSocket{kind.family, protocol, bytes.Clone(id)})
				}
			})
			if errors.Is(err, unix.ENOENT) { // the kernel cannot list this kind
				if kind.family == unix.AF_INET6 {
					continue // most often it has no IPv6
				}
				err = fmt.Errorf("%w: %w", errors.ErrUnsupported, err)
			}
			if err != nil {
				return found, fmt.Errorf("list sockets: %w", err)
			}
		}
	}
	return found, nil
}

// DestroySockets ends the sockets of an address. The kernel needs CONFIG_INET_DIAG_DESTROY.
func (Linux) DestroySockets(addr netip.Addr) (int, error) {
	n, err := openNetlink(unix.NETLINK_SOCK_DIAG)
	if err != nil {
		return 0, err
	}
	defer n.close()
	sockets, err := n.socketsOf(addr)
	if err != nil {
		return 0, err
	}
	destroyed := 0
	var failed []error
	for _, socket := range sockets {
		err := n.ask(sockDestroy, unix.NLM_F_ACK, diagRequest(socket.family, socket.protocol, socket.id), nil)
		switch {
		case err == nil:
			destroyed++
		case errors.Is(err, unix.ENOENT): // it has ended by itself
		case errors.Is(err, errors.ErrUnsupported):
			return destroyed, fmt.Errorf("destroy a socket: %w", err) // and so for every other
		default:
			failed = append(failed, err)
		}
	}
	if len(failed) > 0 {
		return destroyed, fmt.Errorf("%d of %d sockets could not be destroyed: %w", len(failed), len(sockets), failed[0])
	}
	return destroyed, nil
}

const (
	conntrackGet    = unix.NFNL_SUBSYS_CTNETLINK<<8 | 1 // IPCTNL_MSG_CT_GET
	conntrackDelete = unix.NFNL_SUBSYS_CTNETLINK<<8 | 2 // IPCTNL_MSG_CT_DELETE

	ctaTupleOrig, ctaTupleReply, ctaID, ctaZone = 1, 2, 12, 18
	ctaTupleIP, ctaTupleProto                   = 1, 2
	ctaSource, ctaDestination                   = 1, 2 // CTA_IP_V4_SRC and _DST
	ctaProtoNum, ctaSourcePort, ctaDestPort     = 1, 2, 3

	attributeKind = 0x3fff // without the flags for nesting and byte order
)

// attributes splits netlink attributes. Each value is a part of raw.
func attributes(raw []byte) map[uint16][]byte {
	found := map[uint16][]byte{}
	for len(raw) >= 4 {
		size := int(binary.NativeEndian.Uint16(raw))
		if size < 4 || size > len(raw) {
			break
		}
		found[binary.NativeEndian.Uint16(raw[2:])&attributeKind] = raw[4:size]
		raw = raw[min((size+3)&^3, len(raw)):]
	}
	return found
}

func appendAttribute(to []byte, kind uint16, value []byte) []byte {
	to = binary.NativeEndian.AppendUint16(to, uint16(4+len(value)))
	to = binary.NativeEndian.AppendUint16(to, kind)
	to = append(to, value...)
	for len(to)%4 != 0 {
		to = append(to, 0)
	}
	return to
}

// tuple reads one direction of a flow. Ports are 0 for a protocol that has none.
func tuple(raw []byte) (protocol uint8, from, to netip.AddrPort) {
	parts := attributes(raw)
	ip, proto := attributes(parts[ctaTupleIP]), attributes(parts[ctaTupleProto])
	end := func(address, port uint16) netip.AddrPort {
		addr, _ := netip.AddrFromSlice(ip[address])
		var number uint16
		if value := proto[port]; len(value) == 2 {
			number = binary.BigEndian.Uint16(value)
		}
		return netip.AddrPortFrom(addr, number)
	}
	if number := proto[ctaProtoNum]; len(number) == 1 {
		protocol = number[0]
	}
	return protocol, end(ctaSource, ctaSourcePort), end(ctaDestination, ctaDestPort)
}

// ForgetFlows drops the IPv4 conntrack entries that drop picks.
func (Linux) ForgetFlows(drop func(Flow) bool) (int, error) {
	n, err := openNetlink(unix.NETLINK_NETFILTER)
	if err != nil {
		return 0, err
	}
	defer n.close()
	header := []byte{unix.AF_INET, 0, 0, 0} // struct nfgenmsg
	var picked [][]byte
	err = n.ask(conntrackGet, unix.NLM_F_DUMP, header, func(body []byte) {
		if len(body) < len(header) {
			return
		}
		parts := attributes(body[len(header):])
		var flow Flow
		flow.Protocol, flow.From, flow.To = tuple(parts[ctaTupleOrig])
		_, flow.Answers, _ = tuple(parts[ctaTupleReply])
		if !drop(flow) {
			return
		}
		// With its id, so that a new flow between the same ends is not taken for it.
		request := appendAttribute(bytes.Clone(header), ctaTupleOrig|unix.NLA_F_NESTED, parts[ctaTupleOrig])
		for _, kind := range []uint16{ctaID, ctaZone} {
			if value, there := parts[kind]; there {
				request = appendAttribute(request, kind, value)
			}
		}
		picked = append(picked, request)
	})
	if err != nil {
		return 0, fmt.Errorf("list flows: %w", err)
	}
	dropped := 0
	for _, request := range picked {
		switch err := n.ask(conntrackDelete, unix.NLM_F_ACK, request, nil); {
		case err == nil:
			dropped++
		case errors.Is(err, unix.ENOENT): // it has ended by itself
		default:
			return dropped, fmt.Errorf("drop a flow, after %d of %d: %w", dropped, len(picked), err)
		}
	}
	return dropped, nil
}
