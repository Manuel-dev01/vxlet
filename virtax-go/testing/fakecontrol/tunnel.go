package fakecontrol

import (
	"context"
	"io"
	"maps"
	"net"
	"slices"

	"google.golang.org/grpc/metadata"

	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	fspb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/fs"
	insidepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/inside"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// OnTunnel says where Inside.Tunnel leads to: the host:port of a server of the test, for a port of a machine.
// address is empty when the caller gave none. Nothing listens where it gives an empty text, nor without it.
func (c *Control) OnTunnel(to func(machine, address string, port uint32) string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.tunnel = to
}

// OnRead says what Fs.Read finds in a machine. An error ends the call. Without it the fake has no Fs.
func (c *Control) OnRead(read func(machine, path string) ([]byte, error)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.read = read
}

// Tunnel carries one TCP connection. That the end of the caller's stream ends one side of the connection and
// leaves the other open is unverified.
func (s insideServer) Tunnel(stream insidepb.Inside_TunnelServer) error {
	request, err := stream.Recv()
	if err != nil {
		return err
	}
	start := request.GetStart()
	if start == nil {
		return notGiven("start")
	}
	s.mu.Lock()
	m, err := s.running(start.GetMachine())
	if err != nil {
		s.mu.Unlock()
		return err
	}
	to, life := s.tunnel, m.life
	s.mu.Unlock()

	at := ""
	if to != nil && start.GetPort() != nil {
		at = to(start.GetMachine(), start.GetPort().GetAddress(), start.GetPort().GetPort())
	}
	ctx, done := lasting(stream.Context(), life)
	defer done()
	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "tcp", at)
	if at == "" || err != nil {
		return failure(client.Conflict, "nothing listens there", &insidepb.NothingListens{})
	}
	defer conn.Close()
	defer context.AfterFunc(ctx, func() { conn.Close() })()
	if err := stream.SendHeader(metadata.MD{}); err != nil {
		return err
	}
	go func() {
		for {
			request, err := stream.Recv()
			if err == io.EOF {
				_ = conn.(*net.TCPConn).CloseWrite()
				return
			}
			if err != nil {
				return // ctx ends as well
			}
			if _, err := conn.Write(request.GetChunk().GetBytes()); err != nil {
				return
			}
		}
	}()
	piece := make([]byte, answerPiece)
	for {
		n, err := conn.Read(piece)
		if n > 0 {
			if err := stream.Send(&insidepb.Chunk{Bytes: piece[:n]}); err != nil {
				return err
			}
		}
		switch {
		case life.Err() != nil:
			return unreachable(start.GetMachine())
		case err == io.EOF:
			return nil
		case err != nil:
			return err
		}
	}
}

// fsServer has Read, once the test gave OnRead, and Remove for the files that init wrote.
type fsServer struct {
	fspb.UnimplementedFsServer
	*Control
}

// Files are the values of the files that init wrote in a machine, by path.
func (c *Control) Files(machine string) map[string]string {
	c.mu.Lock()
	defer c.mu.Unlock()
	files := map[string]string{}
	m, err := c.machine(machine)
	if err != nil {
		return files
	}
	for path, ref := range m.files() {
		if store, ok := c.stores.get(ref.GetStore()); ok {
			files[path] = string(store.values[ref.GetName()])
		} else {
			files[path] = "" // what it held is not kept here
		}
	}
	return files
}

func (m *machine) files() map[string]*modelpb.SecretRef {
	files := maps.Clone(m.left)
	if files == nil {
		files = map[string]*modelpb.SecretRef{}
	}
	for _, file := range m.Inside.GetEnvironment().GetFiles() {
		if !slices.Contains(m.removed, file.GetPath()) {
			files[file.GetPath()] = file.GetSecret()
		}
	}
	return files
}

func (s fsServer) Remove(_ context.Context, r *fspb.RemoveRequest) (*fspb.RemoveAnswer, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	m, err := insideServer{Control: s.Control}.running(r.GetMachine())
	if err != nil {
		return nil, err
	}
	path := string(r.GetPath())
	if m.files()[path] == nil {
		return nil, failure(client.Missing, "no such file or directory", &fspb.NotFound{Path: r.GetPath()})
	}
	delete(m.left, path)
	m.removed = append(m.removed, path)
	return &fspb.RemoveAnswer{Removed: r.GetPath()}, nil
}

func (s fsServer) Read(r *fspb.ReadRequest, stream fspb.Fs_ReadServer) error {
	s.mu.Lock()
	_, err := insideServer{Control: s.Control}.running(r.GetMachine())
	read := s.read
	s.mu.Unlock()
	if err != nil {
		return err
	}
	if read == nil {
		return s.UnimplementedFsServer.Read(r, stream)
	}
	text, err := read(r.GetMachine(), string(r.GetPath()))
	if err != nil {
		return err
	}
	for _, one := range []*fspb.Read{
		{Read: &fspb.Read_Entry{Entry: &fspb.Entry{Path: r.GetPath()}}}, {Read: &fspb.Read_Bytes{Bytes: text}},
		{Read: &fspb.Read_End{End: &fspb.End{Sent: uint64(len(text))}}},
	} {
		if err := stream.Send(one); err != nil {
			return err
		}
	}
	return nil
}
