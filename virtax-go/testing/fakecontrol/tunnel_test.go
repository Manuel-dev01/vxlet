package fakecontrol

import (
	"io"
	"net"
	"testing"

	insidepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/inside"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
)

// A tunnel leads to a server of the test, passes the end of one side on, and breaks when the machine hibernates.
func TestTunnel(t *testing.T) {
	c := start(t)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				_, _ = io.Copy(conn, conn)
			}()
		}
	}()
	id := c.run().Id
	c.OnTunnel(func(machine, _ string, port uint32) string {
		if machine == id && port == 80 {
			return ln.Addr().String()
		}
		return ""
	})
	open := func(port uint32) insidepb.Inside_TunnelClient {
		stream, err := c.api.Inside.Tunnel(c.ctx)
		if err != nil {
			t.Fatal(err)
		}
		_ = stream.Send(&insidepb.TunnelRequest{Request: &insidepb.TunnelRequest_Start{Start: &insidepb.TunnelStart{
			Machine: id, To: &insidepb.TunnelStart_Port{Port: &insidepb.Port{Port: port}}}}})
		return stream
	}
	say := func(stream insidepb.Inside_TunnelClient) {
		t.Helper()
		_ = stream.Send(&insidepb.TunnelRequest{Request: &insidepb.TunnelRequest_Chunk{Chunk: &insidepb.Chunk{Bytes: []byte("hello")}}})
		if chunk, err := stream.Recv(); err != nil || string(chunk.GetBytes()) != "hello" {
			t.Fatalf("got %q, %v", chunk.GetBytes(), err)
		}
	}
	stream := open(80)
	say(stream)
	_ = stream.CloseSend()
	if _, err := stream.Recv(); err != io.EOF {
		t.Errorf("after the end of the input: %v", err)
	}
	_, err = open(81).Recv()
	refused(t, err, "nothing-listens")

	stream = open(80)
	say(stream)
	must(c.api.Machine.Hibernate(c.ctx, &machinepb.HibernateRequest{Machine: id}))(t)
	_, err = stream.Recv()
	refused(t, err, "unreachable")
	must(c.api.UntilPhase(c.ctx, id, hibernated))(t)
	_, err = open(80).Recv()
	refused(t, err, "wrong-phase")
}
