package client

import (
	"context"
	"fmt"
	"io"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	insidepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/inside"
)

// GuestConn is a connection to a guest service in a machine, through the cluster's API. It serves the
// unary calls of any generated client:
//
//	agent := agentv1.NewAgentClient(c.GuestConn(machine, "vxlet-agent"))
//
// Only the opening of a call is repeated. A call that breaks later may have reached the service.
func (c *Client) GuestConn(machine, service string) grpc.ClientConnInterface {
	return &guestConn{client: c, machine: machine, service: service}
}

type guestConn struct {
	client           *Client
	machine, service string
}

// Invoke sends the start and the request as one chunk, and joins the chunks of the answer into one
// message, as the TypeScript SDK does. Whether a large answer comes in several chunks is to be seen
// in spike S1; joined, both are read right.
func (g *guestConn) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	began := time.Now()
	err := g.invoke(ctx, method, args, reply, opts...)
	if g.client.observe != nil {
		g.client.observe(Call{Method: method, Guest: g.service, Took: time.Since(began), Err: err})
	}
	return err
}

func (g *guestConn) invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	request, ok := args.(proto.Message)
	if !ok {
		return internal(fmt.Sprintf("the request of %s is a %T, not a protobuf message", method, args))
	}
	answer, ok := reply.(proto.Message)
	if !ok {
		return internal(fmt.Sprintf("the answer of %s is a %T, not a protobuf message", method, reply))
	}
	body, err := proto.Marshal(request)
	if err != nil {
		return internal(fmt.Sprintf("the request of %s cannot be encoded: %v", method, err))
	}

	ctx, cancel := context.WithCancel(ctx) // ends the stream on every way out
	defer cancel()
	stream, err := g.client.Inside.Call(ctx, opts...)
	if err != nil {
		return FromError(err)
	}
	start := &insidepb.CallStart{Machine: g.machine, Service: g.service, Method: method}
	err = stream.Send(&insidepb.CallRequest{Request: &insidepb.CallRequest_Start{Start: start}})
	if err == nil {
		err = stream.Send(&insidepb.CallRequest{Request: &insidepb.CallRequest_Chunk{Chunk: &insidepb.Chunk{Bytes: body}}})
	}
	if err == nil {
		err = stream.CloseSend()
	}
	if err != nil && err != io.EOF { // EOF says that the stream ended, and Recv says why
		return FromError(err)
	}

	var joined []byte
	for {
		chunk, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			return FromError(err)
		}
		if len(joined)+len(chunk.GetBytes()) > maxAnswer {
			return &Failure{Class: Exhausted, Code: "answer-too-large", GRPC: codes.ResourceExhausted,
				Message: fmt.Sprintf("the answer of %s is larger than %d bytes", method, maxAnswer)}
		}
		joined = append(joined, chunk.GetBytes()...)
	}
	if err := proto.Unmarshal(joined, answer); err != nil {
		return internal(fmt.Sprintf("the answer of %s cannot be read: %v", method, err))
	}
	return nil
}

// NewStream refuses: in a streaming call each chunk is one message, and vxlet has no such call yet.
func (g *guestConn) NewStream(_ context.Context, _ *grpc.StreamDesc, method string, _ ...grpc.CallOption) (grpc.ClientStream, error) {
	return nil, &Failure{Class: Unavailable, Code: CodeNotInAPI, GRPC: codes.Unimplemented,
		Message: "this client makes no streaming calls to a guest service, and " + method + " is one"}
}

func internal(message string) *Failure {
	return &Failure{Class: Unavailable, Code: "internal", Message: message, GRPC: codes.Internal}
}
