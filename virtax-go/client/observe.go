package client

import (
	"context"
	"errors"
	"io"
	"sync"
	"time"

	"google.golang.org/grpc"
)

// Call is a call that is over, as Config.Observe is told of it.
type Call struct {
	// Method is its full name, such as "/virtax.control.machine.Machine/Get".
	Method string
	// Guest is the guest service that it was for, and empty for a call of the control API. A call of a guest
	// service goes through Inside.Call, and is told of as both.
	Guest string
	// Took is the time from the call until its answer, with all that was repeated. For a stream it is until its end.
	Took time.Duration
	// Err is nil when the call went well.
	Err error
}

// observer tells of the calls of a connection. It goes around the retrier, so that a call that was repeated is
// one, with the outcome that its caller got.
type observer func(Call)

func (o observer) unary(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	began := time.Now()
	err := invoker(ctx, method, req, reply, cc, opts...)
	o(Call{Method: method, Took: time.Since(began), Err: FromError(err)})
	return err
}

func (o observer) stream(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	began := time.Now()
	var once sync.Once
	over := func(err error) {
		if errors.Is(err, io.EOF) { // how a stream ends well
			err = nil
		}
		once.Do(func() { o(Call{Method: method, Took: time.Since(began), Err: FromError(err)}) })
	}
	inner, err := streamer(ctx, desc, cc, method, opts...)
	if err != nil {
		over(err)
		return nil, err
	}
	// Whoever has had enough of a stream cancels its context, and may never look at it again.
	unwatch := context.AfterFunc(ctx, func() { over(ctx.Err()) })
	return &observedStream{ClientStream: inner, single: !desc.ServerStreams, over: func(err error) { unwatch(); over(err) }}, nil
}

// observedStream notes how a stream ends.
type observedStream struct {
	grpc.ClientStream
	single bool // the server answers once, and the stream is over with that
	over   func(error)
}

func (s *observedStream) RecvMsg(m any) error {
	err := s.ClientStream.RecvMsg(m)
	if err != nil || s.single {
		s.over(err)
	}
	return err
}

func (s *observedStream) SendMsg(m any) error {
	err := s.ClientStream.SendMsg(m)
	if err != nil && err != io.EOF { // EOF says that the stream ended, and RecvMsg says why
		s.over(err)
	}
	return err
}
