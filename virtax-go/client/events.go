package client

import (
	"context"
	"io"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	clusterapi "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/cluster"
)

// Handler is what Follow calls. The calls come one at a time, from the goroutine that called Follow,
// so a slow one holds up the stream. Each function may be nil.
type Handler struct {
	// Resync is called every time the stream was opened, the first time included. Events may have
	// been missed before it, so it has to look at everything the caller cares about.
	Resync func(ctx context.Context)
	// Event is called for each event. An event can come twice, and is best taken as a reason to look
	// at the object rather than as the news itself.
	Event func(ctx context.Context, event *clusterapi.Event)
	// Broke is called with the reason each time the stream ended and is to be opened again.
	Broke func(err error)
}

// Follow delivers the cluster's events until ctx ends, and opens the stream again each time it
// breaks, after the last event seen.
//
// It returns early only when opening the stream again cannot help: the key is not accepted, the
// request is refused, the cluster has no such call, or the client was closed.
//
// Not checked, since it takes several control nodes or a long history:
//   - Whether an event's position (at) means the same on every control node and stays so after the
//     leader changes. The docs call it the position in the cluster's history, and Follow relies on
//     that. If another node counts from elsewhere, a cursor ahead of its count would hold events
//     back without an error, and Resync would cover only what happened before the stream opened.
//   - What a node answers when the cursor is older than the events it keeps. If it refuses, Follow
//     goes on from the present. If it skips the gap without a word, Resync covers the gap.
//
// A caller that must not miss anything therefore also resyncs on a slow timer of its own.
func (c *Client) Follow(ctx context.Context, h Handler) error {
	return c.follow(ctx, &clusterapi.EventsRequest{}, h, nil)
}

// lively is how long a stream has to last to count as a good one that has no event to tell.
const lively = 10 * time.Second

// follow is Follow for the events that request selects. opened is called as soon as the stream is
// open here, before it is known that the server has seen it.
func (c *Client) follow(ctx context.Context, request *clusterapi.EventsRequest, h Handler, opened func()) error {
	var cursor *uint64
	for try := 0; ; try++ {
		began := time.Now()
		seen := false
		request := proto.CloneOf(request)
		request.Follow, request.After = proto.Bool(true), cursor
		err := c.followOnce(ctx, request, h, opened, func(event *clusterapi.Event) {
			// The last position, not the highest: should a node count from elsewhere, its own count is
			// the one to go on with.
			seen, cursor = true, proto.Uint64(event.GetAt())
			if h.Event != nil {
				h.Event(ctx, event)
			}
		})
		if ctx.Err() != nil {
			return FromError(ctx.Err())
		}
		if err == io.EOF { // the control node that served it stopped
			err = &Failure{Class: Unavailable, Code: CodeConnectionLost, Message: "the events stream ended", GRPC: codes.Unavailable}
		}
		err = FromError(err)
		switch {
		case cursor != nil && !seen && (IsClass(err, Invalid) || IsClass(err, Missing) || IsClass(err, Conflict)):
			cursor = nil // perhaps it is the cursor that was refused
		case hopeless(err):
			return err
		}
		if h.Broke != nil {
			h.Broke(err)
		}
		if seen || time.Since(began) > lively {
			try = 0
		}
		if err := sleep(ctx, c.timing.delay(try)); err != nil {
			return FromError(err)
		}
	}
}

// hopeless says whether the same request will go on failing.
func hopeless(err error) bool {
	return IsClass(err, Invalid) || IsClass(err, Missing) || IsClass(err, Forbidden) ||
		Is(err, CodeNotInAPI) || Is(err, CodeCertificateRefused) || Is(err, CodeClosed)
}

// followOnce runs one stream to its end. Its goroutine is gone when it returns.
func (c *Client) followOnce(ctx context.Context, request *clusterapi.EventsRequest, h Handler, opened func(), deliver func(*clusterapi.Event)) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := c.Cluster.Events(ctx, request)
	if err != nil {
		return err
	}
	if opened != nil {
		opened()
	}

	accepted := make(chan struct{})
	events := make(chan *clusterapi.Event)
	var ended error // read only after events is closed
	go func() {
		defer close(events)
		if md, err := stream.Header(); err == nil && md != nil {
			close(accepted)
		}
		for {
			event, err := stream.Recv()
			if err != nil {
				ended = err
				return
			}
			select {
			case events <- event:
			case <-ctx.Done():
				ended = ctx.Err()
				return
			}
		}
	}()
	defer func() {
		cancel()
		for range events { // until the goroutine is gone
		}
	}()

	// Nothing says that the server has begun to watch. Its headers are the best sign, and a server
	// may keep them back until the first event, so the wait for them is short. To resync before that
	// would leave a gap between what the resync saw and the first event of the stream.
	settle := time.NewTimer(c.timing.settle)
	defer settle.Stop()
	var first *clusterapi.Event
	open := true
	select {
	case <-accepted:
	case <-settle.C:
	case first, open = <-events:
	}
	if !open {
		return ended
	}
	if h.Resync != nil {
		h.Resync(ctx)
	}
	if first != nil {
		deliver(first)
	}
	for event := range events {
		if ctx.Err() != nil {
			break
		}
		deliver(event)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return ended
}
