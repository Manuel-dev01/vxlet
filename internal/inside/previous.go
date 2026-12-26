package inside

import (
	"context"
	"errors"
	"io"
	"time"

	"github.com/virtual-kubelet/virtual-kubelet/node/api"
	"google.golang.org/protobuf/proto"

	insidepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/inside"
)

// Span is from when to when a run of a container's command wrote its log. The cluster keeps one log for all of them.
type Span struct{ From, To time.Time }

func (s Span) has(line *insidepb.Line) bool {
	at := line.GetAt().AsTime()
	return !at.Before(s.From) && !at.After(s.To)
}

// LogsOf is Logs for a run that is over. There is nothing to follow.
func (s *Streams) LogsOf(ctx context.Context, machine string, run Span, opts api.ContainerLogOpts) (io.ReadCloser, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := s.lines(ctx, machine, false, 0, 0)
	if err != nil {
		return nil, logsError(err)
	}
	return logOf(stream, run, opts)
}

// KeptLogOf is LogsOf for a log that KeepLog kept.
func KeptLogOf(path string, run Span, opts api.ContainerLogOpts) (io.ReadCloser, error) {
	lines, err := readKept(path)
	if err != nil {
		return nil, err
	}
	return logOf((*kept)(&lines), run, opts)
}

// logOf gives the lines of a run. The tail is of these alone, so all have to be read before the first is given.
func logOf(from lines, run Span, opts api.ContainerLogOpts) (io.ReadCloser, error) {
	var found []*insidepb.Line
	size := 0
	for {
		line, err := from.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, logsError(err)
		}
		if !run.has(line) {
			continue
		}
		found, size = append(found, line), size+proto.Size(line)
		for len(found) > 1 && (size > maxKept || opts.Tail > 0 && len(found) > opts.Tail) {
			size -= proto.Size(found[0])
			found[0], found = nil, found[1:]
		}
	}
	found = ofTail(found, opts.Tail)
	return newLogReader((*kept)(&found), func() {}, opts), nil
}
