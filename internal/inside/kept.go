package inside

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/virtual-kubelet/virtual-kubelet/errdefs"
	"github.com/virtual-kubelet/virtual-kubelet/node/api"
	"google.golang.org/protobuf/proto"

	insidepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/inside"
)

// maxKept is the most that is kept of a log, by its file's size. The kubelet's limit is the same.
const maxKept = 10 << 20

// LogDraft begins the name of a log's file while KeepLog writes it.
const LogDraft = ".log-"

const (
	// quotedLines and quotedBytes are the most of a log that a pod's status quotes, as the kubelet does.
	quotedLines, quotedBytes = 80, 2 << 10
	// logSlack is how far the time of a line may be from that of the command's start or end.
	logSlack = 500 * time.Millisecond
)

// LastLines are the last lines that the container's command wrote in a run from one time to another. back is how many
// runs were known to follow it.
func (s *Streams) LastLines(ctx context.Context, machine string, back int, from, to time.Time) (string, error) {
	text, first, err := s.lastLines(ctx, machine, back, from, to)
	if s.container == "" || text != "" && first.Before(to) || err != nil {
		return text, err
	}
	// Another run can have begun meanwhile, at once after this one, and then the log is one further back. Else there is
	// no such run, or it is the one before.
	const same = time.Millisecond // the times of a run are no more exact
	if other, first, err := s.lastLines(ctx, machine, back+1, from, to); err == nil && other != "" && (text == "" || !first.Before(from) && !first.After(to.Add(same))) {
		return other, nil
	}
	return text, nil
}

// lastLines also gives the time of the first of the lines that it found.
func (s *Streams) lastLines(ctx context.Context, machine string, back int, from, to time.Time) (text string, first time.Time, err error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := s.lines(ctx, machine, false, 4*quotedLines, back) // a later run has some of them
	if err != nil {
		return "", first, logsError(err)
	}
	var lines []string
	for {
		line, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return "", first, logsError(err)
		}
		if at := line.GetAt().AsTime(); !at.Before(from.Add(-logSlack)) && !at.After(to.Add(logSlack)) {
			if len(lines) == 0 {
				first = at
			}
			lines = append(lines, string(line.GetLine())+"\n")
		}
	}
	// Nobody says whether the last line ended in a newline, so it has none.
	text = strings.TrimSuffix(strings.Join(lines[max(0, len(lines)-quotedLines):], ""), "\n")
	return strings.ToValidUTF8(text[max(0, len(text)-quotedBytes):], ""), first, nil
}

// KeepLog writes what the container's command wrote to a file, since the cluster gives no log of a machine that is
// stopped. When there is more than fits, the newest lines are kept.
func (s *Streams) KeepLog(ctx context.Context, machine, path string) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := s.lines(ctx, machine, false, 0, 0)
	if err != nil {
		return logsError(err)
	}
	var lines [][]byte
	size := 0
	for {
		line, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return logsError(err)
		}
		text, err := proto.Marshal(line)
		if err != nil {
			return err
		}
		text = append(binary.AppendUvarint(nil, uint64(len(text))), text...)
		lines, size = append(lines, text), size+len(text)
		for size > maxKept && len(lines) > 1 {
			size -= len(lines[0])
			lines[0], lines = nil, lines[1:]
		}
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	file, err := os.CreateTemp(filepath.Dir(path), LogDraft+"*") // mode 600: a log can hold a secret
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	to := bufio.NewWriter(file)
	for _, line := range lines {
		_, _ = to.Write(line) // Flush says it
	}
	if err := errors.Join(to.Flush(), file.Close()); err != nil {
		return err
	}
	return os.Rename(file.Name(), path)
}

// KeptLog is Logs for a log that KeepLog kept. It is complete, so there is nothing to follow.
func KeptLog(path string, opts api.ContainerLogOpts) (io.ReadCloser, error) {
	if opts.Previous {
		return nil, errPrevious
	}
	lines, err := readKept(path)
	if err != nil {
		return nil, err
	}
	lines = ofTail(lines, opts.Tail)
	return newLogReader((*kept)(&lines), func() {}, opts), nil
}

// readKept reads a log that KeepLog kept.
func readKept(path string) ([]*insidepb.Line, error) {
	file, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, errdefs.NotFound("the container has ended, and its log was not kept")
	}
	if err != nil {
		return nil, err
	}
	defer file.Close()
	from := bufio.NewReader(io.LimitReader(file, 2*maxKept))
	var lines []*insidepb.Line
	for {
		size, err := binary.ReadUvarint(from)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil || size > 2*maxKept {
			return nil, fmt.Errorf("the kept log is damaged: %w", errors.Join(err, io.ErrUnexpectedEOF))
		}
		text := make([]byte, size)
		line := &insidepb.Line{}
		if _, err := io.ReadFull(from, text); err != nil {
			return nil, fmt.Errorf("the kept log is damaged: %w", err)
		}
		if err := proto.Unmarshal(text, line); err != nil {
			return nil, fmt.Errorf("the kept log is damaged: %w", err)
		}
		lines = append(lines, line)
	}
	return lines, nil
}

// kept gives the lines of a kept log.
type kept []*insidepb.Line

func (k *kept) Recv() (*insidepb.Line, error) {
	if len(*k) == 0 {
		return nil, io.EOF
	}
	line := (*k)[0]
	*k = (*k)[1:]
	return line, nil
}

// newLogReader gives the lines as opts wants them, except for the tail, which was taken already.
func newLogReader(from lines, cancel context.CancelFunc, opts api.ContainerLogOpts) *logReader {
	since := opts.SinceTime
	if opts.SinceSeconds > 0 {
		since = time.Now().Add(-time.Duration(opts.SinceSeconds) * time.Second)
	}
	return &logReader{
		stream: from, cancel: cancel, since: since,
		timestamps: opts.Timestamps, limited: opts.LimitBytes > 0, room: opts.LimitBytes,
	}
}
