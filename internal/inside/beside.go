package inside

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/internal/mapping"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	insidepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/inside"
)

// asRoot is who the agent's own program runs as.
const asRoot = "0:0"

// In has a command run in a container of the machine through the agent: as its user, in its directory and with its
// variables.
func In(container string) ExecOptions {
	return ExecOptions{User: asRoot, Cwd: "/", Through: []string{mapping.AgentPath, agentv1.CommandEnter, "--container=" + container, "--"}}
}

// besideLines reads the log of a container that the agent runs. The agent's program writes it out.
func (s *Streams) besideLines(ctx context.Context, machine string, follow bool, tail, back int) (lines, error) {
	command := []string{mapping.AgentPath, agentv1.CommandLogs, "--container=" + s.container}
	if tail != 0 {
		command = append(command, "--tail="+strconv.Itoa(max(tail, 0)))
	}
	if back > 0 {
		command = append(command, "--run=-"+strconv.Itoa(back))
	}
	if follow {
		command = append(command, "--follow")
	}
	stream, err := s.client.Inside.Exec(ctx)
	if err != nil {
		return nil, err
	}
	user, cwd := asRoot, "/"
	// A failure to send shows in Recv, with its reason.
	_ = stream.Send(&insidepb.ExecRequest{Request: &insidepb.ExecRequest_Start{Start: &insidepb.ExecStart{
		Machine: machine, Exec: &insidepb.Exec{Command: command, User: &user, Cwd: &cwd},
	}}})
	_ = stream.Send(&insidepb.ExecRequest{Request: &insidepb.ExecRequest_Typed{Typed: &insidepb.Typed{Typed: &insidepb.Typed_End{End: true}}}})
	return &writtenLines{stream: stream}, nil
}

// maxLogError is the most of what the agent's program says for an error.
const maxLogError = 1 << 10

// writtenLines reads the lines that the agent's program writes in the kubelet's format.
type writtenLines struct {
	stream insidepb.Inside_ExecClient
	rest   []byte
	said   []byte         // for errors
	part   *insidepb.Line // of a line that goes on
	end    error
}

func (w *writtenLines) Recv() (*insidepb.Line, error) {
	for {
		if i := bytes.IndexByte(w.rest, '\n'); i >= 0 {
			line, whole, err := parseLine(w.rest[:i])
			w.rest = w.rest[i+1:]
			if err != nil {
				return nil, err
			}
			if w.part != nil {
				w.part.Line += line.Line
				line, w.part = w.part, nil
			}
			if !whole && len(line.Line) < maxKept {
				w.part = line
				continue
			}
			line.Line = strings.ToValidUTF8(line.Line, "\uFFFD") // a part can end within a character
			return line, nil
		}
		if w.end != nil {
			if line := w.part; line != nil {
				w.part = nil
				return line, nil
			}
			return nil, w.end
		}
		written, err := w.stream.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) {
				err = unknownEnd("the stream ended before the log did")
			}
			w.end = err
			continue
		}
		switch what := written.GetWritten().(type) {
		case *insidepb.Written_Output:
			w.rest = append(w.rest, what.Output...)
		case *insidepb.Written_Errors:
			w.said = append(w.said, what.Errors[:min(len(what.Errors), maxLogError-len(w.said))]...)
		case *insidepb.Written_Exited:
			w.end = io.EOF
			if err := exitError(what.Exited); err != nil {
				w.end = &client.Failure{Class: client.Missing, Code: "no-log", Message: "the agent gives no log: " + string(bytes.TrimSpace(w.said))}
			}
		}
	}
}

// parseLine reads "TIME STREAM TAG TEXT". whole is false for a line that goes on in the next one.
func parseLine(text []byte) (line *insidepb.Line, whole bool, err error) {
	parts := bytes.SplitN(text, []byte(" "), 4)
	if len(parts) < 4 {
		return nil, false, fmt.Errorf("a line of the log cannot be read: it has %d parts", len(parts))
	}
	at, err := time.Parse(time.RFC3339Nano, string(parts[0]))
	if err != nil {
		return nil, false, fmt.Errorf("a line of the log has no time: %w", err)
	}
	line = &insidepb.Line{At: timestamppb.New(at), Line: string(parts[3])}
	if string(parts[1]) == "stderr" {
		line.Stream = insidepb.Line_STREAM_ERRORS
	}
	return line, string(parts[2]) != "P", nil
}
