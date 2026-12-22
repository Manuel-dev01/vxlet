package client

import (
	"context"
	"io"
	"time"

	"google.golang.org/grpc/codes"

	insidepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/inside"
)

const (
	defaultMaxOutput = 1 << 20
	inputPiece       = 32 << 10
)

// ExecOptions are the parts of a command that have a default. The zero value is fine.
type ExecOptions struct {
	Cwd  string
	Env  map[string]string
	User string // root when empty
	// Input is what the command reads. It then meets the end of its input.
	Input []byte
	// Timeout is how long the cluster lets the command run, rounded up to whole seconds. No limit when
	// 0. It is apart from the context, whose end only stops this side from waiting.
	Timeout time.Duration
	// MaxOutput is how many bytes of Output, and of Errors, to keep: 1 MiB each when 0.
	MaxOutput int
}

// ExecResult is how a command ended.
type ExecResult struct {
	Output []byte // the first MaxOutput bytes
	Errors []byte // the first MaxOutput bytes
	// Truncated says that there was more Output or Errors than was kept.
	Truncated bool
	Code      int    // 0 also when a signal ended it
	Signal    string // the signal that ended it, empty when it exited by itself
}

// Exec runs a command in a machine to its end. A command that fails is not an error: look at Code and
// Signal. With an error, the result holds the output so far.
//
// A stream that ends without telling how the command ended is the failure "outcome-unknown", and one
// that breaks is "connection-lost". The command may have run in both cases, so Exec never repeats it.
func (c *Client) Exec(ctx context.Context, machine string, command []string, opts ExecOptions) (ExecResult, error) {
	exec := &insidepb.Exec{Command: command, Env: opts.Env}
	if opts.Cwd != "" {
		exec.Cwd = &opts.Cwd
	}
	if opts.User != "" {
		exec.User = &opts.User
	}
	if opts.Timeout > 0 {
		seconds := uint64((opts.Timeout + time.Second - 1) / time.Second)
		exec.Timeout = &seconds
	}
	most := opts.MaxOutput
	if most <= 0 {
		most = defaultMaxOutput
	}

	var result ExecResult
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := c.Inside.Exec(ctx)
	if err != nil {
		return result, FromError(err)
	}
	// Input is sent beside the reading: a command that writes while it reads would otherwise stop
	// both sides once the buffers are full.
	sent := make(chan struct{})
	go func() {
		defer close(sent)
		sendExec(stream, &insidepb.ExecStart{Machine: machine, Exec: exec}, opts.Input)
	}()
	defer func() {
		cancel()
		<-sent
	}()

	for {
		written, err := stream.Recv()
		if err == io.EOF {
			return result, unknownEnd("the stream ended before it said how the command ended")
		}
		if err != nil {
			return result, FromError(err)
		}
		switch w := written.GetWritten().(type) {
		case *insidepb.Written_Output:
			result.Output = result.keep(result.Output, w.Output, most)
		case *insidepb.Written_Errors:
			result.Errors = result.keep(result.Errors, w.Errors, most)
		case *insidepb.Written_Exited:
			switch how := w.Exited.GetExited().(type) {
			case *insidepb.Exited_Code:
				result.Code = int(how.Code)
			case *insidepb.Exited_Signal:
				result.Signal = how.Signal
			default:
				return result, unknownEnd("the command ended, and the answer does not say how")
			}
			return result, nil
		case *insidepb.Written_Taken:
			return result, unknownEnd("another caller took the command over")
		}
	}
}

// sendExec sends the start and the input. It leaves errors to Recv, which gives the real one. It
// does not close the sending side: "end" closes the command's input, and whether a closed stream also
// means that the caller has gone away is not documented.
func sendExec(stream insidepb.Inside_ExecClient, start *insidepb.ExecStart, input []byte) {
	if stream.Send(&insidepb.ExecRequest{Request: &insidepb.ExecRequest_Start{Start: start}}) != nil {
		return
	}
	typed := func(t *insidepb.Typed) error {
		return stream.Send(&insidepb.ExecRequest{Request: &insidepb.ExecRequest_Typed{Typed: t}})
	}
	for len(input) > 0 {
		n := min(len(input), inputPiece)
		if typed(&insidepb.Typed{Typed: &insidepb.Typed_Bytes{Bytes: input[:n]}}) != nil {
			return
		}
		input = input[n:]
	}
	_ = typed(&insidepb.Typed{Typed: &insidepb.Typed_End{End: true}})
}

// keep adds what fits. The rest is read and dropped, so the command is not held up by a full stream.
func (r *ExecResult) keep(kept, more []byte, most int) []byte {
	if room := most - len(kept); len(more) > room {
		more = more[:room]
		r.Truncated = true
	}
	return append(kept, more...)
}

func unknownEnd(message string) *Failure {
	return &Failure{Class: Unavailable, Code: CodeOutcomeUnknown, Message: message, GRPC: codes.Unavailable}
}
