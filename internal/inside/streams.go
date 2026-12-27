// Package inside acts inside a pod's machine: it carries kubectl's logs, exec and port-forward, and
// it runs the container's probes.
package inside

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/virtual-kubelet/virtual-kubelet/errdefs"
	"github.com/virtual-kubelet/virtual-kubelet/node/api"
	utilexec "k8s.io/client-go/util/exec"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/internal/mapping"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	insidepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/inside"
)

const (
	// piece is the most that is sent in one message.
	piece = 32 << 10
	// quietAfterEnd is how long a forwarded connection may carry nothing once the client has ended its
	// side. A client that is gone looks the same as one that waits for the rest of its answer: the API
	// server's connection gives the end of input for both. Without a limit, a server in the pod that
	// does not hang up would hold the tunnel for ever.
	quietAfterEnd = 10 * time.Minute
)

// timestampFormat is RFC3339Nano with all nine digits, as the kubelet writes it, so that lines sort.
const timestampFormat = "2006-01-02T15:04:05.000000000Z07:00"

// errPrevious is for who asks for the previous run of a container without saying when that was: see LogsOf.
var errPrevious = errdefs.InvalidInput("the log of the container's previous run was not kept")

// errSending says that a message could not be sent. Recv gives the reason.
var errSending = errors.New("the stream has ended")

// Streams serves the streaming half of the kubelet's API for one container per machine. The names of
// the pod and the container are for the caller to turn into a machine.
type Streams struct {
	client *client.Client
	quiet  time.Duration
	// container is whose log is read, when it is not the machine's own command.
	container string
}

// Of gives the streams for the log of a container that the agent runs. An empty name is the main one, whose log
// virtax keeps.
func (s *Streams) Of(container string) *Streams {
	of := *s
	of.container = container
	return &of
}

// NewStreams makes the streams of a cluster's machines.
func NewStreams(c *client.Client) *Streams {
	return &Streams{client: c, quiet: quietAfterEnd}
}

// Logs gives what the container's command wrote. A machine that is not there shows in the first Read.
// The caller has to close the reader, or end ctx; Close also ends a Read that waits.
//
// A Tail of 0 means every line, and NoLine means none but those that follow.
func (s *Streams) Logs(ctx context.Context, machine string, opts api.ContainerLogOpts) (io.ReadCloser, error) {
	if opts.Previous && s.container == "" {
		return nil, errPrevious
	}
	// The kubelet takes the tail first, and then drops from it what is older than since. With the
	// cluster doing the tail and the reader doing the rest, so does this.
	ctx, cancel := context.WithCancel(ctx)
	back := 0
	if opts.Previous {
		back = 1
	}
	stream, err := s.lines(ctx, machine, opts.Follow, opts.Tail, back)
	if err != nil {
		cancel()
		return nil, logsError(err)
	}
	return newLogReader(stream, cancel, opts), nil
}

// lines are those of the log, or its last ones when tail is not 0: see NoLine. The log of a container that the agent runs is
// that of one run, by how many runs it is before the newest. For the main container it has all of them.
func (s *Streams) lines(ctx context.Context, machine string, follow bool, tail, back int) (lines, error) {
	if s.container != "" {
		return s.besideLines(ctx, machine, follow, tail, back)
	}
	request := &insidepb.LogsRequest{Machine: machine, Follow: &follow}
	if tail != 0 {
		last := uint32(max(tail, 0))
		request.Tail = &last
	}
	return s.client.Inside.Logs(ctx, request)
}

// lines are those of a log, one after the other, and then io.EOF.
type lines interface {
	Recv() (*insidepb.Line, error)
}

// logReader receives in Read itself, so there is no goroutine that could be left behind.
type logReader struct {
	stream     lines
	cancel     context.CancelFunc
	since      time.Time
	timestamps bool
	limited    bool
	room       int // how many bytes may still be given, when limited

	rest []byte // of the line received last
	err  error  // why there are no more lines
}

func (r *logReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	for len(r.rest) == 0 {
		if r.err != nil {
			return 0, r.err
		}
		r.next()
	}
	n := copy(p, r.rest)
	r.rest = r.rest[n:]
	return n, nil
}

func (r *logReader) next() {
	line, err := r.stream.Recv()
	if err != nil {
		r.err = logsError(err)
		r.cancel()
		return
	}
	at := line.GetAt().AsTime()
	if at.Before(r.since) {
		return
	}
	// The line comes without its newline. That is unverified.
	var text []byte
	if r.timestamps {
		text = append(at.AppendFormat(text, timestampFormat), ' ')
	}
	text = append(append(text, line.GetLine()...), '\n')
	if r.limited {
		text = text[:min(len(text), r.room)]
		if r.room -= len(text); r.room == 0 {
			r.err = io.EOF
			r.cancel()
		}
	}
	r.rest = text
}

func (r *logReader) Close() error {
	r.cancel()
	return nil
}

// logsError lets the kubelet's API answer 404 for a machine that is not there.
func logsError(err error) error {
	err = client.FromError(err)
	if client.IsClass(err, client.Missing) {
		return errdefs.AsNotFound(err)
	}
	return err
}

// ExecOptions are the parts of a command that have a default. The zero value is fine.
type ExecOptions struct {
	Cwd  string
	User string // root when empty
	// Env is added to the variables that the machine has.
	Env map[string]string
	// Through comes before the command, and has it run in a container that the agent runs.
	Through []string
}

func (o ExecOptions) command(command []string) []string {
	return append(slices.Clone(o.Through), command...)
}

// Exec runs a command with the streams of attach until the command ends, and closes its outputs.
//
// It returns nil only for a command that is known to have exited with 0. Any other exit is a
// utilexec.CodeExitError, which the kubelet's API turns into kubectl's exit code; it looks for the bare
// type, so the caller must not wrap it. When ctx ends, the cluster ends the command.
//
// A read of attach.Stdin() that is under way when the command ends goes on until the API server closes
// the stream, which it does once Exec has returned.
func (s *Streams) Exec(ctx context.Context, machine string, cmd []string, attach api.AttachIO, opts ExecOptions) error {
	stdin, stdout, stderr := attach.Stdin(), attach.Stdout(), attach.Stderr()
	for _, out := range []io.WriteCloser{stdout, stderr} {
		if out != nil {
			defer out.Close()
		}
	}
	exec := &insidepb.Exec{Command: opts.command(cmd), Env: opts.Env}
	if opts.Cwd != "" {
		exec.Cwd = &opts.Cwd
	}
	if opts.User != "" {
		exec.User = &opts.User
	}
	if attach.TTY() {
		stderr = stdout // a terminal has one output
		// The client's own size follows as the first resize.
		exec.Terminal = &insidepb.Terminal{Columns: 80, Rows: 24}
		if _, given := opts.Env["TERM"]; !given {
			exec.Env = map[string]string{"TERM": "xterm"}
			maps.Copy(exec.Env, opts.Env)
		}
	}

	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	stream, err := s.client.Inside.Exec(ctx)
	if err != nil {
		return client.FromError(err)
	}
	to := &typist{stream: stream}
	_ = to.send(&insidepb.ExecRequest{Request: &insidepb.ExecRequest_Start{
		Start: &insidepb.ExecStart{Machine: machine, Exec: exec},
	}})
	switch {
	case stdin != nil:
		go func() {
			_, err := io.Copy(to, stdin)
			switch {
			case err == nil:
				_ = to.typed(&insidepb.Typed{Typed: &insidepb.Typed_End{End: true}})
			case !errors.Is(err, errSending):
				// Not the end of the input: the command would take a part for the whole.
				cancel(fmt.Errorf("the command's input broke off: %w", err))
			}
		}()
	case !attach.TTY():
		_ = to.typed(&insidepb.Typed{Typed: &insidepb.Typed_End{End: true}})
	}
	if attach.TTY() {
		go to.resize(ctx, attach.Resize())
	}

	for {
		written, err := stream.Recv()
		if err == io.EOF {
			return unknownEnd("the stream ended before it said how the command ended")
		}
		if err != nil {
			return streamError(ctx, err)
		}
		switch w := written.GetWritten().(type) {
		case *insidepb.Written_Output:
			err = write(stdout, w.Output)
		case *insidepb.Written_Errors:
			err = write(stderr, w.Errors)
		case *insidepb.Written_Exited:
			return exitError(w.Exited)
		case *insidepb.Written_Taken:
			return unknownEnd("another caller took the command over")
		}
		if err != nil {
			return fmt.Errorf("the command's output could not be passed on: %w", err)
		}
	}
}

// write drops what the client did not ask for.
func write(to io.Writer, p []byte) error {
	if to == nil {
		return nil
	}
	_, err := to.Write(p)
	return err
}

// streamError is why a stream broke: what this side ended it for, or else what the cluster said.
func streamError(ctx context.Context, err error) error {
	if cause := context.Cause(ctx); cause != nil {
		return cause
	}
	return client.FromError(err)
}

func unknownEnd(message string) error {
	return &client.Failure{Class: client.Unavailable, Code: client.CodeOutcomeUnknown, Message: message}
}

// exitError is how a command ended, as the kubelet's API wants it.
func exitError(exited *insidepb.Exited) error {
	switch how := exited.GetExited().(type) {
	case *insidepb.Exited_Code:
		code := int(how.Code)
		if code == 0 {
			return nil
		}
		if code < 0 || code > 255 { // kubectl reads one byte, and refuses anything else
			code = 255
		}
		return utilexec.CodeExitError{Err: fmt.Errorf("command terminated with exit code %d", how.Code), Code: code}
	case *insidepb.Exited_Signal:
		err := fmt.Errorf("command terminated by signal %s", how.Signal)
		number := signalNumber(how.Signal)
		if number == 0 {
			return err
		}
		return utilexec.CodeExitError{Err: err, Code: 128 + number}
	}
	return unknownEnd("the command ended, and the answer does not say how")
}

// signals are Linux's, from 1 on. The machines run Linux whatever this is built for.
var signals = strings.Fields(`HUP INT QUIT ILL TRAP ABRT BUS FPE KILL USR1 SEGV USR2 PIPE ALRM TERM
	STKFLT CHLD CONT STOP TSTP TTIN TTOU URG XCPU XFSZ VTALRM PROF WINCH IO PWR SYS`)

// signalNumber is 0 for a signal it does not know. That the cluster says "KILL", and not "SIGKILL" or
// "9", is unverified, so all three are read.
func signalNumber(name string) int {
	if number, err := strconv.Atoi(name); err == nil && number > 0 && number < 65 {
		return number
	}
	return slices.Index(signals, strings.TrimPrefix(strings.ToUpper(name), "SIG")) + 1
}

// typist sends what the client types. Input and resizes come from two goroutines, and a gRPC stream
// takes one sender at a time.
type typist struct {
	mu     sync.Mutex
	stream insidepb.Inside_ExecClient
}

func (t *typist) send(request *insidepb.ExecRequest) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.stream.Send(request) != nil {
		return errSending
	}
	return nil
}

func (t *typist) typed(typed *insidepb.Typed) error {
	return t.send(&insidepb.ExecRequest{Request: &insidepb.ExecRequest_Typed{Typed: typed}})
}

func (t *typist) Write(p []byte) (int, error) {
	return inPieces(p, func(b []byte) error {
		return t.typed(&insidepb.Typed{Typed: &insidepb.Typed_Bytes{Bytes: b}})
	})
}

// resize passes sizes on until ctx ends.
func (t *typist) resize(ctx context.Context, sizes <-chan api.TermSize) {
	noSize := false
	for {
		select {
		case <-ctx.Done():
			return
		case size, open := <-sizes:
			// Once the client's stream of sizes has ended, virtual-kubelet repeats an empty size as fast as
			// it is read. Two in a row are that, and one may be a terminal that has no size yet.
			empty := size.Width == 0 || size.Height == 0
			if !open || empty && noSize {
				return
			}
			if noSize = empty; empty {
				continue
			}
			if t.typed(&insidepb.Typed{Typed: &insidepb.Typed_Resize{
				Resize: &insidepb.Resize{Columns: uint32(size.Width), Rows: uint32(size.Height)},
			}}) != nil {
				return
			}
		}
	}
}

// inPieces sends p in messages of a fair size. They are copies: gRPC may look at a message after Send
// has returned, and the caller of a Write uses its buffer again.
func inPieces(p []byte, send func([]byte) error) (int, error) {
	sent := 0
	for b := range slices.Chunk(bytes.Clone(p), piece) {
		if err := send(b); err != nil {
			return sent, err
		}
		sent += len(b)
	}
	return sent, nil
}

// Attach connects the streams of attach with a container that has an input or a terminal of its own, through the agent,
// until its run ends. How that ended is for the pod's status to say.
func (s *Streams) Attach(ctx context.Context, machine, container string, attach api.AttachIO) error {
	command := []string{mapping.AgentPath, agentv1.CommandAttach, "--container=" + container}
	if attach.Stdin() != nil {
		command = append(command, "--stdin")
	}
	return s.Exec(ctx, machine, command, attach, ExecOptions{User: asRoot, Cwd: "/"})
}

// Watch passes on what a container writes from now on, until it ends for good. It has no input.
func (s *Streams) Watch(ctx context.Context, machine string, attach api.AttachIO) error {
	stdout, stderr := attach.Stdout(), attach.Stderr()
	for _, out := range []io.WriteCloser{stdout, stderr} {
		if out != nil {
			defer out.Close()
		}
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	from, err := s.lines(ctx, machine, true, NoLine, 0)
	if err != nil {
		return logsError(err)
	}
	for {
		line, err := from.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		} else if err != nil {
			return streamError(ctx, err)
		}
		to := stdout
		if line.GetStream() == insidepb.Line_STREAM_ERRORS && !attach.TTY() {
			to = stderr
		}
		if err := write(to, []byte(line.GetLine()+"\n")); err != nil {
			return fmt.Errorf("the container's output could not be passed on: %w", err)
		}
	}
}

// PortForward carries one connection to a port of the machine, until the machine's side has ended or
// either side has failed. A client that ends its sending side still gets the rest of the answer.
//
// The caller closes the stream, as virtual-kubelet does; that ends a read that is still under way.
func (s *Streams) PortForward(ctx context.Context, machine string, port int32, stream io.ReadWriteCloser) error {
	return s.Connect(ctx, machine, "", port, stream)
}

// Connect is PortForward to an address of the machine's. An empty one is the cluster's choice.
func (s *Streams) Connect(ctx context.Context, machine, address string, port int32, stream io.ReadWriteCloser) error {
	if port < 1 || port > 65535 {
		return fmt.Errorf("%d is not a port", port)
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	tunnel, err := s.client.Inside.Tunnel(ctx)
	if err != nil {
		return client.FromError(err)
	}
	to := &insidepb.Port{Port: uint32(port)}
	if address != "" {
		to.Address = &address
	}
	// A failure to send shows in Recv, with its reason.
	_ = tunnel.Send(&insidepb.TunnelRequest{Request: &insidepb.TunnelRequest_Start{Start: &insidepb.TunnelStart{
		Machine: machine, To: &insidepb.TunnelStart_Port{Port: to},
	}}})

	quiet := time.AfterFunc(s.quiet, func() {
		cancel(fmt.Errorf("the client ended its side, and port %d then said nothing for %s", port, s.quiet))
	})
	quiet.Stop() // it runs only from the client's end on
	defer quiet.Stop()
	go func() {
		_, err := io.Copy(tunnelWriter{tunnel}, stream)
		switch {
		case err == nil:
			// The API has no message for the end of one side. That the cluster passes this on to the port
			// as such an end, and keeps the other direction open, is unverified.
			_ = tunnel.CloseSend()
			if ctx.Err() == nil {
				quiet.Reset(s.quiet)
			}
		case !errors.Is(err, errSending):
			// Not the end: the server in the pod would take a part for the whole.
			cancel(fmt.Errorf("the client's side broke off: %w", err))
		}
	}()

	for {
		chunk, err := tunnel.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return streamError(ctx, err)
		}
		running := quiet.Stop()
		if _, err := stream.Write(chunk.GetBytes()); err != nil {
			return fmt.Errorf("the client's side broke off: %w", err)
		}
		if running {
			quiet.Reset(s.quiet)
		}
	}
}

type tunnelWriter struct{ tunnel insidepb.Inside_TunnelClient }

func (w tunnelWriter) Write(p []byte) (int, error) {
	return inPieces(p, func(b []byte) error {
		if w.tunnel.Send(&insidepb.TunnelRequest{Request: &insidepb.TunnelRequest_Chunk{Chunk: &insidepb.Chunk{Bytes: b}}}) != nil {
			return errSending
		}
		return nil
	})
}
