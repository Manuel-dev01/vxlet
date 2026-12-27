package inside

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/virtual-kubelet/virtual-kubelet/errdefs"
	"github.com/virtual-kubelet/virtual-kubelet/node/api"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/remotecommand"
	"k8s.io/client-go/transport/spdy"
	utilexec "k8s.io/client-go/util/exec"
	kubeexec "k8s.io/utils/exec"

	"github.com/Manuel-dev01/vxlet/internal/mapping"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	insidepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/inside"
)

func TestLogs(t *testing.T) {
	noLeaks(t)
	at := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	// "old" is written after "two": the clock may be set back, and lines keep the order they came in.
	lines := []*insidepb.Line{
		{At: timestamppb.New(at), Line: "one"},
		{At: timestamppb.New(at.Add(2 * time.Second)), Line: "two", Stream: insidepb.Line_STREAM_ERRORS},
		{At: timestamppb.New(at.Add(-time.Minute)), Line: "old"},
		{At: timestamppb.New(at.Add(3*time.Second + 120*time.Millisecond)), Line: ""},
		{At: timestamppb.New(at.Add(4 * time.Second)), Line: "five"},
	}
	s := NewStreams(serve(t, &insides{logs: func(r *insidepb.LogsRequest, stream insidepb.Inside_LogsServer) error {
		if r.GetMachine() != "mch_1" {
			t.Errorf("asked for the logs of %q", r.GetMachine())
		}
		sent := lines
		if r.Tail != nil {
			sent = sent[max(0, len(sent)-int(r.GetTail())):]
		}
		for _, line := range sent {
			if err := stream.Send(line); err != nil {
				return err
			}
		}
		if r.GetFollow() {
			<-stream.Context().Done()
		}
		return nil
	}}))
	for _, test := range []struct {
		name string
		opts api.ContainerLogOpts
		want string
	}{
		{"all", api.ContainerLogOpts{}, "one\ntwo\nold\n\nfive\n"},
		{"tail", api.ContainerLogOpts{Tail: 2}, "\nfive\n"},
		{"no line", api.ContainerLogOpts{Tail: NoLine}, ""},
		{"since keeps its own moment", api.ContainerLogOpts{SinceTime: at.Add(2 * time.Second)}, "two\n\nfive\n"},
		// The last three lines, less the old one. With since first it would be "two" as well.
		{"tail before since", api.ContainerLogOpts{Tail: 3, SinceTime: at}, "\nfive\n"},
		{"since seconds of long ago", api.ContainerLogOpts{SinceSeconds: 1 << 31}, "one\ntwo\nold\n\nfive\n"},
		{"timestamps", api.ContainerLogOpts{Tail: 2, Timestamps: true},
			"2026-12-22T10:00:03.120000000Z \n2026-12-22T10:00:04.000000000Z five\n"},
		{"limit within a line", api.ContainerLogOpts{LimitBytes: 6}, "one\ntw"},
		{"limit at the end of a line, while following", api.ContainerLogOpts{LimitBytes: 8, Follow: true}, "one\ntwo\n"},
		{"limit counts timestamps", api.ContainerLogOpts{LimitBytes: 33, Timestamps: true}, "2026-12-22T10:00:00.000000000Z on"},
		{"limit counts only what is given", api.ContainerLogOpts{LimitBytes: 4, SinceTime: at.Add(time.Second)}, "two\n"},
		{"limit larger than the logs", api.ContainerLogOpts{LimitBytes: 99}, "one\ntwo\nold\n\nfive\n"},
	} {
		t.Run(test.name, func(t *testing.T) {
			logs, err := s.Logs(within(t), "mch_1", test.opts)
			if err != nil {
				t.Fatal(err)
			}
			defer logs.Close()
			got, err := io.ReadAll(iotestSmall{logs})
			if err != nil || string(got) != test.want {
				t.Errorf("got %q and %v, want %q", got, err, test.want)
			}
		})
	}
}

// iotestSmall reads a few bytes at a time, so that lines are cut across reads.
type iotestSmall struct{ io.Reader }

func (r iotestSmall) Read(p []byte) (int, error) { return r.Reader.Read(p[:min(len(p), 3)]) }

func TestLogsSinceSeconds(t *testing.T) {
	s := NewStreams(serve(t, &insides{logs: func(_ *insidepb.LogsRequest, stream insidepb.Inside_LogsServer) error {
		for _, ago := range []time.Duration{time.Hour, time.Minute} {
			line := &insidepb.Line{At: timestamppb.New(time.Now().Add(-ago)), Line: ago.String()}
			if err := stream.Send(line); err != nil {
				return err
			}
		}
		return nil
	}}))
	logs, err := s.Logs(within(t), "mch_1", api.ContainerLogOpts{SinceSeconds: 600})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := io.ReadAll(logs); err != nil || string(got) != "1m0s\n" {
		t.Errorf("got %q and %v", got, err)
	}
}

func TestLogsFollow(t *testing.T) {
	noLeaks(t)
	control, c, id := machine(t, &agent{})
	logs, err := NewStreams(c).Logs(within(t), id, api.ContainerLogOpts{Follow: true})
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range []string{"first", "second"} { // each is there before the next is written
		control.Log(id, insidepb.Line_STREAM_OUTPUT, line)
		got := make([]byte, len(line)+1)
		if _, err := io.ReadFull(logs, got); err != nil || string(got) != line+"\n" {
			t.Fatalf("got %q and %v", got, err)
		}
	}
	ended := make(chan error, 1)
	go func() {
		_, err := logs.Read(make([]byte, 1))
		ended <- err
	}()
	time.Sleep(20 * time.Millisecond) // most likely it waits by now; the test holds either way
	logs.Close()
	select {
	case err := <-ended:
		if !errors.Is(err, context.Canceled) { // and not DeadlineExceeded, which is the test's own end
			t.Errorf("a read that Close cut off gives %v", err)
		}
	case <-time.After(2 * patience):
		t.Fatal("nothing ended the read")
	}
}

func TestLogsRefused(t *testing.T) {
	_, c, _ := machine(t, &agent{})
	s := NewStreams(c)
	logs, err := s.Logs(within(t), "mch_none", api.ContainerLogOpts{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadAll(logs); !errdefs.IsNotFound(err) {
		t.Errorf("no such machine gives %v, want a not-found", err)
	}
	if _, err := s.Logs(within(t), "mch_none", api.ContainerLogOpts{Previous: true}); !errdefs.IsInvalidInput(err) {
		t.Errorf("previous gives %v, want invalid input", err)
	}
}

// pipes is an AttachIO in memory.
type pipes struct {
	in       io.Reader
	out, err *sink
	tty      bool
	sizes    chan api.TermSize
}

func (p *pipes) Stdin() io.Reader { return p.in }
func (p *pipes) Stdout() io.WriteCloser {
	if p.out == nil {
		return nil
	}
	return p.out
}
func (p *pipes) Stderr() io.WriteCloser {
	if p.err == nil {
		return nil
	}
	return p.err
}
func (p *pipes) TTY() bool                   { return p.tty }
func (p *pipes) Resize() <-chan api.TermSize { return p.sizes }

type sink struct {
	bytes.Buffer
	closed bool
	broken error
}

func (s *sink) Write(p []byte) (int, error) {
	if s.broken != nil {
		return 0, s.broken
	}
	return s.Buffer.Write(p)
}
func (s *sink) Close() error { s.closed = true; return nil }

func output(text string) *insidepb.Written {
	return &insidepb.Written{Written: &insidepb.Written_Output{Output: []byte(text)}}
}
func complaint(text string) *insidepb.Written {
	return &insidepb.Written{Written: &insidepb.Written_Errors{Errors: []byte(text)}}
}
func exited(code int32) *insidepb.Written {
	return &insidepb.Written{Written: &insidepb.Written_Exited{Exited: &insidepb.Exited{Exited: &insidepb.Exited_Code{Code: code}}}}
}
func killed(signal string) *insidepb.Written {
	return &insidepb.Written{Written: &insidepb.Written_Exited{Exited: &insidepb.Exited{Exited: &insidepb.Exited_Signal{Signal: signal}}}}
}

func TestExecEnds(t *testing.T) {
	noLeaks(t)
	broke := status.Error(codes.Unavailable, "the worker does not answer")
	for _, test := range []struct {
		name string
		said []*insidepb.Written
		end  error
		code int // kubectl's; -1 is an error that has none
	}{
		{"success", []*insidepb.Written{exited(0)}, nil, 0},
		{"exit 3", []*insidepb.Written{exited(3)}, nil, 3},
		{"exit out of range", []*insidepb.Written{exited(256)}, nil, 255},
		{"killed", []*insidepb.Written{killed("KILL")}, nil, 137},
		{"terminated, spelled long", []*insidepb.Written{killed("SIGTERM")}, nil, 143},
		{"a signal by number", []*insidepb.Written{killed("2")}, nil, 130},
		{"the last signal", []*insidepb.Written{killed("SYS")}, nil, 159},
		{"an unknown signal", []*insidepb.Written{killed("ODD")}, nil, -1},
		{"no end", []*insidepb.Written{output("x")}, nil, -1},
		{"an end that does not say how", []*insidepb.Written{{Written: &insidepb.Written_Exited{Exited: &insidepb.Exited{}}}}, nil, -1},
		{"taken over", []*insidepb.Written{{Written: &insidepb.Written_Taken{Taken: &insidepb.Taken{}}}}, nil, -1},
		{"broken off", []*insidepb.Written{output("x")}, broke, -1},
	} {
		t.Run(test.name, func(t *testing.T) {
			s := NewStreams(serve(t, &insides{exec: func(stream insidepb.Inside_ExecServer) error {
				for _, written := range test.said {
					if err := stream.Send(written); err != nil {
						return err
					}
				}
				return test.end
			}}))
			out := &sink{}
			err := s.Exec(within(t), "mch_1", []string{"x"}, &pipes{out: out}, ExecOptions{})
			// As virtual-kubelet looks at it: the bare type, and the interface of k8s.io/utils.
			exit, ok := err.(kubeexec.ExitError)
			switch {
			case test.code == 0 && err != nil, test.code != 0 && err == nil:
				t.Errorf("got %v", err)
			case test.code > 0 && (!ok || !exit.Exited() || exit.ExitStatus() != test.code):
				t.Errorf("got %#v, want the exit code %d", err, test.code)
			case test.code < 0 && ok:
				t.Errorf("got the exit code %d for an end that is not known", exit.ExitStatus())
			}
			if !out.closed {
				t.Error("the output was not closed")
			}
		})
	}
}

// startOf reads the first message of a command.
func startOf(t *testing.T, stream insidepb.Inside_ExecServer) *insidepb.ExecStart {
	request, err := stream.Recv()
	if err != nil {
		t.Errorf("no start came: %v", err)
	}
	return request.GetStart()
}

func TestExecWithoutInput(t *testing.T) {
	noLeaks(t)
	s := NewStreams(serve(t, &insides{exec: func(stream insidepb.Inside_ExecServer) error {
		start := startOf(t, stream)
		if exec := start.GetExec(); start.GetMachine() != "mch_1" || exec.GetUser() != "web" || exec.GetCwd() != "/srv" ||
			exec.GetEnv()["A"] != "1" || len(exec.GetEnv()) != 1 || exec.Terminal != nil || strings.Join(exec.GetCommand(), " ") != "cat -" {
			t.Errorf("the start is %v", start)
		}
		// A command that reads its input has to meet its end, or it waits for ever.
		if request, err := stream.Recv(); err != nil || !request.GetTyped().GetEnd() {
			t.Errorf("got %v and %v, want the end of the input", request, err)
		}
		stream.Send(output("out"))
		stream.Send(complaint("err"))
		return stream.Send(exited(0))
	}}))
	out, errs := &sink{}, &sink{}
	opts := ExecOptions{User: "web", Cwd: "/srv", Env: map[string]string{"A": "1"}}
	if err := s.Exec(within(t), "mch_1", []string{"cat", "-"}, &pipes{out: out, err: errs}, opts); err != nil {
		t.Fatal(err)
	}
	if out.String() != "out" || errs.String() != "err" {
		t.Errorf("got %q and %q", out, errs)
	}
}

// An input that breaks off is not an input that ends: `tar x` would keep half of the files.
func TestExecInputBreaks(t *testing.T) {
	noLeaks(t)
	saw := make(chan bool, 1)
	s := NewStreams(serve(t, &insides{exec: func(stream insidepb.Inside_ExecServer) error {
		end := false
		for {
			request, err := stream.Recv()
			if err != nil {
				saw <- end
				return err
			}
			end = end || request.GetTyped().GetEnd()
		}
	}}))
	broke := errors.New("reset by peer")
	in := io.MultiReader(strings.NewReader("half"), failing{broke})
	if err := s.Exec(within(t), "mch_1", []string{"tar", "x"}, &pipes{in: in}, ExecOptions{}); !errors.Is(err, broke) {
		t.Errorf("got %v, want %v", err, broke)
	}
	if <-saw {
		t.Error("the command was told that its input had ended")
	}
}

type failing struct{ err error }

func (f failing) Read([]byte) (int, error) { return 0, f.err }

func TestExecEndsWithItsClient(t *testing.T) {
	noLeaks(t)
	running, ended := make(chan struct{}), make(chan struct{})
	s := NewStreams(serve(t, &insides{exec: func(stream insidepb.Inside_ExecServer) error {
		stream.Send(output("x"))
		close(running)
		<-stream.Context().Done()
		close(ended)
		return nil
	}}))
	t.Run("gone", func(t *testing.T) {
		ctx, cancel := context.WithCancel(within(t))
		go func() { <-running; cancel() }()
		err := s.Exec(ctx, "mch_1", []string{"sleep", "9"}, &pipes{tty: true, sizes: make(chan api.TermSize)}, ExecOptions{})
		if !errors.Is(err, context.Canceled) {
			t.Errorf("got %v", err)
		}
		select {
		case <-ended:
		case <-time.After(patience):
			t.Error("the command's stream is still open")
		}
	})
	t.Run("not reading", func(t *testing.T) {
		running, ended = make(chan struct{}), make(chan struct{})
		broke := errors.New("broken pipe")
		if err := s.Exec(within(t), "mch_1", []string{"yes"}, &pipes{out: &sink{broken: broke}}, ExecOptions{}); !errors.Is(err, broke) {
			t.Errorf("got %v", err)
		}
		select {
		case <-ended:
		case <-time.After(patience):
			t.Error("the command's stream is still open")
		}
	})
}

// sent keeps the sizes that a command is sent.
type sent struct {
	insidepb.Inside_ExecClient
	columns []uint32
}

func (s *sent) Send(r *insidepb.ExecRequest) error {
	s.columns = append(s.columns, r.GetTyped().GetResize().GetColumns())
	return nil
}

// virtual-kubelet repeats an empty size without end once the client's sizes have ended. A single one is
// a terminal that has no size yet.
func TestResizeEnds(t *testing.T) {
	stream := &sent{}
	sizes := make(chan api.TermSize)
	ended := make(chan struct{})
	go func() {
		(&typist{stream: stream}).resize(context.Background(), sizes)
		close(ended)
	}()
	defer func() {
		if !slices.Equal(stream.columns, []uint32{80, 132}) {
			t.Errorf("the sizes sent are %v columns wide", stream.columns)
		}
	}()
	for _, width := range []uint16{0, 80, 0, 132, 0, 0} {
		select {
		case sizes <- api.TermSize{Width: width, Height: width}:
		case <-ended:
			t.Fatalf("it ended before the size %d", width)
		}
	}
	select {
	case <-ended:
	case <-time.After(patience):
		t.Fatal("it goes on reading")
	}
}

// kubelet serves s as vxlet's kubelet server will, with the container's name for the machine.
func kubelet(t *testing.T, s *Streams) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(api.PodHandler(api.PodHandlerConfig{
		RunInContainer: func(ctx context.Context, _, _, container string, cmd []string, attach api.AttachIO) error {
			return s.Exec(ctx, container, cmd, attach, ExecOptions{})
		},
		PortForward: func(ctx context.Context, _, pod string, port int32, stream io.ReadWriteCloser) error {
			return s.PortForward(ctx, pod, port, stream)
		},
	}, false))
	t.Cleanup(server.Close)
	return server
}

// The whole way of a `kubectl exec`: client-go's client, virtual-kubelet's server, and the streams.
func TestExecThroughTheKubeletAPI(t *testing.T) {
	resized := make(chan struct{})
	s := NewStreams(serve(t, &insides{exec: func(stream insidepb.Inside_ExecServer) error {
		start := startOf(t, stream)
		if terminal := start.GetExec().GetTerminal(); terminal != nil {
			if terminal.GetColumns() == 0 || terminal.GetRows() == 0 || start.GetExec().GetEnv()["TERM"] == "" {
				t.Errorf("the start of a terminal is %v", start)
			}
		}
		for {
			request, err := stream.Recv()
			if err != nil {
				return err
			}
			switch typed := request.GetTyped().GetTyped().(type) {
			case *insidepb.Typed_Bytes:
				stream.Send(output(string(typed.Bytes)))
			case *insidepb.Typed_Resize:
				if typed.Resize.GetColumns() != 132 || typed.Resize.GetRows() != 43 {
					t.Errorf("the size is %v", typed.Resize)
				}
				close(resized)
			case *insidepb.Typed_End:
				stream.Send(complaint("bye"))
				return stream.Send(exited(42))
			}
		}
	}}))
	server := kubelet(t, s)
	exec := func(query string, options remotecommand.StreamOptions) error {
		target, err := url.Parse(server.URL + "/exec/default/web/mch_1?command=cat&" + query)
		if err != nil {
			t.Fatal(err)
		}
		executor, err := remotecommand.NewSPDYExecutor(&rest.Config{}, "POST", target)
		if err != nil {
			t.Fatal(err)
		}
		return executor.StreamWithContext(within(t), options)
	}
	wantCode := func(err error) {
		t.Helper()
		if exit, ok := err.(utilexec.CodeExitError); !ok || exit.Code != 42 {
			t.Errorf("kubectl gets %v, want the exit code 42", err)
		}
	}

	t.Run("pipe", func(t *testing.T) {
		input := strings.Repeat("0123456789abcdef", 40<<10) // 640 KiB, more than the buffers on the way hold
		var out, errs bytes.Buffer
		wantCode(exec("input=1&output=1&error=1", remotecommand.StreamOptions{
			Stdin: strings.NewReader(input), Stdout: &out, Stderr: &errs,
		}))
		if out.String() != input || errs.String() != "bye" {
			t.Errorf("got %d bytes of %d, and %q", out.Len(), len(input), errs.String())
		}
	})
	t.Run("terminal", func(t *testing.T) {
		var out bytes.Buffer
		in, typing := io.Pipe()
		go func() {
			<-resized
			io.WriteString(typing, "ls\r")
			typing.Close()
		}()
		sizes := make(sizeQueue, 1)
		sizes <- remotecommand.TerminalSize{Width: 132, Height: 43}
		defer close(sizes)
		wantCode(exec("input=1&output=1&tty=1", remotecommand.StreamOptions{
			Stdin: in, Stdout: &out, Tty: true, TerminalSizeQueue: sizes,
		}))
		if out.String() != "ls\rbye" { // a terminal has one output
			t.Errorf("got %q", out.String())
		}
	})
}

type sizeQueue chan remotecommand.TerminalSize

func (q sizeQueue) Next() *remotecommand.TerminalSize {
	size, ok := <-q
	if !ok {
		return nil
	}
	return &size
}

func TestAttach(t *testing.T) {
	var asked *insidepb.LogsRequest
	var command []string
	s := NewStreams(serve(t, &insides{
		logs: func(r *insidepb.LogsRequest, stream insidepb.Inside_LogsServer) error {
			asked = r
			return errors.Join(stream.Send(&insidepb.Line{Line: "out"}), stream.Send(&insidepb.Line{Line: "err", Stream: insidepb.Line_STREAM_ERRORS}))
		},
		exec: func(stream insidepb.Inside_ExecServer) error {
			first, err := stream.Recv()
			if err != nil {
				return err
			}
			command = first.GetStart().GetExec().GetCommand()
			return errors.Join(stream.Send(output("from it")), stream.Send(exited(0)))
		},
	}))
	// A container without an input is watched by its log, from now on.
	p := &pipes{out: &sink{}, err: &sink{}}
	if err := s.Watch(within(t), "mch_1", p); err != nil || p.out.String() != "out\n" || p.err.String() != "err\n" {
		t.Errorf("got %v, %q, %q", err, p.out.String(), p.err.String())
	}
	if !asked.GetFollow() || asked.Tail == nil || asked.GetTail() != 0 {
		t.Errorf("asked for %v", asked)
	}
	for _, input := range []bool{false, true} {
		var in io.Reader
		want := []string{mapping.AgentPath, "attach", "--container=main"}
		if input {
			in, want = strings.NewReader("typed"), append(want, "--stdin")
		}
		p := &pipes{in: in, out: &sink{}, err: &sink{}}
		if err := s.Attach(within(t), "mch_1", "main", p); err != nil || p.out.String() != "from it" || !slices.Equal(command, want) {
			t.Errorf("got %v and %q from %q", err, p.out.String(), command)
		}
	}
}

func chunk(b []byte) *insidepb.Chunk { return &insidepb.Chunk{Bytes: b} }

// answersLate is a server in the pod that answers only once it has the whole request.
func answersLate(t *testing.T, answer []byte) *insides {
	return &insides{tunnel: func(stream insidepb.Inside_TunnelServer) error {
		request, err := stream.Recv()
		if start := request.GetStart(); err != nil || start.GetMachine() != "mch_1" || start.GetPort().GetPort() != 8080 {
			t.Errorf("the start is %v, with %v", request, err)
		}
		var got []byte
		for {
			request, err := stream.Recv()
			if err == io.EOF {
				break
			}
			if err != nil {
				return err
			}
			got = append(got, request.GetChunk().GetBytes()...)
		}
		if string(got) != "request" {
			t.Errorf("the server got %q", got)
		}
		time.Sleep(20 * time.Millisecond) // an early hang-up shows
		for len(answer) > 0 {
			n := min(len(answer), 10_000)
			if err := stream.Send(chunk(answer[:n])); err != nil {
				return err
			}
			answer = answer[n:]
		}
		return nil
	}}
}

// local is the client's end of a forwarded connection.
type local struct {
	io.Reader
	io.Writer
}

func (local) Close() error { return nil }

func TestPortForwardHalfClosed(t *testing.T) {
	noLeaks(t)
	answer := bytes.Repeat([]byte("answer "), 100<<10)
	var got bytes.Buffer
	err := NewStreams(serve(t, answersLate(t, answer))).
		PortForward(within(t), "mch_1", 8080, local{strings.NewReader("request"), &got})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got.Bytes(), answer) {
		t.Errorf("got %d bytes of the answer, want %d", got.Len(), len(answer))
	}
}

// The same through virtual-kubelet's server, as `kubectl port-forward` speaks to it.
func TestPortForwardThroughTheKubeletAPI(t *testing.T) {
	answer := bytes.Repeat([]byte("answer "), 100<<10)
	server := kubelet(t, NewStreams(serve(t, answersLate(t, answer))))
	target, err := url.Parse(server.URL + "/portForward/default/mch_1")
	if err != nil {
		t.Fatal(err)
	}
	transport, upgrader, err := spdy.RoundTripperFor(&rest.Config{})
	if err != nil {
		t.Fatal(err)
	}
	httpClient := server.Client()
	httpClient.Transport = transport
	conn, _, err := spdy.NewDialerForStreaming(upgrader, httpClient, "POST", target).Dial("portforward.k8s.io")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	open := func(kind string) io.ReadWriteCloser {
		stream, err := conn.CreateStream(map[string][]string{
			corev1.StreamType:                 {kind},
			corev1.PortHeader:                 {"8080"},
			corev1.PortForwardRequestIDHeader: {"0"},
		})
		if err != nil {
			t.Fatal(err)
		}
		return stream
	}
	errs := open(corev1.StreamTypeError)
	errs.Close() // the client only reads it
	data := open(corev1.StreamTypeData)
	io.WriteString(data, "request")
	data.Close()
	timeout := time.AfterFunc(patience, func() { conn.Close() })
	defer timeout.Stop()
	if got, _ := io.ReadAll(data); !bytes.Equal(got, answer) {
		t.Errorf("got %d bytes of the answer, want %d", len(got), len(answer))
	}
	if said, _ := io.ReadAll(errs); len(said) > 0 {
		t.Errorf("the error stream says %q", said)
	}
}

func TestPortForwardEnds(t *testing.T) {
	noLeaks(t)
	broke := errors.New("reset by peer")
	halfClosed := make(chan bool, 1)
	untilEnd := func(stream insidepb.Inside_TunnelServer) error {
		for {
			if _, err := stream.Recv(); err != nil {
				halfClosed <- err == io.EOF
				<-stream.Context().Done()
				return nil
			}
		}
	}
	nothing := func(insidepb.Inside_TunnelServer) error {
		st, err := status.New(codes.Unavailable, "nothing listens there").WithDetails(&insidepb.NothingListens{})
		if err != nil {
			t.Error(err)
		}
		return st.Err()
	}
	hangsUp := func(stream insidepb.Inside_TunnelServer) error { return stream.Send(chunk([]byte("bye"))) }

	t.Run("the server hangs up first", func(t *testing.T) {
		in, typing := io.Pipe() // the client does not end its side
		defer typing.Close()    // as virtual-kubelet does after PortForward
		var got bytes.Buffer
		err := NewStreams(serve(t, &insides{tunnel: hangsUp})).PortForward(within(t), "mch_1", 80, local{in, &got})
		if err != nil || got.String() != "bye" {
			t.Errorf("got %q and %v", got.String(), err)
		}
	})
	t.Run("nothing listens", func(t *testing.T) {
		in, typing := io.Pipe()
		defer typing.Close()
		err := NewStreams(serve(t, &insides{tunnel: nothing})).PortForward(within(t), "mch_1", 80, local{in, io.Discard})
		if !client.Is(err, "nothing-listens") {
			t.Errorf("got %v", err)
		}
	})
	t.Run("the client breaks off", func(t *testing.T) {
		in := io.MultiReader(strings.NewReader("half"), failing{broke})
		err := NewStreams(serve(t, &insides{tunnel: untilEnd})).PortForward(within(t), "mch_1", 80, local{in, io.Discard})
		if !errors.Is(err, broke) {
			t.Errorf("got %v", err)
		}
		if <-halfClosed {
			t.Error("the server took the break for the end of the request")
		}
	})
	t.Run("the client is gone and the server stays", func(t *testing.T) {
		s := NewStreams(serve(t, &insides{tunnel: untilEnd}))
		s.quiet = 30 * time.Millisecond
		err := s.PortForward(within(t), "mch_1", 80, local{strings.NewReader(""), io.Discard})
		if err == nil || !strings.Contains(err.Error(), "said nothing") {
			t.Errorf("got %v", err)
		}
		if !<-halfClosed {
			t.Error("the server did not see the client's end")
		}
	})
	t.Run("a slow answer is not quiet", func(t *testing.T) {
		s := NewStreams(serve(t, &insides{tunnel: func(stream insidepb.Inside_TunnelServer) error {
			for range 8 {
				time.Sleep(50 * time.Millisecond)
				stream.Send(chunk([]byte("x")))
			}
			return nil
		}}))
		s.quiet = 200 * time.Millisecond
		var got bytes.Buffer
		if err := s.PortForward(within(t), "mch_1", 80, local{strings.NewReader(""), &got}); err != nil || got.Len() != 8 {
			t.Errorf("got %q and %v", got.String(), err)
		}
	})
	t.Run("no port", func(t *testing.T) {
		for _, port := range []int32{0, -1, 65536} {
			if err := NewStreams(nil).PortForward(within(t), "mch_1", port, nil); err == nil {
				t.Errorf("%d is taken for a port", port)
			}
		}
	})
}
