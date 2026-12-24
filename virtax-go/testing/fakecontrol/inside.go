package fakecontrol

import (
	"context"
	"io"
	"maps"
	"slices"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	insidepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/inside"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// answerPiece is the size of the chunks an answer comes in. Whether a cluster splits one is unverified; here a large
// one is, so that a caller who takes the first chunk for the whole is caught.
const answerPiece = 32 << 10

// Command is a command that Inside.Exec was given.
type Command struct {
	Machine string
	// Hostname is the machine's: the name it had when it last started.
	Hostname string
	Args     []string
	// Env is all the command gets: what the image says, then the stores of env_from, the machine's own
	// variables, and those given with the command, each over the one before.
	Env       map[string]string
	User, Cwd string
	Terminal  bool
	// Input is all that was typed until the end of the input. A command that talks with its caller is
	// more than the fake can play.
	Input []byte
}

// Ran is what a command wrote and how it ended.
type Ran struct {
	Output, Errors []byte
	Code           int32
	Signal         string // such as "KILL", in place of Code
}

// insideServer has no Join: vxlet does not call it.
type insideServer struct {
	insidepb.UnimplementedInsideServer
	*Control
}

// running finds a machine that something can be asked of now. That one which is not running answers
// "wrong-phase", and not "unreachable", is unverified.
func (s insideServer) running(id string) (*machine, error) {
	m, err := s.machine(id)
	switch {
	case err != nil:
		return nil, err
	case m.Shape.GetKind() == modelpb.Kind_KIND_EFI:
		return nil, noInit(id)
	case m.Phase != modelpb.Phase_PHASE_RUNNING:
		return nil, wrongPhase(m)
	}
	if w := s.worker(m.GetOn()); w != nil && w.dead {
		return nil, unreachable(id)
	}
	return m, nil
}

// lasting is a call's context that also ends when the machine can no longer answer.
func lasting(call, machine context.Context) (context.Context, func()) {
	ctx, cancel := context.WithCancel(call)
	stop := context.AfterFunc(machine, cancel)
	return ctx, func() { stop(); cancel() }
}

func (s insideServer) Exec(stream insidepb.Inside_ExecServer) error {
	request, err := stream.Recv()
	if err != nil {
		return err
	}
	start := request.GetStart()
	if start == nil {
		return notGiven("start")
	}
	asked := start.GetExec()
	if asked.GetKeep() {
		return status.Error(codes.Unimplemented, "the fake keeps no command running for another caller")
	}
	s.mu.Lock()
	m, err := s.running(start.GetMachine())
	if err != nil {
		s.mu.Unlock()
		return err
	}
	command := Command{
		Machine: m.Id, Hostname: m.hostname, Args: asked.GetCommand(), Env: s.environment(m),
		User: asked.GetUser(), Cwd: asked.GetCwd(), Terminal: asked.GetTerminal() != nil,
	}
	run, life := s.exec, m.life
	s.mu.Unlock()
	maps.Copy(command.Env, asked.GetEnv())
	if err := stream.SendHeader(metadata.MD{}); err != nil {
		return err
	}

	// A closed stream ends the input too. Whether it does on a cluster is unverified.
	for typing := true; typing; {
		request, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		switch typed := request.GetTyped().GetTyped().(type) {
		case *insidepb.Typed_Bytes:
			command.Input = append(command.Input, typed.Bytes...)
		case *insidepb.Typed_End:
			typing = !typed.End
		case *insidepb.Typed_Signal:
			return exited(stream, Ran{Signal: strings.TrimPrefix(typed.Signal.String(), "SIGNAL_")})
		}
	}

	ctx, done := lasting(stream.Context(), life)
	defer done()
	var ran Ran
	timed := ctx
	if asked.Timeout != nil {
		var cancel context.CancelFunc
		timed, cancel = context.WithTimeout(ctx, time.Duration(asked.GetTimeout())*time.Second)
		defer cancel()
	}
	if run != nil {
		ran, err = run(timed, command)
	}
	switch {
	case life.Err() != nil:
		return unreachable(command.Machine)
	case timed.Err() != nil && ctx.Err() == nil:
		ran.Code, ran.Signal = 0, "KILL" // the cluster ends it; that it says so with this signal is unverified
	case err != nil:
		return err
	}
	return exited(stream, ran)
}

func exited(stream insidepb.Inside_ExecServer, ran Ran) error {
	how := &insidepb.Exited{Exited: &insidepb.Exited_Code{Code: ran.Code}}
	if ran.Signal != "" {
		how.Exited = &insidepb.Exited_Signal{Signal: ran.Signal}
	}
	var all []*insidepb.Written
	if len(ran.Output) > 0 {
		all = append(all, &insidepb.Written{Written: &insidepb.Written_Output{Output: ran.Output}})
	}
	if len(ran.Errors) > 0 {
		all = append(all, &insidepb.Written{Written: &insidepb.Written_Errors{Errors: ran.Errors}})
	}
	for _, written := range append(all, &insidepb.Written{Written: &insidepb.Written_Exited{Exited: how}}) {
		if err := stream.Send(written); err != nil {
			return err
		}
	}
	return nil
}

// environment is the variables that a new process in a machine gets now.
func (c *Control) environment(m *machine) map[string]string {
	env := map[string]string{}
	if d, ok := c.disks.get(find(m.Shape, bootBlock).GetBlock().GetDisk()); ok {
		maps.Copy(env, d.GetSays().GetEnv())
	}
	for _, id := range m.Inside.GetEnvironment().GetEnvFrom() {
		if s, ok := c.stores.get(id); ok {
			for name, value := range s.values {
				env[name] = string(value)
			}
		}
	}
	for name, value := range m.Inside.GetEnvironment().GetEnv() {
		env[name] = value.GetValue()
		if ref := value.GetSecret(); ref != nil {
			delete(env, name)
			if s, ok := c.stores.get(ref.GetStore()); ok {
				env[name] = string(s.values[ref.GetName()])
			}
		}
	}
	return env
}

// Logs gives the lines that Log added. What a fork shows of its source's lines is unverified;
// here it shows none.
func (s insideServer) Logs(r *insidepb.LogsRequest, stream insidepb.Inside_LogsServer) error {
	s.mu.Lock()
	m, err := s.running(r.GetMachine())
	if err != nil {
		s.mu.Unlock()
		return err
	}
	next, life := 0, m.life // a stopped machine gives no log, as a real cluster showed
	if r.Tail != nil {
		next = max(0, len(m.lines)-int(r.GetTail()))
	}
	s.mu.Unlock()
	if err := stream.SendHeader(metadata.MD{}); err != nil {
		return err
	}
	for {
		s.mu.Lock()
		lines, changed := m.lines[next:], s.changed
		s.mu.Unlock()
		for _, line := range lines {
			next++
			if err := stream.Send(line); err != nil {
				return err
			}
		}
		if !r.GetFollow() {
			return nil
		}
		select {
		case <-changed:
		case <-life.Done():
			return nil
		case <-stream.Context().Done():
			return stream.Context().Err()
		}
	}
}

// Call passes one request to a guest service and gives its answer, or its status as the service gave it.
// How a cluster passes that status on is unverified.
func (s insideServer) Call(stream insidepb.Inside_CallServer) error {
	request, err := stream.Recv()
	if err != nil {
		return err
	}
	start := request.GetStart()
	if start == nil {
		return notGiven("start")
	}
	s.mu.Lock()
	m, err := s.running(start.GetMachine())
	if err != nil {
		s.mu.Unlock()
		return err
	}
	uses := false
	for _, use := range m.Inside.GetServices() {
		uses = uses || use.GetService() == start.GetService()
	}
	g, life := m.guests[start.GetService()], m.life
	s.mu.Unlock()
	switch {
	case !uses:
		return failure(client.Missing, "the machine has no such guest service", &insidepb.NoSuchService{Service: start.GetService()})
	case g == nil: // it was given to the machine just now, and has not started
		return unreachable(start.GetMachine())
	}
	call := g.calls[start.GetMethod()]
	if call == nil {
		return status.Error(codes.Unimplemented, "the guest service "+g.name+" has no unary method "+start.GetMethod())
	}
	if err := stream.SendHeader(metadata.MD{}); err != nil {
		return err
	}

	var body []byte
	for {
		request, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		body = append(body, request.GetChunk().GetBytes()...)
	}
	ctx, done := lasting(stream.Context(), life)
	defer done()
	answer, err := call(ctx, body)
	if life.Err() != nil {
		return unreachable(start.GetMachine())
	}
	if err != nil {
		return err
	}
	for {
		piece := answer[:min(len(answer), answerPiece)]
		answer = answer[len(piece):]
		if err := stream.Send(&insidepb.Chunk{Bytes: piece}); err != nil {
			return err
		}
		if len(answer) == 0 {
			return nil
		}
	}
}

func (s insideServer) Environment(_ context.Context, r *insidepb.EnvironmentRequest) (*clusterpb.Placed, error) {
	return s.change(r.GetMachine(), func(m *machine) error {
		if m.Shape.GetKind() == modelpb.Kind_KIND_EFI {
			return noInit(m.Id)
		}
		if err := s.environmentThere(r.GetEnvironment()); err != nil {
			return err
		}
		// Init writes the new files and leaves the others there, as a real cluster showed.
		if m.left == nil {
			m.left = map[string]*modelpb.SecretRef{}
		}
		for _, file := range m.Inside.GetEnvironment().GetFiles() {
			m.left[file.GetPath()] = file.GetSecret()
		}
		for _, path := range m.removed {
			delete(m.left, path)
		}
		// One that was removed is not written again when nothing about it changed.
		m.removed = slices.DeleteFunc(m.removed, func(path string) bool {
			at := func(file *modelpb.SecretFile) bool { return file.GetPath() == path }
			had, has := slices.IndexFunc(m.Inside.GetEnvironment().GetFiles(), at), slices.IndexFunc(r.GetEnvironment().GetFiles(), at)
			return had < 0 || has < 0 || !proto.Equal(m.Inside.GetEnvironment().GetFiles()[had], r.GetEnvironment().GetFiles()[has])
		})
		for _, file := range r.GetEnvironment().GetFiles() {
			delete(m.left, file.GetPath())
		}
		m.Inside.Environment = r.GetEnvironment()
		return nil
	})
}

// Services sets the whole list. Init hands a new configuration on after the answer.
func (s insideServer) Services(_ context.Context, r *insidepb.ServicesRequest) (*clusterpb.Placed, error) {
	return s.change(r.GetMachine(), func(m *machine) error {
		if m.Shape.GetKind() == modelpb.Kind_KIND_EFI {
			return noInit(m.Id)
		}
		if err := s.servicesThere(r.GetServices()); err != nil {
			return err
		}
		m.Inside.Services = r.GetServices()
		s.kick(m)
		return nil
	})
}
