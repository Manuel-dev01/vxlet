// Command spike is spike S3: it runs a machine through virtax-go on a real cluster, and prints the
// facts about the API that the docs leave open.
//
//	export VIRTAX_API=http://SERVER_IP:7400 VIRTAX_API_KEY=...
//	go run ./examples/spike -run s3-1 -network vxlet-dev [-agent-machine mch_...]
//
// Everything it makes carries the label vxlet.dev/run=<run>, and is removed by that label at the
// end, also after a failure or Ctrl-C. A line that starts with FACT answers one of S3's questions.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	clusterapi "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/cluster"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	networkpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/network"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

const (
	labelCluster = "vxlet.dev/cluster"
	labelRun     = "vxlet.dev/run"

	stopped = modelpb.Phase_PHASE_STOPPED
	running = modelpb.Phase_PHASE_RUNNING
)

func main() {
	var s spike
	flag.StringVar(&s.run, "run", "s3-"+time.Now().UTC().Format("0102-150405"), "the run id, for the label "+labelRun)
	flag.StringVar(&s.network, "network", "vxlet-dev", "the name of the network to put the machine on")
	flag.StringVar(&s.agentMachine, "agent-machine", "", "a machine with the guest service vxlet-agent (from S1); its calls are skipped when empty")
	flag.StringVar(&s.image, "image", "docker.io/library/alpine:3.21", "the image to boot, which must have sh")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := s.main(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "spike:", err)
		os.Exit(1)
	}
}

type spike struct {
	run, network, agentMachine, image string

	client *client.Client

	mu     sync.Mutex
	events []uint64 // the position of every event seen
}

func (s *spike) labels() map[string]string {
	return map[string]string{labelCluster: "dev", labelRun: s.run}
}

func (s *spike) described(name string) *modelpb.Described {
	return &modelpb.Described{Name: &name, Labels: &modelpb.Labels{Labels: s.labels()}}
}

func (s *spike) main(ctx context.Context) (err error) {
	if s.run == "" {
		return errors.New("-run must not be empty: the cleanup goes by it")
	}
	if s.client, err = client.Connect(client.FromEnv()); err != nil {
		return err
	}
	defer func() { _ = s.client.Close() }()
	fmt.Println("run", s.run)

	version, err := s.client.Cluster.Version(ctx, &clusterapi.VersionRequest{})
	if err != nil {
		return fmt.Errorf("version: %w", err)
	}
	fmt.Printf("version: %v\n", version)
	totals, err := s.client.Cluster.Totals(ctx, &clusterapi.TotalsRequest{})
	if err != nil {
		return fmt.Errorf("totals: %w", err)
	}
	fmt.Printf("totals: %v\n", totals)

	network, err := s.findNetwork(ctx)
	if err != nil {
		return err
	}

	// From here on there may be something to remove. The context of the run may have ended by then,
	// so the cleanup has one of its own.
	defer func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Minute)
		defer cancel()
		err = errors.Join(err, s.cleanup(ctx))
	}()

	watching, stop := context.WithCancel(ctx)
	followed := make(chan struct{})
	go func() {
		defer close(followed)
		s.follow(watching)
	}()
	defer func() {
		stop()
		<-followed
	}()

	machine, err := s.create(ctx, network)
	if err != nil {
		return err
	}
	if err := s.exec(ctx, machine); err != nil {
		return err
	}
	s.failures(ctx, machine)
	if s.agentMachine != "" {
		if err := s.agent(ctx); err != nil {
			return err
		}
	} else {
		fmt.Println("agent: skipped, as no -agent-machine was given")
	}
	if err := s.stops(ctx, machine); err != nil {
		return err
	}
	removed, err := s.client.Machine.Remove(ctx, &machinepb.RemoveRequest{Machine: machine})
	if err != nil {
		return fmt.Errorf("remove the machine: %w", err)
	}
	fmt.Printf("removed %s; the disks left are %v\n", removed.GetRemoved(), removed.GetLeft())
	return s.replay(ctx)
}

func (s *spike) findNetwork(ctx context.Context) (string, error) {
	list, err := s.client.Network.List(ctx, &networkpb.ListRequest{Matching: &modelpb.Matching{Name: &s.network}})
	if err != nil {
		return "", fmt.Errorf("list networks: %w", err)
	}
	for _, network := range list.GetNetworks() {
		if network.GetName() == s.network {
			fmt.Printf("network: %s is %s\n", s.network, network.GetId())
			return network.GetId(), nil
		}
	}
	return "", fmt.Errorf("there is no network named %q", s.network)
}

func (s *spike) follow(ctx context.Context) {
	err := s.client.Follow(ctx, client.Handler{
		Resync: func(context.Context) { fmt.Println("event: the stream is open") },
		Event: func(_ context.Context, event *clusterapi.Event) {
			s.mu.Lock()
			first := len(s.events) == 0
			s.events = append(s.events, event.GetAt())
			s.mu.Unlock()
			if first {
				fmt.Printf("FACT the first event's at is %d\n", event.GetAt())
			}
			fmt.Printf("event: %v\n", event)
		},
		Broke: func(err error) { fmt.Println("event: the stream broke:", err) },
	})
	if ctx.Err() == nil {
		fmt.Println("event: following ended:", err)
	}
}

// create makes the boot disk and a machine that ignores TERM, so that a stop takes its whole grace.
func (s *spike) create(ctx context.Context, network string) (string, error) {
	disk, err := s.client.Disk.FromImage(ctx, &diskpb.FromImageRequest{Image: s.image, Described: s.described("spike-" + s.run)})
	if err != nil {
		return "", fmt.Errorf("make the disk (a failure here may mean that the label keys are not accepted): %w", err)
	}
	making, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	began := time.Now()
	if disk, err = s.client.DiskReady(making, disk.GetId()); err != nil {
		return "", fmt.Errorf("wait for the disk: %w", err)
	}
	fmt.Printf("disk %s was ready after %v\n", disk.GetId(), time.Since(began))

	placed, err := s.client.Machine.Create(ctx, &machinepb.CreateRequest{
		Start: &modelpb.Start{From: &modelpb.Start_Oci{Oci: &modelpb.FromOci{
			Disk: disk.GetId(),
			Size: &modelpb.Size{Cpus: 1, Memory: 512 << 20},
			Inside: &modelpb.Inside{
				Run:         &modelpb.Run{Command: []string{"sh", "-c", `trap "" TERM; while :; do sleep 1; done`}},
				Environment: &modelpb.Environment{},
			},
		}}},
		Described: s.described("spike-" + s.run),
		Devices:   []*modelpb.Device{{Kind: &modelpb.Device_Net{Net: &modelpb.NetDevice{Name: "eth0", Network: network}}}},
	})
	if err != nil {
		return "", fmt.Errorf("create the machine: %w", err)
	}
	fmt.Printf("FACT Create answers with these devices: %v\n", placed.GetShape().GetDevices())
	fmt.Printf("FACT the address in Create's answer is %q\n", address(placed))

	if placed, err = s.until(ctx, placed.GetId(), running); err != nil {
		return "", err
	}
	fmt.Printf("machine %s runs on %s with the address %q\n", placed.GetId(), placed.GetOn(), address(placed))

	list, err := s.client.Machine.List(ctx, &machinepb.ListRequest{Matching: &modelpb.Matching{Labels: s.labels()}})
	if err != nil {
		return "", fmt.Errorf("list by label: %w", err)
	}
	found := slices.ContainsFunc(list.GetMachines(), func(m *clusterpb.Placed) bool { return m.GetId() == placed.GetId() })
	fmt.Printf("FACT the label keys %s and %s are accepted; List by them finds the machine: %v, among %d\n",
		labelCluster, labelRun, found, len(list.GetMachines()))
	return placed.GetId(), nil
}

func address(placed *clusterpb.Placed) string {
	for _, device := range placed.GetShape().GetDevices() {
		if net := device.GetNet(); net != nil {
			return net.GetAddress()
		}
	}
	return ""
}

func (s *spike) until(ctx context.Context, machine string, phase modelpb.Phase) (*clusterpb.Placed, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	placed, err := s.client.UntilPhase(ctx, machine, phase)
	if err != nil {
		return nil, fmt.Errorf("wait for %s to be %v: %w", machine, phase, err)
	}
	return placed, nil
}

func (s *spike) exec(ctx context.Context, machine string) error {
	for _, command := range [][]string{{"true"}, {"sh", "-c", "echo hi; exit 3"}} {
		began := time.Now()
		result, err := s.client.Exec(ctx, machine, command, client.ExecOptions{})
		if err != nil {
			return fmt.Errorf("exec %q: %w", command, err)
		}
		fmt.Printf("exec %q: output %q, errors %q, code %d, signal %q, in %v\n",
			command, result.Output, result.Errors, result.Code, result.Signal, time.Since(began))
	}
	return nil
}

// failures asks for things that must fail, to see how errors arrive.
func (s *spike) failures(ctx context.Context, machine string) {
	_, err := s.client.Machine.Get(ctx, &machinepb.GetRequest{Machine: "mch_00000000000000000000"})
	explain("Get of a machine that is not there", err)

	labels := s.labels()
	labels["vxlet.dev/long"] = strings.Repeat("x", 100_000)
	_, err = s.client.Machine.Update(ctx, &machinepb.UpdateRequest{
		Machine: machine, Described: &modelpb.Described{Labels: &modelpb.Labels{Labels: labels}},
	})
	explain("Update with a label of 100,000 characters", err)

	_, err = s.client.Machine.List(ctx, &machinepb.ListRequest{})
	explain("List without matching", err)
}

func explain(what string, err error) {
	if err == nil {
		fmt.Printf("FACT %s succeeds\n", what)
		return
	}
	fmt.Printf("FACT %s fails: %q\n", what, err)
	if f, ok := errors.AsType[*client.Failure](err); ok {
		fmt.Printf("     class %s, code %s, listed in the TypeScript SDK: %v\n", f.Class, f.Code, f.Known())
	}
	st := status.Convert(err)
	fmt.Printf("     gRPC code %v, details %v\n", st.Code(), st.Details())
}

// agent times calls of vxlet-agent. The agent's own Go package is in the root module, which this one
// cannot import, so its Status is read without its type: the request has no fields, and the answer's
// are kept as unknown ones.
func (s *spike) agent(ctx context.Context) error {
	const calls = 100
	conn := s.client.GuestConn(s.agentMachine, "vxlet-agent")
	var took []time.Duration
	for i := range calls {
		var answer emptypb.Empty
		began := time.Now()
		if err := conn.Invoke(ctx, "/vxlet.agent.v1.Agent/Status", &emptypb.Empty{}, &answer); err != nil {
			return fmt.Errorf("call %d of the agent's Status: %w", i+1, err)
		}
		took = append(took, time.Since(began))
		if i == 0 {
			fmt.Printf("agent: its address is %q and its boot id %q\n", field(&answer, 4), field(&answer, 5))
		}
	}
	slices.Sort(took)
	fmt.Printf("FACT %d Status calls one after another: median %v, slowest %v\n",
		calls, (took[calls/2-1]+took[calls/2])/2, took[calls-1])
	return nil
}

// field reads a string field by its number from the fields the message does not know.
func field(m proto.Message, number protowire.Number) string {
	raw := m.ProtoReflect().GetUnknown()
	for len(raw) > 0 {
		n, kind, size := protowire.ConsumeTag(raw)
		if size < 0 {
			return ""
		}
		raw = raw[size:]
		if n == number && kind == protowire.BytesType {
			value, _ := protowire.ConsumeString(raw)
			return value
		}
		if size = protowire.ConsumeFieldValue(n, kind, raw); size < 0 {
			return ""
		}
		raw = raw[size:]
	}
	return ""
}

// stops finds the unit of StopRequest.grace. With seconds, a grace of 2 takes about 2 s; with
// milliseconds, it takes next to nothing, and one of 2000 takes about 2 s.
func (s *spike) stops(ctx context.Context, machine string) error {
	const patience = 20 * time.Second // a grace of 2000 seconds is not waited for
	for i, grace := range []uint64{2, 2000} {
		if i > 0 {
			if _, err := s.client.Machine.Start(ctx, &machinepb.StartRequest{Machine: machine}); err != nil {
				return fmt.Errorf("start the machine again: %w", err)
			}
			if _, err := s.until(ctx, machine, running); err != nil {
				return err
			}
			// The phase turns when the machine runs, which may be before its command ignores TERM.
			select {
			case <-time.After(2 * time.Second):
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		began := time.Now()
		if _, err := s.client.Machine.Stop(ctx, &machinepb.StopRequest{Machine: machine, Grace: &grace}); err != nil {
			return fmt.Errorf("stop with grace %d: %w", grace, err)
		}
		waiting, cancel := context.WithTimeout(ctx, patience)
		_, err := s.client.UntilPhase(waiting, machine, stopped)
		cancel()
		switch {
		case err == nil:
			fmt.Printf("FACT a stop with grace %d took %v\n", grace, time.Since(began))
		case client.Is(err, client.CodeTimedOut) && ctx.Err() == nil:
			fmt.Printf("FACT a stop with grace %d took longer than %v\n", grace, patience)
			if err := s.kill(ctx, machine); err != nil {
				return err
			}
		default:
			return fmt.Errorf("stop with grace %d: %w", grace, err)
		}
	}
	return nil
}

func (s *spike) kill(ctx context.Context, machine string) error {
	if _, err := s.client.Machine.Stop(ctx, &machinepb.StopRequest{Machine: machine, Force: proto.Bool(true)}); err != nil {
		return fmt.Errorf("stop by force: %w", err)
	}
	_, err := s.until(ctx, machine, stopped)
	return err
}

// replay asks for past events, with a cursor from this run and from the start.
func (s *spike) replay(ctx context.Context) error {
	s.mu.Lock()
	seen := slices.Clone(s.events)
	s.mu.Unlock()
	if len(seen) == 0 {
		fmt.Println("FACT no event came during the whole run")
		return nil
	}
	fmt.Printf("events: %d came, their positions rise: %v\n", len(seen), slices.IsSorted(seen))
	cursors := []uint64{0}
	if seen[0] > 0 {
		cursors = append(cursors, seen[0]-1)
	}
	for _, after := range cursors {
		stream, err := s.client.Cluster.Events(ctx, &clusterapi.EventsRequest{After: &after, Follow: proto.Bool(false)})
		if err != nil {
			return fmt.Errorf("events after %d: %w", after, err)
		}
		var past []uint64
		for {
			event, err := stream.Recv()
			if err != nil {
				fmt.Printf("FACT events after %d, not followed: %d of them, ended by %v", after, len(past), err)
				break
			}
			past = append(past, event.GetAt())
		}
		if len(past) > 0 {
			fmt.Printf("; the first is at %d and the last at %d", past[0], past[len(past)-1])
		}
		fmt.Println()
	}
	return nil
}

// ours says whether an object carries this run's labels. The cleanup checks it although it asked for
// them: whether List goes by these labels is one of the things this program is to find out.
func (s *spike) ours(labels map[string]string) bool {
	return labels[labelRun] == s.run && labels[labelCluster] == "dev"
}

// cleanup removes what carries the run's labels, and goes on after a failure.
func (s *spike) cleanup(ctx context.Context) error {
	fmt.Println("cleaning up")
	var failed []error
	matching := &modelpb.Matching{Labels: s.labels()}
	machines, err := s.client.Machine.List(ctx, &machinepb.ListRequest{Matching: matching})
	if err != nil {
		failed = append(failed, fmt.Errorf("list the machines to remove: %w", err))
	}
	for _, machine := range machines.GetMachines() {
		if !s.ours(machine.GetLabels()) {
			continue
		}
		if machine.GetPhase() != stopped || machine.GetWanted() != stopped {
			if err := s.kill(ctx, machine.GetId()); err != nil {
				failed = append(failed, err)
			}
		}
		if _, err := s.client.Machine.Remove(ctx, &machinepb.RemoveRequest{Machine: machine.GetId()}); err != nil {
			failed = append(failed, fmt.Errorf("remove the machine %s: %w", machine.GetId(), err))
		}
	}
	disks, err := s.client.Disk.List(ctx, &diskpb.ListRequest{Matching: matching})
	if err != nil {
		failed = append(failed, fmt.Errorf("list the disks to remove: %w", err))
	}
	for _, disk := range disks.GetDisks() {
		if !s.ours(disk.GetLabels()) {
			continue
		}
		if _, err := s.client.Disk.Remove(ctx, &diskpb.RemoveRequest{Disk: disk.GetId()}); err != nil {
			failed = append(failed, fmt.Errorf("remove the disk %s: %w", disk.GetId(), err))
		}
	}
	if len(failed) > 0 {
		return fmt.Errorf("something of run %s may be left: %w", s.run, errors.Join(failed...))
	}
	fmt.Println("nothing of this run is left")
	return nil
}
