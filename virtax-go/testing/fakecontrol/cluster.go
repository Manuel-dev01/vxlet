package fakecontrol

import (
	"context"

	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	clusterapi "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/cluster"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

type clusterServer struct {
	clusterapi.UnimplementedClusterServer
	*Control
}

// EventsRing sets how many events the control node keeps, and drops the oldest that are too many.
func (c *Control) EventsRing(size int) {
	c.t.Helper()
	if size < 1 {
		c.t.Fatalf("fakecontrol: a ring of %d events holds nothing", size)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ring = size
	c.trim()
}

// EndEvents ends every open stream of events, as when the control node that serves them stops. With
// FailNext on "Cluster.Events" before it, whoever follows stays away for a while.
func (c *Control) EndEvents() {
	c.mu.Lock()
	defer c.mu.Unlock()
	close(c.streaming)
	c.streaming = make(chan struct{})
}

// happen adds an event. With c.mu held. An event is never changed once it is here.
//
// The fake tells of what the docs name. A cluster also has an event Changed; which changes it tells of
// is unverified, so the fake keeps quiet about a change that has no event of its own.
func (c *Control) happen(event *clusterapi.Event) {
	c.at++
	event.At, event.Time = c.at, now()
	c.events = append(c.events, event)
	c.trim()
	c.touch()
}

func (c *Control) trim() {
	if over := len(c.events) - c.ring; over > 0 {
		c.events = append([]*clusterapi.Event(nil), c.events[over:]...)
	}
}

// Events goes on from the start of the ring when after is older than that, and says nothing of what is
// missing. A follower that is slower than the ring misses events in the same way. Unverified:
// a cluster may refuse such a position instead.
func (s clusterServer) Events(r *clusterapi.EventsRequest, stream clusterapi.Cluster_EventsServer) error {
	s.mu.Lock()
	last, streaming := s.at, s.streaming
	if r.After != nil {
		last = r.GetAfter()
	}
	s.mu.Unlock()
	// The watch has begun, and the headers say so.
	if err := stream.SendHeader(metadata.MD{}); err != nil {
		return err
	}
	for {
		s.mu.Lock()
		var news []*clusterapi.Event
		for _, event := range s.events {
			if event.At > last {
				news = append(news, event)
			}
		}
		changed := s.changed
		s.mu.Unlock()
		for _, event := range news {
			last = event.At
			if !about(event, r) {
				continue
			}
			if err := stream.Send(event); err != nil {
				return err
			}
		}
		if r.Follow != nil && !r.GetFollow() {
			return nil
		}
		select {
		case <-changed:
		case <-streaming:
			return nil
		case <-stream.Context().Done():
			return stream.Context().Err()
		}
	}
}

// about says whether a request asks for an event. The events of a machine include those of its points.
func about(event *clusterapi.Event, r *clusterapi.EventsRequest) bool {
	fields := map[string]string{}
	message := event.ProtoReflect()
	what := message.WhichOneof(message.Descriptor().Oneofs().ByName("what"))
	body := message.Get(what).Message()
	for i := range body.Descriptor().Fields().Len() {
		if field := body.Descriptor().Fields().Get(i); field.Kind().String() == "string" {
			fields[string(field.Name())] = body.Get(field).String()
		}
	}
	if r.Machine != nil && fields["machine"] != r.GetMachine() && fields["of"] != r.GetMachine() && fields["id"] != r.GetMachine() {
		return false
	}
	if r.Node != nil && fields["node"] != r.GetNode() && fields["from"] != r.GetNode() && fields["to"] != r.GetNode() {
		return false
	}
	return true
}

// PoolHolds says how large the storage pool is and how much of it holds data. The fake does not count what its disks
// take, so nothing of its 1 TiB is in use until this is called.
func (c *Control) PoolHolds(size, used uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pool, c.poolUsed = size, used
}

// Pool has one volume. Its reserve is what the docs say: 5% of the pool, at least 64 GiB, and no more than half.
func (s clusterServer) Pool(context.Context, *clusterapi.PoolRequest) (*clusterapi.PoolAnswer, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return &clusterapi.PoolAnswer{
		Volumes: []*clusterapi.PoolVolumeSeen{{Volume: "storage-1", Size: s.pool, Used: s.poolUsed, Handed: s.poolUsed}},
		Reserve: min(max(s.pool/20, 64*gib), s.pool/2),
	}, nil
}

// Totals counts the memory in use as MemoryInUse says it, and the pool as PoolHolds does.
func (s clusterServer) Totals(context.Context, *clusterapi.TotalsRequest) (*clusterapi.Totals, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sum := &clusterapi.ArchitectureTotals{
		Architecture: modelpb.Architecture_ARCHITECTURE_X86_64,
		Workers:      uint32(len(s.workers)),
		Machines:     uint32(len(s.machines.all())),
	}
	for _, w := range s.workers {
		sum.Cpus += uint64(w.cpus)
		sum.Memory += w.memory
		sum.MemoryUsed += w.inUse
	}
	return &clusterapi.Totals{
		Workers: sum.Workers, Machines: sum.Machines, Cpus: sum.Cpus, Memory: sum.Memory, MemoryUsed: sum.MemoryUsed,
		Pool: s.pool, PoolUsed: s.poolUsed, ByArchitecture: []*clusterapi.ArchitectureTotals{sum},
	}, nil
}

// Nodes gives the workers alone: the fake has no control nodes to speak of.
func (s clusterServer) Nodes(context.Context, *clusterapi.NodesRequest) (*clusterapi.NodesAnswer, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	answer := &clusterapi.NodesAnswer{}
	for _, w := range s.workers {
		answer.Members = append(answer.Members, s.member(w))
	}
	return answer, nil
}

func (c *Control) member(w *worker) *clusterpb.Member {
	member := &clusterpb.Member{
		Node:        &clusterpb.Learner{Kind: &clusterpb.Learner_Worker{Worker: &clusterpb.Worker{Name: w.name}}},
		Membership:  w.membership,
		Cpus:        proto.Uint32(w.cpus),
		MemoryTotal: proto.Uint64(w.memory),
		MemoryInUse: proto.Uint64(w.inUse),
		MemoryGiven: proto.Uint64(c.given(w)),
		Overcommit:  &clusterpb.Overcommit{Most: &clusterpb.Overcommit_Times{Times: w.overcommit}},
	}
	if w.overcommit == 0 {
		member.Overcommit.Most = &clusterpb.Overcommit_Disabled{Disabled: true}
	}
	if w.dead {
		member.Health = clusterpb.Health_HEALTH_DEAD
	}
	return member
}

func (s clusterServer) Version(context.Context, *clusterapi.VersionRequest) (*clusterapi.VersionAnswer, error) {
	return &clusterapi.VersionAnswer{Build: "fake", Rules: 9}, nil
}
