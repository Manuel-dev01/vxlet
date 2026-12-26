package provider

import (
	"context"
	"fmt"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/Manuel-dev01/vxlet/internal/mapping"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	clusterapi "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/cluster"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// Only a worker that can take a pod of the node says how large one can be.
func TestLargestWorker(t *testing.T) {
	member := func(gibs uint64, change func(*clusterpb.Member)) *clusterpb.Member {
		one := &clusterpb.Member{
			Node: &clusterpb.Learner{Kind: &clusterpb.Learner_Worker{Worker: &clusterpb.Worker{Name: fmt.Sprint("worker-", gibs)}}},
			Cpus: proto.Uint32(uint32(gibs)), MemoryTotal: proto.Uint64(gibs * gib),
		}
		change(one)
		return one
	}
	r := newRig(t)
	members := []*clusterpb.Member{
		member(8, func(*clusterpb.Member) {}),
		member(4, func(*clusterpb.Member) {}),
		member(16, func(m *clusterpb.Member) { m.Has = &modelpb.Has{Architecture: modelpb.Architecture_ARCHITECTURE_ARM64} }),
		member(32, func(m *clusterpb.Member) { m.Health = clusterpb.Health_HEALTH_DEAD }),
		member(64, func(m *clusterpb.Member) { m.Membership = clusterpb.Membership_MEMBERSHIP_DRAINED }),
		member(128, func(m *clusterpb.Member) { m.Placement = clusterpb.Placement_PLACEMENT_EXCLUDED.Enum() }),
	}
	r.cluster.Override("Cluster.Nodes", func(context.Context, proto.Message) (proto.Message, error) {
		return &clusterapi.NodesAnswer{Members: members}, nil
	})
	for name, want := range map[string]mapping.Worker{
		"virtax-amd64": {CPUs: 8, Memory: 8 * gib}, "virtax-arm64": {CPUs: 16, Memory: 16 * gib},
	} {
		config := r.Config
		config.Cluster.NodeName = name
		if got := New(t.Context(), config).largestWorker(t.Context()); got != want {
			t.Errorf("%s: %+v, want %+v", name, got, want)
		}
	}
}
