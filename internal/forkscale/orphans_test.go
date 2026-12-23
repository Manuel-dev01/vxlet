package forkscale

import (
	"maps"
	"testing"

	"github.com/Manuel-dev01/vxlet/internal/state"
)

// What is listed is what goes in the end, and listing takes nothing away.
func TestOrphans(t *testing.T) {
	inBubble(t, func(t *testing.T, r *rig) {
		machine, used := r.captured(podOf(0))
		with := func(key, value string) state.Labels { return ours().With(key, value) }
		want := map[string]string{
			r.make(machine, ours()):                                  "another is used in its place",
			r.make(machine, with(state.LabelTemplateHash, "old")):    "another is used in its place",
			r.make(machine, with(state.LabelRSUID, "11111111-gone")): "its ReplicaSet is gone",
			r.make(machine, with(LabelInvalid, "the forks failed")):  "another is used in its place",
		}
		others := []string{
			used.GetId(),
			r.make(machine, with(state.LabelCluster, "another")),
			r.make(machine, with(state.LabelNode, "virtax-arm64")),
			r.make(machine, with(state.LabelRole, string(state.RoleSnapshot))),
		}
		before := len(r.points())
		r.Scaler.points.forget()
		orphans, err := r.Orphans(t.Context())
		r.must(err)
		got := map[string]string{}
		for _, one := range orphans {
			got[one.Point.GetId()] = one.Why
		}
		if !maps.Equal(got, want) {
			t.Errorf("got %v, want %v and none of %v", got, want, others)
		}
		if after := len(r.points()); after != before {
			t.Errorf("there were %d points, and are %d", before, after)
		}
	})
}
