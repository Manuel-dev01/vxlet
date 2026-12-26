package forkscale

import (
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/Manuel-dev01/vxlet/internal/state"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

const (
	rsUID    = "6f1c2d3e-4a5b-4c6d-8e7f-0123456789ab"
	template = "5d9c7f8b6"
	hash     = "0123456789abcdef"
)

var view = ReplicaSetView{Cluster: "dev", UID: rsUID, TemplateHash: template}

// point is one captured at a second, with the right labels; each change makes it something else.
func point(id string, second int64, changes ...func(*modelpb.Point)) *modelpb.Point {
	p := &modelpb.Point{
		Id: id, Of: "mch_1", Name: state.ReadyPointName(rsUID, template),
		Labels: state.ForReadyPoint("dev", "default", rsUID, template, hash),
		Made:   timestamppb.New(time.Unix(second, 0)),
	}
	for _, change := range changes {
		change(p)
	}
	return p
}

func ready(p *modelpb.Point) { p.Ready = true }

func pinned(workers uint32, on ...string) func(*modelpb.Point) {
	return func(p *modelpb.Point) { p.Ready, p.Pinned = true, &modelpb.Pinned{Workers: workers, On: on} }
}

func failed(why string) func(*modelpb.Point) { return func(p *modelpb.Point) { p.Failed = &why } }

func label(key, value string) func(*modelpb.Point) {
	return func(p *modelpb.Point) { p.Labels[key] = value }
}

func without(key string) func(*modelpb.Point) {
	return func(p *modelpb.Point) { delete(p.Labels, key) }
}

func TestDeriveState(t *testing.T) {
	gone, noHash := view, view
	gone.Gone, noHash.TemplateHash = true, ""
	points := func(p ...*modelpb.Point) []*modelpb.Point { return p }
	for _, c := range []struct {
		name   string
		points []*modelpb.Point
		rs     *ReplicaSetView // view when nil
		hash   string          // hash when empty; "none" for an empty one
		want   State
		id     string
		why    string // part of it
		extras string
	}{
		{name: "no points", want: StateNone},
		{name: "capturing", points: points(point("a", 1)), want: StateCapturing, id: "a"},
		{name: "ready, not pinned", points: points(point("a", 1, ready)), want: StateReady, id: "a"},
		{name: "ready, on one worker of two", points: points(point("a", 1, pinned(2, "w1"))), want: StateReady, id: "a"},
		{name: "ready, before the workers are counted", points: points(point("a", 1, pinned(0))), want: StateReady, id: "a"},
		{name: "pinned", points: points(point("a", 1, pinned(2, "w1", "w2"))), want: StatePinned, id: "a"},
		{
			name: "pinned to chosen workers only",
			points: points(point("a", 1, pinned(1, "w1"), func(p *modelpb.Point) {
				p.Pinned.To = []string{"w1"}
			})),
			want: StateReady, id: "a",
		},
		{name: "pinned and still not ready", points: points(point("a", 1, pinned(1, "w1"), func(p *modelpb.Point) { p.Ready = false })), want: StateCapturing, id: "a"},

		{name: "failed", points: points(point("a", 1, failed("no room"))), want: StateInvalid, id: "a", why: "no room"},
		{name: "failed without a reason", points: points(point("a", 1, ready, failed(""))), want: StateInvalid, id: "a", why: "failed"},
		{name: "other inputs", points: points(point("a", 1, pinned(1, "w1"))), hash: "fedcba9876543210", want: StateInvalid, id: "a", why: "fedcba9876543210"},
		{name: "other inputs while capturing", points: points(point("a", 1)), hash: "fedcba9876543210", want: StateInvalid, id: "a", why: hash},
		{name: "no inputs label", points: points(point("a", 1, ready, without(state.LabelInputsHash))), want: StateInvalid, id: "a", why: "does not say"},
		{name: "no inputs label and no hash", points: points(point("a", 1, ready, without(state.LabelInputsHash))), hash: "none", want: StateInvalid, id: "a", why: "does not say"},
		{name: "no hash given", points: points(point("a", 1, ready)), hash: "none", want: StateInvalid, id: "a", why: "changed"},
		{name: "ReplicaSet gone", points: points(point("a", 1, pinned(1, "w1"))), rs: &gone, want: StateInvalid, id: "a", why: "gone"},
		{name: "ReplicaSet gone without a point", rs: &gone, want: StateNone},
		{name: "given up after failed forks", points: points(point("a", 1, ready, label(LabelInvalid, "3 forks failed"))), want: StateInvalid, id: "a", why: "3 forks failed"},
		{name: "in doubt", points: points(point("a", 1, ready, func(p *modelpb.Point) { p.Doubtful = new("a layer was lost") })), want: StateInvalid, id: "a", why: "a layer was lost"},

		{
			name: "points that are not ours",
			points: points(
				nil,
				&modelpb.Point{Id: "bare", Name: state.ReadyPointName(rsUID, template), Ready: true},
				point("cluster", 1, ready, label(state.LabelCluster, "other")),
				point("no-cluster", 1, ready, without(state.LabelCluster)),
				point("role", 1, ready, label(state.LabelRole, "pod")),
				point("rs", 1, ready, label(state.LabelRSUID, "another")),
				point("no-template", 1, ready, without(state.LabelTemplateHash)),
			),
			want: StateNone,
		},
		{name: "a view without a template hash matches nothing", points: points(point("a", 1, ready), point("b", 1, ready, without(state.LabelTemplateHash))), rs: &noHash, want: StateNone},
		{name: "a point of an older template", points: points(point("a", 1, ready, label(state.LabelTemplateHash, "old"))), want: StateNone, extras: "a"},

		{name: "two capturing: the older", points: points(point("a", 2), point("b", 1)), want: StateCapturing, id: "b", extras: "a"},
		{name: "two of one time: the lower id", points: points(point("b", 1, ready), point("a", 1, ready)), want: StateReady, id: "a", extras: "b"},
		{name: "ready before capturing", points: points(point("a", 1), point("b", 2, ready)), want: StateReady, id: "b", extras: "a"},
		{name: "capturing before failed", points: points(point("a", 1, failed("x")), point("b", 2)), want: StateCapturing, id: "b", extras: "a"},
		{
			name: "every kind at once",
			points: points(point("e", 5, pinned(1, "w1")), point("d", 4, ready), point("c", 3), point("b", 2, failed("x")),
				point("a", 1, ready, label(state.LabelTemplateHash, "old"))),
			want: StatePinned, id: "e", extras: "a b c d",
		},
		{name: "one listed twice is not its own extra", points: points(point("a", 1, ready), point("a", 1, ready)), want: StateReady, id: "a"},
	} {
		t.Run(c.name, func(t *testing.T) {
			rs := view
			if c.rs != nil {
				rs = *c.rs
			}
			current := Now{Label: hash}
			switch c.hash {
			case "":
			case "none":
				current = Now{}
			default:
				current.Label = c.hash
			}
			for _, order := range []string{"as given", "reversed"} {
				is, p, why := DeriveState(c.points, rs, current)
				if is != c.want || p.GetId() != c.id {
					t.Errorf("%s: state %s of point %q, want %s of %q", order, is, p.GetId(), c.want, c.id)
				}
				if !strings.Contains(why, c.why) || (why != "") != (is == StateInvalid) {
					t.Errorf("%s: why = %q, want %q", order, why, c.why)
				}
				var ids []string
				for _, extra := range Extras(c.points, rs, current) {
					ids = append(ids, extra.GetId())
				}
				if got := strings.Join(ids, " "); got != c.extras {
					t.Errorf("%s: extras %q, want %q", order, got, c.extras)
				}
				slices.Reverse(c.points)
			}
		})
	}
}
