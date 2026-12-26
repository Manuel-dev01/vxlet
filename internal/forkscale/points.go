package forkscale

import (
	"cmp"
	"fmt"
	"slices"

	"github.com/Manuel-dev01/vxlet/internal/state"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// State is where a ReplicaSet is with its ready-point.
type State string

// The states.
const (
	// StateNone: there is no point. Pods start cold, and the first to be ready is captured.
	StateNone State = "none"
	// StateCapturing: the point is being written.
	StateCapturing State = "capturing"
	// StateReady: pods fork, but not every worker has all of the point on its own disk.
	StateReady State = "ready"
	// StatePinned: pods fork, everywhere at full speed.
	StatePinned State = "pinned"
	// StateInvalid: the point must not be used, and is to be removed.
	StateInvalid State = "invalid"
)

// Forks says whether pods may start from the point in this state.
func (s State) Forks() bool { return s == StateReady || s == StatePinned }

// LabelInvalid marks a point that must not be used again, with the reason as its value. The
// controller puts it on after repeated fork failures, which nothing else about the point shows, so
// that a restart does not forget them.
const LabelInvalid = "vxlet.dev/invalid"

// LabelColdStart says of a point how many milliseconds its replica took from the start until it was captured, if that
// was measured. The controllers after this one go by it, also for the next ReplicaSet of the same Deployment.
const LabelColdStart = "vxlet.dev/cold-start"

// ReplicaSetView is what must be known of a ReplicaSet to find its points.
type ReplicaSetView struct {
	// Cluster is the vxlet cluster's name.
	Cluster string
	// UID is the ReplicaSet's, and TemplateHash its pod-template-hash label.
	UID, TemplateHash string
	// Gone is true when the ReplicaSet is deleted or being deleted.
	Gone bool
}

// DeriveState finds the ReplicaSet's point and says what state it is in, from the points' labels
// and fields alone. The point is nil when the state is none. The text says why a point is invalid,
// and is empty in every other state.
//
// A crash between a capture and its answer can leave more than one point. The most usable one is
// chosen, then the oldest, then the one with the lowest id; Extras gives the others. now is
// what a pod gets that would start now. No point is good while that is not known.
func DeriveState(points []*modelpb.Point, rs ReplicaSetView, now Now) (State, *modelpb.Point, string) {
	chosen, _ := choose(points, rs, now)
	if chosen == nil {
		return StateNone, nil, ""
	}
	return chosen.state, chosen.point, chosen.why
}

// Extras are the ReplicaSet's points that DeriveState did not choose, for the garbage collector:
// second captures, and points of a template hash the ReplicaSet no longer has. Points whose labels
// do not say they are this ReplicaSet's are never among them. An invalid point that was chosen is
// not either, though it is to be removed too.
func Extras(points []*modelpb.Point, rs ReplicaSetView, now Now) []*modelpb.Point {
	_, extras := choose(points, rs, now)
	return extras
}

type judged struct {
	point *modelpb.Point
	state State
	why   string
}

func choose(points []*modelpb.Point, rs ReplicaSetView, now Now) (*judged, []*modelpb.Point) {
	// Without these three, points that lack a label would match.
	if rs.Cluster == "" || rs.UID == "" || rs.TemplateHash == "" {
		return nil, nil
	}
	var current []judged
	var extras []*modelpb.Point
	// A point listed twice must not become an extra of itself, and be removed while in use.
	seen := map[string]bool{}
	for _, point := range points {
		labels := point.GetLabels()
		hash := labels[state.LabelTemplateHash]
		if labels[state.LabelCluster] != rs.Cluster || labels[state.LabelRole] != string(state.RoleReadyPoint) ||
			labels[state.LabelRSUID] != rs.UID || hash == "" || seen[point.GetId()] {
			continue
		}
		seen[point.GetId()] = true
		if hash != rs.TemplateHash {
			extras = append(extras, point)
			continue
		}
		is, why := judge(point, rs, now)
		current = append(current, judged{point, is, why})
	}
	var chosen *judged
	if len(current) > 0 {
		first := slices.MinFunc(current, func(a, b judged) int {
			return cmp.Or(cmp.Compare(usefulness(b.state), usefulness(a.state)), older(a.point, b.point))
		})
		chosen = &first
		for _, other := range current {
			if other.point != first.point {
				extras = append(extras, other.point)
			}
		}
	}
	slices.SortFunc(extras, older)
	return chosen, extras
}

func usefulness(s State) int {
	return slices.Index([]State{StateInvalid, StateCapturing, StateReady, StatePinned}, s)
}

func older(a, b *modelpb.Point) int {
	return cmp.Or(a.GetMade().AsTime().Compare(b.GetMade().AsTime()), cmp.Compare(a.GetId(), b.GetId()))
}

// judge says what state one point is in.
func judge(point *modelpb.Point, rs ReplicaSetView, now Now) (State, string) {
	labels := point.GetLabels()
	if rs.Gone {
		return StateInvalid, "the ReplicaSet is gone"
	}
	if point.Failed != nil {
		return StateInvalid, "the capture failed: " + point.GetFailed()
	}
	if why, there := labels[LabelInvalid]; there {
		return StateInvalid, "the point was given up: " + why
	}
	// virtax can no longer vouch for what the point holds. A cold start is slower and right.
	if point.Doubtful != nil {
		return StateInvalid, "what the point holds is in doubt: " + point.GetDoubtful()
	}
	switch captured := labels[state.LabelInputsHash]; {
	case captured == "":
		return StateInvalid, "the point does not say what inputs it was captured with"
	case !now.Same(captured):
		return StateInvalid, fmt.Sprintf("the pod's image, environment, files or agent has changed since the capture: the inputs hash was %s and is now %q", captured, now.Label)
	}
	switch {
	case !point.GetReady():
		return StateCapturing, ""
	case everywhere(point.GetPinned()):
		return StatePinned, ""
	}
	return StateReady, ""
}

// everywhere says whether every worker that could run a fork has all of the point. A point pinned
// to chosen workers counts only those, so it is never everywhere.
func everywhere(pinned *modelpb.Pinned) bool {
	return pinned.GetWorkers() > 0 && len(pinned.GetTo()) == 0 && len(pinned.GetOn()) >= int(pinned.GetWorkers())
}
