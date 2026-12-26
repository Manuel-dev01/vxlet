package forkscale

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"

	"github.com/Manuel-dev01/vxlet/internal/metrics"
	"github.com/Manuel-dev01/vxlet/internal/state"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	pointpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/point"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

const (
	// sweepEvery is how often the points are looked at when nothing is heard of them.
	sweepEvery = time.Minute
	// missingTime is how long a ReplicaSet has to be missing from the lister before it counts as deleted.
	missingTime = 5 * time.Minute
	// emptyTime is how long a ReplicaSet with no replicas keeps its point.
	emptyTime = 10 * time.Minute
	// hashGrace is how long the point for other inputs stays after they changed. While a change of a
	// ConfigMap makes its way, two pods can have different ones for a moment.
	hashGrace = 30 * time.Second
	// forgetTime is how long something is remembered that nothing speaks of any more.
	forgetTime = 10 * time.Minute
)

// sweeps looks at the points now and then, and soon after something happened to them.
func (s *Scaler) sweeps(ctx context.Context) {
	tick := time.NewTicker(sweepEvery)
	defer tick.Stop()
	for ctx.Err() == nil {
		if err := s.sweep(ctx); err != nil {
			if ctx.Err() == nil {
				s.Log.Warn("the ready-points could not be looked at", "error", err)
			}
			sleep(ctx, lastRetry)
			continue
		}
		select {
		case <-ctx.Done():
		case <-tick.C:
		case <-s.look:
		}
	}
}

// sweep looks at all points once: it says what changed, goes on with captures that nobody sees to, and
// removes the points that are of no more use.
func (s *Scaler) sweep(ctx context.Context) error {
	points, err := s.points.get(ctx)
	if err != nil {
		return err
	}
	sets := s.bySet(points)
	found, err := s.replicaSets()
	if err != nil {
		return err
	}

	var tell []types.UID
	var doomed []*modelpb.Point
	paused := map[owner]string{}
	s.mu.Lock()
	for uid := range s.sets {
		if _, there := sets[uid]; !there {
			sets[uid] = nil
		}
	}
	now := time.Now()
	for uid, points := range sets {
		more, changed, why := s.review(uid, found[uid], points, now)
		doomed = append(doomed, more...)
		if why != "" {
			paused[s.sets[uid].rs] = why
		}
		if changed {
			tell = append(tell, uid)
		}
	}
	s.prune(points, now)
	deployments := map[types.UID]bool{}
	for _, rs := range found {
		deployments[deploymentOf(rs)] = true
	}
	maps.DeleteFunc(s.measured, func(uid types.UID, _ measure) bool { return !deployments[uid] })
	s.mu.Unlock()

	for rs, why := range paused {
		s.event(rs, corev1.EventTypeNormal, EventPaused, why)
	}
	for _, uid := range tell {
		s.tell(uid)
	}
	for _, point := range doomed {
		s.remove(ctx, point)
	}
	return nil
}

// bySet has the points of this node by the uid of their ReplicaSet.
func (s *Scaler) bySet(points []*modelpb.Point) map[types.UID][]*modelpb.Point {
	sets := map[types.UID][]*modelpb.Point{}
	for _, point := range points {
		// The list was asked for by label. What is removed is worth a second look.
		has := point.GetLabels()
		if has[state.LabelCluster] == s.Cluster && has[state.LabelRole] == string(state.RoleReadyPoint) && has[state.LabelRSUID] != "" && s.owns(point) {
			uid := types.UID(has[state.LabelRSUID])
			sets[uid] = append(sets[uid], point)
		}
	}
	return sets
}

func (s *Scaler) replicaSets() (map[types.UID]*appsv1.ReplicaSet, error) {
	all, err := s.ReplicaSets.List(labels.Everything())
	if err != nil {
		return nil, fmt.Errorf("list the ReplicaSets: %w", err)
	}
	found := map[types.UID]*appsv1.ReplicaSet{}
	for _, rs := range all {
		found[rs.UID] = rs
	}
	return found, nil
}

// surplus are the points that a ReplicaSet has no use for, and why.
func surplus(points []*modelpb.Point, rs ReplicaSetView, gets Now) (old []*modelpb.Point, why string) {
	is, chosen, why := DeriveState(points, rs, gets)
	old = Extras(points, rs, gets)
	if is == StateInvalid {
		return append(old, chosen), why
	}
	return old, "another is used in its place"
}

// review looks at one ReplicaSet and its points. It gives the points to remove, marked as such, and says
// whether its pods should be looked at again, and once why new ones do not start from its point any more. With s.mu
// held.
func (s *Scaler) review(uid types.UID, found *appsv1.ReplicaSet, points []*modelpb.Point, now time.Time) (doomed []*modelpb.Point, changed bool, paused string) {
	set := s.sets[uid]
	if set == nil {
		set = s.set(owner{uid: uid})
	}
	if found != nil {
		set.missing = time.Time{}
		set.rs = owner{uid: uid, namespace: found.Namespace, name: found.Name, template: templateHash(found)}
		set.deployment = deploymentOf(found)
	} else if set.missing.IsZero() {
		set.missing = now
	}
	if found == nil || found.Spec.Replicas == nil || *found.Spec.Replicas != 0 {
		set.empty = time.Time{}
	} else if set.empty.IsZero() {
		set.empty = now
	}
	s.relearn(set, points)
	for machine, again := range set.notBefore {
		if !now.Before(again) {
			delete(set.notBefore, machine)
			changed = true // its pod calls Ready again
		}
	}

	current := s.current(points)
	if set.now.Label == "" {
		set.now = newest(current, s.view(set.rs)) // no pod said since the start; the last capture is the best guess
	}
	is, chosen, _ := DeriveState(current, s.view(set.rs), set.now)
	if is == StateInvalid && found != nil && set.outdated(chosen) && set.paused != chosen.GetId() {
		set.paused = chosen.GetId()
		what := "what its pods get from outside their template"
		if len(set.why) > 0 {
			what = strings.Join(set.why, ", ")
		}
		paused = fmt.Sprintf("new pods are not forked from the pod %s any more, since there was a change after it had started: %s. The next new pod starts from its image, and is captured for those after it",
			chosen.GetLabels()[state.LabelPod], what)
	}
	seen := ""
	if is != StateNone && is != StateInvalid {
		seen = chosen.GetId()
		if is.Forks() {
			seen += " ready"
		}
	}
	if seen != set.seen {
		set.seen, changed = seen, true
	}
	if is == StateCapturing || is.Forks() && chosen.GetPinned() == nil {
		set.unsettled = true
		s.start(set)
	}

	// The controller before this one may have been making forks, and their leases went with it.
	if now.Sub(s.began) < leaseTime {
		return nil, changed, paused
	}
	var old []*modelpb.Point
	var why string
	switch {
	case found != nil && found.DeletionTimestamp != nil, !set.missing.IsZero() && now.Sub(set.missing) >= missingTime:
		old, why = current, "its ReplicaSet is gone"
	case !set.missing.IsZero():
		// Not sure yet, and what is known of it may be out of date.
	case !set.empty.IsZero() && now.Sub(set.empty) >= emptyTime:
		old, why = current, "its ReplicaSet has had no replicas for a while"
	default:
		old, why = surplus(current, s.view(set.rs), set.now)
	}
	for _, point := range old {
		if s.spared(set, point, now) {
			continue
		}
		s.removing[point.GetId()] = now
		s.Log.Info("a ready-point is removed", "point", point.GetId(), "replicaSet", nameOf(set.rs, point), "why", why)
	}
	for _, point := range points {
		if _, there := s.removing[point.GetId()]; there {
			doomed = append(doomed, point) // also one whose removal failed before
		}
	}
	return doomed, changed, paused
}

// spared says whether a point of no more use has to stay for now. With s.mu held.
func (s *Scaler) spared(set *set, point *modelpb.Point, now time.Time) bool {
	for _, until := range s.leases[point.GetId()] {
		if now.Before(until) {
			return true // a fork is being made from it
		}
	}
	if point.Failed != nil {
		return false
	}
	if !point.GetReady() && now.Sub(point.GetMade().AsTime()) < captureTime {
		return true // it is still being written
	}
	return set.outdated(point) && now.Sub(set.since) < hashGrace
}

// outdated says that nothing is wrong with a point but that pods get something else by now.
func (set *set) outdated(point *modelpb.Point) bool {
	has := point.GetLabels()
	_, givenUp := has[LabelInvalid]
	return !givenUp && point.Failed == nil && point.Doubtful == nil && has[state.LabelTemplateHash] == set.rs.template && !set.now.Same(has[state.LabelInputsHash])
}

// nameOf names a ReplicaSet for the log. Of one that was deleted before this controller began, only what the point
// says is known: the namespace, and the uid.
func nameOf(rs owner, point *modelpb.Point) string {
	if rs.name == "" {
		return point.GetLabels()[state.LabelNamespace] + "/" + string(rs.uid)
	}
	return rs.namespace + "/" + rs.name
}

// deploymentOf is the uid of a ReplicaSet's Deployment, and empty when it has none.
func deploymentOf(rs *appsv1.ReplicaSet) types.UID {
	if ref := metav1.GetControllerOf(rs); ref != nil && ref.Kind == "Deployment" {
		return ref.UID
	}
	return ""
}

func templateHash(rs *appsv1.ReplicaSet) string {
	if hash := rs.Labels[appsv1.DefaultDeploymentUniqueLabelKey]; hash != "" {
		return hash
	}
	return rs.Spec.Template.Labels[appsv1.DefaultDeploymentUniqueLabelKey]
}

// newest is what the pod got that the newest point is of which would do. Only the label of that is known.
func newest(points []*modelpb.Point, rs ReplicaSetView) Now {
	points = slices.SortedFunc(slices.Values(points), older)
	for _, point := range slices.Backward(points) {
		got := Now{Label: point.GetLabels()[state.LabelInputsHash]}
		if is, _, _ := DeriveState([]*modelpb.Point{point}, rs, got); is != StateNone && is != StateInvalid {
			return got
		}
	}
	return Now{}
}

// remove removes a point. When that fails, it is tried again at the next sweep.
func (s *Scaler) remove(ctx context.Context, point *modelpb.Point) {
	ctx, cancel := context.WithTimeout(ctx, callTime)
	defer cancel()
	var unpin error
	if point.GetPinned() != nil {
		_, unpin = s.Virtax.Point.Unpin(ctx, &pointpb.UnpinRequest{Point: point.GetId()})
	}
	_, err := s.Virtax.Point.Remove(ctx, &pointpb.RemoveRequest{Point: point.GetId()})
	s.points.forget()
	if err == nil {
		s.Metrics.Removed(metrics.KindPoint)
	} else if !client.IsClass(err, client.Missing) {
		s.Log.Warn("a ready-point could not be removed", "point", point.GetId(), "error", errors.Join(unpin, err))
	}
}

// prune forgets what is of points and ReplicaSets that are no more. With s.mu held.
func (s *Scaler) prune(points []*modelpb.Point, now time.Time) {
	there := map[string]bool{}
	for _, point := range points {
		there[point.GetId()] = true
	}
	for id, since := range s.removing {
		// Not at once: somebody may still have a list with the point in it.
		if !there[id] && now.Sub(since) > time.Minute {
			delete(s.removing, id)
		}
	}
	for id := range s.givenUp {
		if _, soon := s.removing[id]; !there[id] && !soon {
			delete(s.givenUp, id)
		}
	}
	for id := range s.failures {
		if !there[id] {
			delete(s.failures, id)
		}
	}
	for id, pods := range s.leases {
		for pod, until := range pods {
			if !now.Before(until) {
				delete(pods, pod)
			}
		}
		if len(pods) == 0 {
			delete(s.leases, id)
		}
	}
	for machine, since := range s.leaving {
		if now.Sub(since) > forgetTime {
			delete(s.leaving, machine)
		}
	}
	for uid, set := range s.sets {
		for pod, one := range set.pods {
			if now.Sub(one.last) > forgetTime {
				delete(set.pods, pod)
			}
		}
		for pod, one := range set.cold {
			if !set.now.Same(one.label) && now.Sub(one.since) > forgetTime {
				delete(set.cold, pod)
			}
		}
		if !set.working && !set.missing.IsZero() && now.Sub(set.missing) > missingTime && set.seen == "" {
			delete(s.sets, uid)
		}
	}
}
