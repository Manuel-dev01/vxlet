package forkscale

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"

	"github.com/Manuel-dev01/vxlet/internal/report"
	"github.com/Manuel-dev01/vxlet/internal/state"
)

// Points tells of this node's ready-points as they are now. Who was started from them is not in it.
func (s *Scaler) Points(ctx context.Context) ([]report.Point, error) {
	points, err := s.points.get(ctx)
	if err != nil {
		return nil, err
	}
	all, err := s.ReplicaSets.List(labels.Everything())
	if err != nil {
		return nil, fmt.Errorf("list the ReplicaSets: %w", err)
	}
	names := map[types.UID]owner{}
	for _, rs := range all {
		names[rs.UID] = owner{uid: rs.UID, namespace: rs.Namespace, name: rs.Name, template: templateHash(rs)}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	var told []report.Point
	for _, point := range s.current(points) {
		has := point.GetLabels()
		if has[state.LabelPodFork] != "" {
			continue // it is a single pod's
		}
		uid, now := types.UID(has[state.LabelRSUID]), Now{Label: has[state.LabelInputsHash]}
		if set := s.sets[uid]; set != nil && set.now.Label != "" {
			now = set.now
		}
		rs, there := names[uid]
		view := s.view(rs)
		view.Gone = !there
		is, why := judge(point, view, now)
		if there && has[state.LabelTemplateHash] != rs.template {
			is, why = StateInvalid, "the ReplicaSet has another template now"
		}
		told = append(told, report.Point{
			ID: point.GetId(), Name: point.GetName(), Namespace: has[state.LabelNamespace], ReplicaSet: rs.name,
			State: string(is), Why: why, MemoryBytes: point.GetShape().GetMemory(),
			PinnedOn: point.GetPinned().GetOn(), Workers: int(point.GetPinned().GetWorkers()), MadeAt: point.GetMade().AsTime(),
		})
	}
	return told, nil
}
