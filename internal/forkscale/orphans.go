package forkscale

import (
	"context"
	"maps"
	"slices"
	"time"

	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// Orphan is a point that is of no more use, and why.
type Orphan struct {
	Point *modelpb.Point
	Why   string
}

// Orphans lists the points that a sweep would remove, and changes nothing. It needs no Run.
//
// A sweep waits some minutes before it takes a ReplicaSet for gone, and some more for one without replicas. This
// knows only how it is now: it lists the first at once, and never the second.
func (s *Scaler) Orphans(ctx context.Context) ([]Orphan, error) {
	points, err := s.points.get(ctx)
	if err != nil {
		return nil, err
	}
	replicaSets, err := s.replicaSets()
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var orphans []Orphan
	sets := s.bySet(points)
	for _, uid := range slices.Sorted(maps.Keys(sets)) {
		found, current := replicaSets[uid], s.current(sets[uid])
		old, why := current, "its ReplicaSet is gone"
		one := &set{rs: owner{uid: uid}}
		if found != nil {
			one.rs = owner{uid: uid, namespace: found.Namespace, name: found.Name, template: templateHash(found)}
			one.hash = newestHash(current, s.view(one.rs))
			if found.DeletionTimestamp == nil {
				old, why = surplus(current, s.view(one.rs), one.hash)
			}
		}
		for _, point := range old {
			if !s.spared(one, point, time.Now()) {
				orphans = append(orphans, Orphan{point, why})
			}
		}
	}
	return orphans, nil
}
