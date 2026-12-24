package forkscale

import "context"

// Busy says whether a machine is being captured, or a point of it is not ready yet. Such a point is lost when the
// machine hibernates.
func (s *Scaler) Busy(ctx context.Context, machine string) (bool, error) {
	s.mu.Lock()
	under := s.sources[machine] != nil
	s.mu.Unlock()
	if under {
		return true, nil
	}
	points, err := s.points.get(ctx)
	if err != nil {
		return false, err
	}
	for _, point := range points {
		if point.GetOf() == machine && !point.GetReady() && point.Failed == nil {
			return true, nil
		}
	}
	return false, nil
}
