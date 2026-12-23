package forkscale

import (
	"errors"
	"strings"
	"testing"
	"testing/synctest"

	appsv1 "k8s.io/api/apps/v1"
)

// What is told of a ready-point follows the point and its ReplicaSet.
func TestPoints(t *testing.T) {
	inBubble(t, func(t *testing.T, r *rig) {
		tells := func(want State, why string) {
			t.Helper()
			points, err := r.Points(t.Context())
			if err != nil || len(points) != 1 {
				t.Fatalf("it tells of %+v, %v", points, err)
			}
			is, there := points[0], r.one()
			if is.State != string(want) || !strings.Contains(is.Why, why) || (why == "") != (is.Why == "") {
				t.Errorf("it is told to be %s (%q), and is %s (%q)", is.State, is.Why, want, why)
			}
			if is.ID != there.GetId() || is.Name != there.GetName() || is.Namespace != "default" || is.MemoryBytes != there.GetShape().GetMemory() ||
				is.MemoryBytes == 0 || !is.MadeAt.Equal(there.GetMade().AsTime()) || is.Workers != int(there.GetPinned().GetWorkers()) || len(is.PinnedOn) != len(there.GetPinned().GetOn()) {
				t.Errorf("%+v is told of %v", is, there)
			}
		}
		if points, err := r.Points(t.Context()); err != nil || len(points) != 0 {
			t.Fatalf("it tells of %+v, %v", points, err)
		}
		pod := podOf(0)
		machine := r.cold(pod, hash)
		r.Ready(pod, machine, hash)
		synctest.Wait()
		tells(StateCapturing, "")
		r.cluster.AdvancePoint(r.one().GetId())
		synctest.Wait()
		tells(StatePinned, "")

		r.restart() // what is told does not hang on what was remembered
		tells(StatePinned, "")

		r.scale(1, func(rs *appsv1.ReplicaSet) { rs.Labels["pod-template-hash"] = "other" })
		tells(StateInvalid, "another template")
		r.scale(1)
		tells(StatePinned, "")
		for _, pod := range podsOf(1, 1+pointTries) {
			r.Forked(pod, r.one().GetId(), errors.New("no"))
		}
		tells(StateInvalid, "given up")
	})
}
