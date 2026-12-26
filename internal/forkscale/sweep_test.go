package forkscale

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"

	"github.com/Manuel-dev01/vxlet/internal/metrics/metricstest"
	"github.com/Manuel-dev01/vxlet/internal/state"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	pointpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/point"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

// make captures a machine without the Scaler.
func (r *rig) make(machine *clusterpb.Placed, labels state.Labels) string {
	r.t.Helper()
	point, err := r.api.Machine.Capture(r.t.Context(), &machinepb.CaptureRequest{Machine: machine.GetId(), Described: &modelpb.Described{
		Name: proto.String("rp"), Labels: &modelpb.Labels{Labels: labels}}})
	r.must(err)
	r.cluster.AdvancePoint(point.GetId())
	return point.GetId()
}

func (r *rig) there(point string) bool {
	r.t.Helper()
	return slices.ContainsFunc(r.points(), func(p *modelpb.Point) bool { return p.GetId() == point })
}

func ours() state.Labels {
	return state.ForReadyPoint("dev", "default", rsUID, template, hash).With(state.LabelPod, "web-0")
}

func TestThreeFailures(t *testing.T) {
	inBubble(t, func(t *testing.T, r *rig) {
		_, point := r.captured(podOf(0))
		id := point.GetId()
		fail := errors.New("the on-fork command wrote hunter2")
		pods := podsOf(1, 7)
		r.add(pods...)
		r.Forked(pods[0], id, fail)
		r.Forked(pods[1], id, fail)
		r.Forked(pods[2], id, nil) // which begins the count anew
		r.Forked(pods[2], id, fail)
		r.Forked(pods[3], id, fail)
		r.wants(pods[5], ActionFork)
		told := r.changes(rsUID)
		// These say nothing of the point.
		for _, err := range []error{fakecontrol.NoRoom("all is full"), fakecontrol.NoLeader(), context.Canceled} {
			r.Forked(pods[5], id, err)
		}
		r.wants(pods[5], ActionFork)
		r.Forked(pods[4], id, fail)
		if got, _ := r.next(pods[5], hash); got.Action == ActionFork {
			t.Error("the point is still used")
		}
		synctest.Wait()
		if r.changes(rsUID) == told {
			t.Error("the pods are not told")
		}
		if why := r.one().GetLabels()[LabelInvalid]; why == "" {
			t.Errorf("the point does not say that it was given up: %v", r.one())
		}
		if reasons := r.reasons(); !slices.Equal(reasons, []string{EventCaptured, EventForkFailed}) {
			t.Errorf("events %v", reasons)
		}
		if strings.Contains(r.said(), "hunter2") {
			t.Error("what a command wrote is told")
		}
		r.restart()
		if got, _ := r.next(pods[5], hash); got.Action == ActionFork {
			t.Error("the point is used after a restart")
		}
		time.Sleep(leaseTime + 2*time.Minute)
		if r.there(id) {
			t.Error("the point is not removed")
		}
		r.counted(metricstest.Values{
			`vxlet_forkscale_forks_total{outcome="ok"}`: 1, `vxlet_forkscale_forks_total{outcome="failed"}`: 5,
			`vxlet_forkscale_forks_total{outcome="unavailable"}`: 3, `vxlet_forkscale_forks_total{outcome="no-point"}`: 0,
			`vxlet_gc_removed_total{kind="point"}`: 1,
		})
	})
}

func TestPointIsGone(t *testing.T) {
	inBubble(t, func(t *testing.T, r *rig) {
		_, point := r.captured(podOf(0))
		pod := podOf(1)
		r.add(pod)
		r.wants(pod, ActionFork)
		_, err := r.api.Point.Remove(t.Context(), &pointpb.RemoveRequest{Point: point.GetId()})
		r.must(err)
		_, gone := r.api.Point.Get(t.Context(), &pointpb.GetRequest{Point: point.GetId()})
		for range forkTries + 1 {
			r.Forked(pod, point.GetId(), gone)
		}
		if got, _ := r.next(pod, hash); got.Action == ActionFork {
			t.Error("it is sent to a point that is gone")
		}
		// It was not to blame, so it forks from the next one.
		r.make(r.cold(podOf(0), hash), ours())
		synctest.Wait()
		r.wants(pod, ActionFork)
	})
}

// Only points with this cluster's label and the role are ever removed.
func TestSweepRemovesOnlyOurs(t *testing.T) {
	inBubble(t, func(t *testing.T, r *rig) {
		machine := r.cold(podOf(0), hash)
		gone := func(l state.Labels) state.Labels { return l.With(state.LabelRSUID, "deleted").With(LabelInvalid, "x") }
		used := r.make(machine, ours())
		foreign := map[string]string{
			"of another cluster":     r.make(machine, gone(ours()).With(state.LabelCluster, "prod")),
			"with another role":      r.make(machine, gone(ours()).With(state.LabelRole, "snapshot")),
			"without labels":         r.make(machine, state.Labels{"app": "db"}),
			"without the ReplicaSet": r.make(machine, state.ForCluster("dev", state.RoleReadyPoint)),
		}
		second, old := r.make(machine, ours()), r.make(machine, ours().With(state.LabelTemplateHash, "before"))
		invalid, orphan := r.make(machine, ours().With(LabelInvalid, "x")), r.make(machine, gone(ours()))
		r.restart()
		time.Sleep(leaseTime - time.Second)
		if n := len(r.points()); n != 9 {
			t.Fatalf("%d points right after the start, want all 9", n)
		}
		time.Sleep(2 * time.Minute)
		for name, id := range map[string]string{"a second capture": second, "of an old template": old, "given up": invalid} {
			if r.there(id) {
				t.Errorf("the point %s is still there", name)
			}
		}
		if !r.there(orphan) {
			t.Error("the point of a ReplicaSet that the lister lacks is removed at once")
		}
		time.Sleep(missingTime)
		if r.there(orphan) {
			t.Error("the point of a deleted ReplicaSet is still there")
		}
		if !strings.Contains(r.said(), "replicaSet=default/deleted") {
			t.Error("the log does not name the deleted ReplicaSet")
		}
		time.Sleep(time.Hour)
		for name, id := range foreign {
			if !r.there(id) {
				t.Errorf("the point %s was removed", name)
			}
		}
		if !r.there(used) {
			t.Error("the point in use was removed")
		}
		r.counted(metricstest.Values{`vxlet_gc_removed_total{kind="point"}`: 4})
	})
}

// A cluster that gives more points than was asked for is no reason to remove them.
func TestSweepLooksAtTheLabels(t *testing.T) {
	inBubble(t, func(t *testing.T, r *rig) {
		foreign := r.make(r.cold(podOf(0), hash), ours().With(state.LabelCluster, "prod").With(state.LabelRSUID, "deleted"))
		all := &pointpb.ListAnswer{Points: r.points()}
		r.cluster.Override("Point.List", func(context.Context, proto.Message) (proto.Message, error) { return proto.CloneOf(all), nil })
		time.Sleep(time.Hour)
		if n := len(r.cluster.Calls("Point.Remove")); n != 0 {
			t.Errorf("%d removals, and the only point is another cluster's: %s", n, foreign)
		}
	})
}

func TestReplicaSetGoes(t *testing.T) {
	inBubble(t, func(t *testing.T, r *rig) {
		_, point := r.captured(podOf(0))
		id := point.GetId()
		time.Sleep(leaseTime)

		// The times are written out, so that the test does not change with the code's.
		// A lister that lags for a while costs nothing.
		found := r.sets.List()[0]
		_ = r.sets.Delete(found)
		time.Sleep(4 * time.Minute)
		_ = r.sets.Add(found)
		time.Sleep(2 * time.Minute)
		_ = r.sets.Delete(found)
		time.Sleep(3 * time.Minute)
		_ = r.sets.Add(found)
		time.Sleep(time.Minute)

		r.scale(0)
		time.Sleep(8 * time.Minute)
		r.scale(1)
		time.Sleep(2 * time.Minute)
		r.scale(0)
		time.Sleep(8 * time.Minute)
		if !r.there(id) {
			t.Fatal("the point was removed too soon")
		}
		time.Sleep(4 * time.Minute)
		if r.there(id) {
			t.Error("the point of a ReplicaSet with no replicas is still there")
		}
	})
}

func TestLease(t *testing.T) {
	inBubble(t, func(t *testing.T, r *rig) {
		_, point := r.captured(podOf(0))
		id := point.GetId()
		time.Sleep(2 * leaseTime)
		pods := podsOf(1, 3)
		r.add(pods...)
		r.wants(pods[0], ActionFork)
		r.wants(pods[1], ActionFork)
		now := time.Now()
		_ = r.sets.Delete(r.sets.List()[0])
		r.scale(1, func(rs *appsv1.ReplicaSet) { rs.DeletionTimestamp = &podOf(0).CreationTimestamp })
		r.Forked(pods[0], id, nil)
		time.Sleep(leaseTime - 2*time.Second)
		if !r.there(id) {
			t.Fatal("the point was removed while a fork was made from it")
		}
		time.Sleep(sweepEvery + 3*time.Second)
		if r.there(id) {
			t.Errorf("the point is still there %v after it was given out", time.Since(now))
		}
	})
}

// A ConfigMap that env uses changes: new pods start cold, and their first is the new point.
func TestInputsChange(t *testing.T) {
	inBubble(t, func(t *testing.T, r *rig) {
		const changed = "fedcba9876543210"
		pods := podsOf(0, 4)
		source, point := r.captured(pods[0])
		time.Sleep(2 * leaseTime)
		r.add(pods...)
		got := r.ask(pods[1:], changed)
		if n := count(got); n[ActionCold] != 1 || n[ActionWait] != 2 {
			t.Fatalf("%v, want 1 cold start and 2 waits", n)
		}
		synctest.Wait()
		if reasons := r.reasons(); !slices.Equal(reasons, []string{EventCaptured, EventPaused}) || !strings.Contains(r.events[1].message, "web-0") {
			t.Errorf("events %+v, want one that says why new pods are not forked", r.events)
		}
		if !r.there(point.GetId()) {
			t.Error("the point goes the moment that one pod has other inputs")
		}
		r.Ready(pods[0], source, changed) // it was started with the old ones
		first := pods[1:][slices.IndexFunc(pods[1:], func(p *corev1.Pod) bool { return got[p.Name].Action == ActionCold })]
		r.Ready(first, r.cold(first, changed), changed)
		time.Sleep(3 * time.Minute)
		if reasons := r.reasons(); !slices.Equal(reasons, []string{EventCaptured, EventPaused, EventCaptured}) {
			t.Errorf("events %v", reasons)
		}
		now := r.one()
		if now.GetLabels()[state.LabelInputsHash] != changed || now.GetLabels()[state.LabelPod] != first.Name {
			t.Errorf("the point %v", now)
		}
		if got, from := r.next(pods[3], changed); got.Action != ActionFork || from.GetId() != now.GetId() {
			t.Errorf("%+v from %v", got, from)
		}
	}, fakecontrol.PointsReadyAtOnce())
}

func TestRemovalIsTriedAgain(t *testing.T) {
	inBubble(t, func(t *testing.T, r *rig) {
		id := r.make(r.cold(podOf(0), hash), ours().With(LabelInvalid, "x"))
		r.cluster.FailNext("Point.Remove", fakecontrol.NoLeader(), 2)
		time.Sleep(leaseTime + 5*time.Minute)
		if r.there(id) {
			t.Error("the point is still there")
		}
		r.counted(metricstest.Values{`vxlet_gc_removed_total{kind="point"}`: 1}) // and not the tries that failed
	})
}

func TestTells(t *testing.T) {
	for _, c := range []struct {
		err  error
		want bool
	}{
		{errors.New("the agent refused"), true},
		{&client.Failure{Class: client.Conflict, Code: client.CodeCalledOff}, true},
		{&client.Failure{Class: client.Unavailable, Code: client.CodeTimedOut}, true},
		{fakecontrol.NoRoom("full"), false},
		{fakecontrol.NoLeader(), false},
		{fakecontrol.OutcomeUnknown("x"), false},
		{&client.Failure{Class: client.Unavailable, Code: client.CodeCancelled}, false},
	} {
		if got := tells(c.err); got != c.want {
			t.Errorf("%v: %v, want %v", c.err, got, c.want)
		}
	}
}
