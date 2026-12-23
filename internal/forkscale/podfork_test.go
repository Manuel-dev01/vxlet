package forkscale

import (
	"testing"
	"testing/synctest"

	"google.golang.org/protobuf/proto"

	"github.com/Manuel-dev01/vxlet/internal/state"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// The point of one pod's fork, as provider/podfork.go makes it, is no ReplicaSet's ready-point.
func TestPointOfAPodFork(t *testing.T) {
	inBubble(t, func(t *testing.T, r *rig) {
		machine := r.cold(podOf(0), hash)
		labels := state.ForCluster("test", state.RoleReadyPoint).With(state.LabelNamespace, "default").With(state.LabelPod, "web").
			With(state.LabelPodFork, "copy").With(state.LabelPodUID, "u").With(state.LabelDepth, "1")
		if have := machine.GetLabels()[state.LabelCluster]; have != "" {
			labels[state.LabelCluster] = have
		}
		if _, err := r.api.Machine.Capture(t.Context(), &machinepb.CaptureRequest{Machine: machine.GetId(), Described: &modelpb.Described{
			Name: proto.String("fp-1"), Labels: &modelpb.Labels{Labels: labels}}}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		r.Scaler.points.forget()
		if points, err := r.Points(t.Context()); err != nil || len(points) != 0 {
			t.Errorf("it is told as a ready-point: %+v, %v", points, err)
		}
	})
}
