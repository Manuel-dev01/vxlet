package controller

import (
	"context"
	"fmt"
	"strings"

	"k8s.io/apimachinery/pkg/labels"
	corev1listers "k8s.io/client-go/listers/core/v1"

	"github.com/Manuel-dev01/vxlet/internal/forkscale"
	"github.com/Manuel-dev01/vxlet/internal/provider"
	"github.com/Manuel-dev01/vxlet/internal/report"
	"github.com/Manuel-dev01/vxlet/internal/state"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// tell gives what kubectl vxlet shows of a node: its pods with their machines, its ready-points, and the last moves.
func tell(cfg Config, pods corev1listers.PodLister, p *provider.Provider, forks *forkscale.Scaler) func(context.Context) (report.Status, error) {
	return func(ctx context.Context) (report.Status, error) {
		status := report.Status{Cluster: cfg.Cluster, Version: cfg.Version}
		list, err := cfg.Virtax.Machine.List(ctx, &machinepb.ListRequest{Matching: &modelpb.Matching{Labels: state.ForCluster(cfg.Cluster, state.RolePod)}})
		if err != nil {
			return status, fmt.Errorf("list the machines: %w", err)
		}
		machines, started := map[string]*clusterpb.Placed{}, map[string]int{}
		for _, machine := range list.GetMachines() {
			has := machine.GetLabels()
			machines[has[state.LabelPodUID]] = machine
			started[has[state.LabelPoint]]++
		}
		if status.Points, err = forks.Points(ctx); err != nil {
			return status, fmt.Errorf("the ready-points: %w", err)
		}
		for i := range status.Points {
			status.Points[i].Forks = started[status.Points[i].ID]
		}
		cfg.Metrics.Points(status.Points)
		all, err := pods.List(labels.Everything())
		if err != nil {
			return status, err
		}
		for _, pod := range all {
			one := report.Pod{Namespace: pod.Namespace, Name: pod.Name, UID: string(pod.UID)}
			one.Prime, one.PrimeAt = provider.PrimeOf(pod)
			if machine := machines[one.UID]; machine != nil {
				one.Machine, one.Worker, one.ForkedFrom = machine.GetId(), machine.GetOn(), machine.GetLabels()[state.LabelForkedFrom]
				one.Phase = strings.ToLower(strings.TrimPrefix(machine.GetPhase().String(), "PHASE_"))
			}
			status.Pods = append(status.Pods, one)
		}
		for _, move := range p.Moves() {
			status.Moves = append(status.Moves, tellMove(move))
		}
		return status, nil
	}
}

func tellMove(move provider.Move) report.Move {
	one := report.Move{Namespace: move.Pod.Namespace, Pod: move.Pod.Name, From: move.From, To: move.To, At: move.At, Error: move.Failed}
	if move.HeldStill != nil {
		one.HeldStillMS = new(move.HeldStill.Milliseconds())
	}
	return one
}
