package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/Manuel-dev01/vxlet/internal/report"
	"github.com/Manuel-dev01/vxlet/internal/state"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	clusterapi "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/cluster"
)

// The figures of a move.
const (
	figurePause    = "move.pause"           // how long the machine stood still, as its old worker says
	figureMoved    = "move.duration"        // from the request on the pod until vxlet had it on the new worker
	figureRequests = "move.requests"        // sent from some time before the request until some time after the move
	figureFailed   = "move.failed_requests" // of these
	figureWorst    = "move.worst_request"   // the slowest of these
	figureSame     = "move.same"            // 1 when the pod, its address and its restarts are what they were
	modeMove       = "move"
)

// moves has the one pod of the Deployment move from worker to worker, while requests go to it.
func (b *bench) moves(ctx context.Context) error {
	of, err := b.kube.AppsV1().Deployments(b.namespace).Get(ctx, b.deployment, metav1.GetOptions{})
	if err != nil {
		return err
	}
	out, err := openResults(b.out)
	if err != nil {
		return err
	}
	defer out.close()
	pods, err := b.watch(ctx, of)
	if err != nil {
		return err
	}
	b.from, b.to = 1, 1
	if err := out.describe(ctx, b, of.Spec.Template.Spec.Containers[0], map[string]any{
		"scenario": modeMove, "deployment": b.deployment, "url": b.url, "rate": b.rate, "runs": b.runs, "around": b.around.String(),
	}); err != nil {
		return err
	}
	from, remove, err := b.generator(ctx)
	if err != nil {
		return err
	}
	defer remove()
	for i := range b.runs {
		if err := b.move(ctx, out, pods, from, i); err != nil {
			return fmt.Errorf("move %d: %w", i, err)
		}
	}
	return nil
}

func (b *bench) move(ctx context.Context, out *results, pods *watched, from *corev1.Pod, run int) error {
	var before *corev1.Pod
	var machine *clusterpb.Placed
	err := b.until(ctx, "there is one replica, and it is ready", func() (bool, error) {
		there := pods.list()
		if len(there) != 1 || !isReady(there[0]) {
			return false, nil
		}
		machines, err := b.machines(ctx, there)
		if err != nil || len(machines) != 1 || machines[0].GetOn() == "" {
			return false, err
		}
		before, machine = there[0], machines[0]
		return true, nil
	})
	if err != nil {
		return err
	}
	to, err := b.otherWorker(ctx, machine.GetOn())
	if err != nil {
		return err
	}

	stop := b.loads(ctx, from)
	moved, err := b.askMove(ctx, before, to)
	if err == nil {
		err = wait(ctx, b.around)
	}
	sent, failed := stop()
	if err := errors.Join(err, failed); err != nil {
		return err
	}
	now, err := b.kube.CoreV1().Pods(b.namespace).Get(ctx, before.Name, metav1.GetOptions{})
	if err != nil {
		return err
	}
	same := 0.0
	if now.UID == before.UID && now.Status.PodIP == before.Status.PodIP && restarts(now) == restarts(before) && isReady(now) {
		same = 1
	}
	b.log.Info("moved", "run", run, "from", moved.From, "to", moved.To, "failed", sent.Failed, "sent", sent.Sent, "same", same == 1)
	sample := func(figure string, value float64, unit string) error {
		return out.sample(sample{Figure: figure, Mode: modeMove, From: 1, N: 1, Run: run, Value: value, Unit: unit, Pod: before.Name, T: time.Now().UTC()})
	}
	var paused error
	if moved.HeldStillMS != nil { // or else nobody heard, and the table says of how many moves it was
		paused = sample(figurePause, float64(*moved.HeldStillMS), "ms")
	}
	return errors.Join(paused, sample(figureMoved, moved.took.Seconds(), "s"),
		sample(figureRequests, float64(sent.Sent), "requests"), sample(figureFailed, float64(sent.Failed), "requests"),
		sample(figureWorst, sent.WorstMS, "ms"), sample(figureSame, same, "pods"),
	)
}

func restarts(pod *corev1.Pod) int32 {
	if len(pod.Status.ContainerStatuses) == 0 {
		return 0
	}
	return pod.Status.ContainerStatuses[0].RestartCount
}

type moved struct {
	report.Move
	took time.Duration
}

// askMove asks for the move on the pod, as anybody would, and waits until vxlet tells of its end. Requests are under
// way for a while before.
func (b *bench) askMove(ctx context.Context, pod *corev1.Pod, to string) (moved, error) {
	if err := wait(ctx, b.around); err != nil {
		return moved{}, err
	}
	patch, err := json.Marshal(map[string]any{"metadata": map[string]any{"uid": pod.UID, "annotations": map[string]string{state.AnnotationMoveTo: to}}})
	if err != nil {
		return moved{}, err
	}
	asked := time.Now()
	if _, err := b.kube.CoreV1().Pods(b.namespace).Patch(ctx, pod.Name, types.MergePatchType, patch, metav1.PatchOptions{}); err != nil {
		return moved{}, err
	}
	var is report.Move
	err = b.until(ctx, "vxlet tells of the move", func() (bool, error) {
		status, err := report.Read(ctx, b.kube)
		if err != nil {
			return false, err
		}
		for _, node := range status.Nodes {
			for _, one := range node.Moves {
				if one.Namespace == pod.Namespace && one.Pod == pod.Name && one.At.After(asked) {
					is = one
					return true, nil
				}
			}
		}
		return false, nil
	})
	switch {
	case err != nil:
		return moved{}, err
	case is.Error != "":
		return moved{}, fmt.Errorf("vxlet did not move it: %s", is.Error)
	case is.To != to:
		return moved{}, fmt.Errorf("it went to %s and not to %s", is.To, to)
	}
	return moved{is, is.At.Sub(asked)}, nil
}

// otherWorker is one that takes machines and is not this one.
func (b *bench) otherWorker(ctx context.Context, than string) (string, error) {
	nodes, err := b.virtax.Cluster.Nodes(ctx, &clusterapi.NodesRequest{})
	if err != nil {
		return "", err
	}
	var names []string
	for _, member := range nodes.GetMembers() {
		if worker := member.GetNode().GetWorker(); worker != nil && worker.GetName() != than && member.GetHealth() == clusterpb.Health_HEALTH_ALIVE &&
			member.GetMembership() == clusterpb.Membership_MEMBERSHIP_SERVING {
			names = append(names, worker.GetName())
		}
	}
	if len(names) == 0 {
		return "", fmt.Errorf("there is no worker but %s", than)
	}
	return slices.Min(names), nil
}
