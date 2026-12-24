package provider

import (
	"context"
	"io"
	"os"
	"time"

	"github.com/virtual-kubelet/virtual-kubelet/errdefs"
	"github.com/virtual-kubelet/virtual-kubelet/node/api"
	corev1 "k8s.io/api/core/v1"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/internal/inside"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

const (
	// beforeName is in the name of the log that was kept of the main container before its machine was started again.
	// No container can have it for a name.
	beforeName = ".before"
	// lateLine is how much later than the end of a command its last lines may be.
	lateLine = 500 * time.Millisecond
)

// previousLog is kubectl logs --previous for the main container: what it wrote in the run that the pod's status has as
// its last state, as with the kubelet.
//
// The cluster has one log for all runs of a machine since it booted, so the run is cut out of it by its times. The log
// of a machine that was stopped since then was kept on this host.
func (p *Provider) previousLog(ctx context.Context, pod *corev1.Pod, machine *clusterpb.Placed, opts api.ContainerLogOpts) (io.ReadCloser, error) {
	name := pod.Spec.Containers[0].Name
	var last *corev1.ContainerStateTerminated
	var state corev1.ContainerState
	if len(pod.Status.ContainerStatuses) > 0 {
		state, last = pod.Status.ContainerStatuses[0].State, pod.Status.ContainerStatuses[0].LastTerminationState.Terminated
	}
	if last == nil {
		return nil, errdefs.InvalidInputf("previous terminated container %q in pod %q not found", name, pod.Name)
	}
	run, live := spanOf(last, state), false
	kept, before := p.logPath(pod.UID, ""), p.logPath(pod.UID, beforeName)
	_, missing := os.Stat(kept)
	if missing != nil && machine.GetPhase() != modelpb.Phase_PHASE_STOPPED {
		exact, known := p.spanBy(ctx, machine, last)
		if exact != nil {
			return p.streams.LogsOf(ctx, machine.GetId(), *exact, opts)
		}
		live = !known // or else that run was before the machine was started again
	}
	// This can also be the log of a run before that one, which then began later than it was written.
	if file, err := os.Stat(before); err == nil && !file.ModTime().Before(last.StartedAt.Time) {
		return inside.KeptLogOf(before, run, opts)
	}
	switch {
	case missing == nil: // the machine is stopped, or soon will be
		return inside.KeptLogOf(kept, run, opts)
	case live:
		return p.streams.LogsOf(ctx, machine.GetId(), run, opts)
	}
	return nil, errdefs.InvalidInputf("the log of the previous terminated container %q in pod %q was not kept", name, pod.Name)
}

// spanOf is when a run wrote its log by what the pod's status says, which has whole seconds. now is the state after it.
func spanOf(last *corev1.ContainerStateTerminated, now corev1.ContainerState) inside.Span {
	run := inside.Span{From: last.StartedAt.Time, To: last.FinishedAt.Add(time.Second + lateLine)}
	next := time.Time{}
	switch {
	case now.Running != nil:
		next = now.Running.StartedAt.Time
	case now.Terminated != nil:
		next = now.Terminated.StartedAt.Time
	}
	if next.After(last.FinishedAt.Time) && next.Before(run.To) {
		run.To = next.Add(-1)
	}
	return run
}

// spanBy is when a run wrote its log by what the agent says, which knows it better, and nil when it does not know the
// run. known says that it knows of others.
func (p *Provider) spanBy(ctx context.Context, machine *clusterpb.Placed, last *corev1.ContainerStateTerminated) (run *inside.Span, known bool) {
	ctx, cancel := context.WithTimeout(ctx, agentTime)
	defer cancel()
	agent := agentv1.NewAgentClient(p.Virtax.GuestConn(machine.GetId(), agentv1.ServiceName))
	status, err := agent.Status(ctx, &agentv1.StatusRequest{})
	if err != nil {
		p.Log.Debug("the agent does not say when the container's previous run was", "machine", machine.GetId(), "error", err)
		return nil, false
	}
	runs := status.GetRuns()
	for i, one := range runs {
		start, end := second(one.StartedUnixMs), second(one.EndedUnixMs)
		if one.EndedUnixMs == 0 || !start.Equal(&last.StartedAt) || !end.Equal(&last.FinishedAt) {
			continue
		}
		run = &inside.Span{From: time.UnixMilli(one.StartedUnixMs), To: time.UnixMilli(one.EndedUnixMs).Add(lateLine)}
		if i+1 < len(runs) {
			if next := time.UnixMilli(runs[i+1].StartedUnixMs); next.Before(run.To) {
				run.To = next.Add(-1)
			}
		}
	}
	return run, len(runs) > 0
}

// logAnew puts away the logs that were kept of a pod whose machine runs again. That of the main container is its
// previous one now.
func (w *worker) logAnew() {
	w.logged, w.logTries = false, time.Time{}
	kept, before := w.p.logPath(w.uid, ""), w.p.logPath(w.uid, beforeName)
	if kept == "" {
		return
	}
	if _, err := os.Stat(kept); err == nil {
		if err := os.Rename(kept, before); err != nil {
			w.log.Warn("the log of the container's last run could not be put away", "error", err)
		}
	}
	w.p.dropLogBut(w.uid, before)
}
