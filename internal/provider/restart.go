package provider

import (
	"context"
	"time"

	corev1 "k8s.io/api/core/v1"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
)

// A container whose probe failed is started again in its machine, as a kubelet starts a container again and not its pod:
// the agent ends the run, and its shim, which init starts again, sees to it that nothing of it is left (guest.Fresh).
// What is in the machine's memory and is not the container's own, such as an emptyDir, stays.
//
// The machine is started again instead when the agent or the shim is one of before that was so, does not answer, or says
// that something of the run is left. A pod that is never restarted has its machine stopped, since nothing follows.

// instead is a run that could not be ended in its machine.
type instead struct {
	run       int64 // when it began
	why, left string
	until     time.Time // what is left of its grace
}

// restartsInPlace says whether the agent can end the main container's run as init would, and have it start afresh. The
// configuration of a pod that was made before vxlet did so does not have the stop signal.
func restartsInPlace(status *agentv1.PodStatus, config agentv1.Config, machine *clusterpb.Placed) bool {
	signal := config.StopSignal
	if config.Main != nil {
		signal = config.Main.StopSignal
	}
	return status.GetRestartsInPlace() && signal == machine.GetInside().GetRun().GetStopSignal()
}

// insteadOf has the machine started again when its container could not be. The preStop hook has run by then. unanswered
// is what became of the last call to the agent.
func (w *worker) insteadOf(
	ctx context.Context, pod *corev1.Pod, machine *clusterpb.Placed, had runs, unanswered error,
) (handled bool, after time.Duration, err error) {
	of := w.several.instead.Load()
	if of == nil {
		return false, 0, nil
	}
	if unanswered != nil && !client.Is(unanswered, client.CodeTimedOut) {
		return false, 0, nil // the cluster knows of something else, such as a move
	}
	w.several.instead.Store(nil)
	if last := had.now(); unanswered == nil && last.GetStartedUnixMs() > of.run {
		return false, 0, nil // it was, after all
	}
	w.log.Warn("the container cannot be started again in its machine, so that is", "left", of.left)
	now := time.Now()
	w.halt = halt{since: now}
	after, err = w.stops(ctx, pod, machine, of.why, max(leastGrace, of.until.Sub(now)))
	return true, after, err
}

// released waits until no capture needs the container as it is, but not for longer than given. What it gives is to be
// called when the container was ended.
func (w *worker) released(machine *clusterpb.Placed, most time.Duration) (over func()) {
	release := w.release(w.pod(), machine)
	if release == nil {
		return func() {}
	}
	select {
	case <-release:
	case <-time.After(most):
	}
	return func() {
		<-release
		w.mu.Lock()
		removing := w.removing
		w.mu.Unlock()
		if !removing {
			w.stays(machine)
		}
	}
}

// longRun is a run after which the next one does not wait, as in the shim.
const longRun = 10 * time.Minute

// waitsAgain has an event tell, once, that the container waits before it is started again.
func (w *worker) waitsAgain(pod *corev1.Pod, of runs) {
	last := of.now()
	if last.GetStartedUnixMs() == w.waited || of.before+len(of.last) < 2 || last.GetEndedUnixMs()-last.GetStartedUnixMs() >= longRun.Milliseconds() {
		return
	}
	w.waited = last.GetStartedUnixMs()
	w.event(corev1.EventTypeWarning, eventBackOff, "Back-off restarting failed container %s in pod %s_%s(%s)",
		pod.Spec.Containers[0].Name, pod.Name, pod.Namespace, pod.UID)
}
