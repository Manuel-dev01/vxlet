package provider

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/Manuel-dev01/vxlet/internal/inside"
	"github.com/Manuel-dev01/vxlet/internal/mapping"
	"github.com/Manuel-dev01/vxlet/internal/node"
	"github.com/Manuel-dev01/vxlet/internal/state"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	clusterapi "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/cluster"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// A worker is dead for virtax when it has said nothing for some time, 30 seconds unless the cluster is told otherwise.
// Its machines stay its own, in the phase that it last told, and nobody else can start them. virtax does not say
// whether they run: a worker that is only cut off goes on with them, and nothing stops them there. So for vxlet such a
// machine may run and may not. Its pod is not ready, and its name and its disks stay taken until the worker is back.
//
// virtax takes a stop and a removal of such a machine all the same, and at once (seen with 0.1.22). That says nothing of
// what runs there. Without the machine its volumes would be no machine's, and whether virtax then keeps them from
// another one until the worker has let them go is documented from 0.1.22 only. So vxlet asks for neither while the
// worker is dead.
//
// All workers are one Kubernetes node, which stays ready. So Kubernetes itself neither notices nor replaces anything.

const (
	eventWorkerDead = "WorkerDead"
	eventWorkerBack = "WorkerBack"
	eventReplaced   = "ReplacedOnDeadWorker"

	// unreachableTime is how long a pod stays on a dead worker that does not say so itself. Kubernetes writes the same
	// into each pod that is made, unless its API server is told not to.
	unreachableTime = 5 * time.Minute
	// stuckAgain is how often a deleted pod says that it cannot end. Kubernetes forgets events after an hour.
	stuckAgain = 30 * time.Minute
	// workersTime is how long the cluster may take to say how its workers are.
	workersTime = 10 * time.Second
	// isDead is in the message of the Ready condition of each pod whose worker is dead.
	isDead = " is dead since "
)

// deadSince says since when a worker is dead, if it is.
func (p *Provider) deadSince(worker string) (time.Time, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	since, dead := p.dead[worker]
	return since, dead
}

// health takes the news that a worker is dead or alive again, and has the pods looked at at once.
func (p *Provider) health(event *clusterapi.Event) {
	name, is := event.GetNodeHealth().GetNode(), event.GetNodeHealth().GetTo()
	p.mu.Lock()
	if is == clusterapi.NodeHealth_TO_DEAD {
		p.dead[name] = when(event)
	} else {
		delete(p.dead, name)
	}
	p.mu.Unlock()
	p.Wake()
	p.lookAtWorkers() // which also tells whether the event was old
}

// when is the time of an event, and never one that is yet to come, should two clocks differ.
func when(event *clusterapi.Event) time.Time {
	now := time.Now()
	if at := event.GetTime(); at.IsValid() && at.AsTime().Before(now) {
		return at.AsTime()
	}
	return now
}

// lookAtWorkers has tendWorkers look soon.
func (p *Provider) lookAtWorkers() {
	select {
	case p.workersChanged <- struct{}{}:
	default:
	}
}

// tendWorkers keeps up with which workers are dead, and sees to the pods on them, until ctx ends.
func (p *Provider) tendWorkers(ctx context.Context) {
	for ctx.Err() == nil {
		after, err := p.tendDead(ctx)
		if err != nil && ctx.Err() == nil {
			p.Log.Warn("it is not known how the workers are, or their pods could not be seen to", "error", err, "again_in", resyncAgain)
			after = resyncAgain
		}
		timer := time.NewTimer(after)
		select {
		case <-ctx.Done():
		case <-timer.C:
		case <-p.workersChanged:
		}
		timer.Stop()
	}
}

// tendDead looks at which workers are dead now, sees to the pods on them, and says when to look again.
func (p *Provider) tendDead(ctx context.Context) (time.Duration, error) {
	call, cancel := context.WithTimeout(ctx, workersTime)
	defer cancel()
	nodes, err := p.Virtax.Cluster.Nodes(call, &clusterapi.NodesRequest{})
	if err != nil {
		return 0, err
	}
	dead, room := map[string]time.Time{}, false
	for _, member := range nodes.GetMembers() {
		room = room || node.Takes(member, p.Cluster.NodeName)
		if worker := member.GetNode().GetWorker(); worker != nil && member.GetHealth() == clusterpb.Health_HEALTH_DEAD {
			since, known := p.deadSince(worker.GetName())
			if !known {
				since = p.diedAt(ctx, worker.GetName())
			}
			dead[worker.GetName()] = since
		}
	}
	p.mu.Lock()
	news := !p.deadKnown || !maps.Equal(dead, p.dead)
	p.dead, p.deadKnown = maps.Clone(dead), true
	p.mu.Unlock()
	if news {
		p.Log.Info("the workers that are dead", "now", slices.Sorted(maps.Keys(dead)))
		p.Wake()
	}
	after := resyncEvery
	for worker, since := range dead {
		next, err := p.replace(ctx, worker, since, room)
		if err != nil {
			return 0, fmt.Errorf("the pods on %s: %w", worker, err)
		}
		after = min(after, next)
	}
	return after, nil
}

// diedAt is when a worker was found dead, for a controller that was not there. The control node keeps the last events.
// When it has this one no more, the time counts from now: a pod is replaced later then, and never too early.
func (p *Provider) diedAt(ctx context.Context, worker string) time.Time {
	ctx, cancel := context.WithTimeout(ctx, workersTime)
	defer cancel()
	stream, err := p.Virtax.Cluster.Events(ctx, &clusterapi.EventsRequest{After: proto.Uint64(0), Follow: proto.Bool(false), Node: &worker})
	var last *clusterapi.Event
	for err == nil {
		var event *clusterapi.Event
		if event, err = stream.Recv(); err == nil && event.GetNodeHealth().GetNode() == worker {
			last = event
		}
	}
	if last.GetNodeHealth().GetTo() != clusterapi.NodeHealth_TO_DEAD {
		return time.Now()
	}
	return when(last)
}

// replace deletes the pods on a dead worker whose time there is over, so that their ReplicaSets make others, as
// Kubernetes does with the pods of a node that is unreachable. room says whether there is a worker to put them on. The
// machine of such a pod stays, and the pod with it, until the worker is back and has stopped it.
func (p *Provider) replace(ctx context.Context, worker string, since time.Time, room bool) (time.Duration, error) {
	list, err := p.Virtax.Machine.List(ctx, &machinepb.ListRequest{
		On: &worker, Matching: &modelpb.Matching{Labels: state.ForCluster(p.Cluster.Name, state.RolePod)},
	})
	if err != nil {
		return 0, err
	}
	after := resyncEvery
	for _, machine := range list.GetMachines() {
		labels := machine.GetLabels()
		pod, err := p.Pods.Pods(labels[state.LabelNamespace]).Get(labels[state.LabelPod])
		if err != nil || string(pod.UID) != labels[state.LabelPodUID] || ended(pod) ||
			pod.Spec.NodeName != "" && pod.Spec.NodeName != p.Cluster.NodeName { // it is the other vxlet's
			continue
		}
		if pod.DeletionTimestamp != nil {
			p.cannotEnd(pod, worker, since)
			continue
		}
		stays, never := patience(pod)
		if never != "" || !room {
			continue
		}
		if left := time.Until(since.Add(stays)); left > 0 {
			after = min(after, left)
			continue
		}
		err = p.Kube.CoreV1().Pods(pod.Namespace).Delete(ctx, pod.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &pod.UID}})
		if apierrors.IsNotFound(err) || apierrors.IsConflict(err) {
			continue // it is gone, or another has its name
		}
		if err != nil {
			return 0, fmt.Errorf("delete the pod %s: %w", nameOf(pod), err)
		}
		p.Log.Warn("deleted a pod, as its worker is dead", "pod", nameOf(pod), "worker", worker, "since", since)
		p.eventOn(pod, corev1.EventTypeWarning, eventReplaced, "The virtax worker %s%s%s, for longer than the pod stays on it. "+
			"The pod was deleted, so that its ReplicaSet makes another", worker, isDead, since.UTC().Format(time.RFC3339))
	}
	return after, nil
}

// patience says how long a pod stays on a dead worker before another is made in its place, or why that never happens.
//
// Only pods of ReplicaSets are replaced, of which Kubernetes itself may have one too many for a while. A pod of a
// StatefulSet must not run twice, and nobody can say that the old one does not run. One with a persistent volume would
// gain nothing: the disk goes to no second machine as long as the first is there, and vxlet leaves that alone.
func patience(pod *corev1.Pod) (stays time.Duration, never string) {
	if of := metav1.GetControllerOf(pod); of == nil || of.Kind != "ReplicaSet" {
		return 0, "it belongs to no ReplicaSet"
	}
	for i := range pod.Spec.Volumes {
		if claim := mapping.ClaimName(pod, &pod.Spec.Volumes[i]); claim != "" {
			return 0, fmt.Sprintf("the machine may still write to its volume %s", claim)
		}
	}
	tolerated, least := false, time.Duration(-1)
	for _, one := range pod.Spec.Tolerations {
		if one.Effect != "" && one.Effect != corev1.TaintEffectNoExecute ||
			one.Key != corev1.TaintNodeUnreachable && (one.Key != "" || one.Operator != corev1.TolerationOpExists) ||
			one.Operator != corev1.TolerationOpExists && one.Value != "" { // the taint has no value
			continue
		}
		tolerated = true
		if one.TolerationSeconds != nil {
			if span := time.Duration(max(0, *one.TolerationSeconds)) * time.Second; least < 0 || span < least {
				least = span
			}
		}
	}
	switch {
	case !tolerated:
		return unreachableTime, ""
	case least < 0:
		return 0, "it tolerates " + corev1.TaintNodeUnreachable + " for ever"
	}
	return least, ""
}

// cannotEnd has an event tell why a deleted pod stays, from time to time.
func (p *Provider) cannotEnd(pod *corev1.Pod, worker string, since time.Time) {
	p.mu.Lock()
	told, before := p.stuck[pod.UID]
	again := !before || time.Since(told) >= stuckAgain
	if again {
		maps.DeleteFunc(p.stuck, func(_ types.UID, at time.Time) bool { return time.Since(at) >= stuckAgain })
		p.stuck[pod.UID] = time.Now()
	}
	p.mu.Unlock()
	if again {
		p.eventOn(pod, corev1.EventTypeWarning, eventWorkerDead, "The pod cannot end: the virtax worker %s%s%s, and nobody can say that its "+
			"machine does not run there. It ends once the worker is back. Until then its name and its volumes stay taken",
			worker, isDead, since.UTC().Format(time.RFC3339))
	}
}

func (p *Provider) eventOn(pod *corev1.Pod, kind, reason, format string, args ...any) {
	if p.Events != nil {
		p.Events.Eventf(&corev1.ObjectReference{
			Kind: "Pod", APIVersion: "v1", Namespace: pod.Namespace, Name: pod.Name, UID: pod.UID, ResourceVersion: pod.ResourceVersion,
		}, kind, reason, format, args...)
	}
}

// severed says whether the machine is on a dead worker, and tells that its pod is not ready then. What is known of the
// container stays as it was, and it is probed anew once the worker is back: nothing says that it has failed.
func (w *worker) severed(machine *clusterpb.Placed) bool {
	on := machine.GetOn()
	if on == "" && machine.GetPhase() == modelpb.Phase_PHASE_STOPPED {
		on = w.on // it was stopped, and when the worker is dead by now, that need not have been the worker's word
	}
	since, dead := w.p.deadSince(on)
	w.mu.Lock()
	removing := w.removing
	w.mu.Unlock()
	pod, before := w.pod(), "" // the message of its Ready condition, which a controller before this one may have told
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodReady && strings.Contains(c.Message, isDead) {
			before = c.Message
		}
	}
	if before != "" && machine.GetPhase() == modelpb.Phase_PHASE_STOPPED && machine.GetWanted() == modelpb.Phase_PHASE_RUNNING && hadRun(pod) {
		// The worker is back, and its server was started again: it starts the machine from its disks. An event comes when
		// it runs. Only when the pod goes on being told as it was, it is seen by then that its container was restarted.
		return true
	}
	if !dead {
		if before == "" || removing {
			return false
		}
		w.p.mu.Lock()
		known := w.p.deadKnown
		w.p.mu.Unlock()
		if known {
			w.event(corev1.EventTypeNormal, eventWorkerBack, "The virtax worker %s is back", on)
		}
		return !known // it stays as the last controller left it until this one has asked
	}
	if pod.DeletionTimestamp != nil {
		// tendDead looks for the machines on a dead worker. virtax does not list this one there when it was told to stop
		// before anybody knew of the death.
		w.p.cannotEnd(pod, on, since)
	}
	why := "the virtax worker " + on + isDead + since.UTC().Format(time.RFC3339)
	if !strings.Contains(before, why) && !removing && pod.DeletionTimestamp == nil { // or else cannotEnd says it
		next := ""
		if stays, never := patience(pod); never != "" {
			next = "It is not replaced, as " + never
		} else {
			next = fmt.Sprintf("It is replaced when that lasts longer than %s and another worker is there", stays)
		}
		w.event(corev1.EventTypeWarning, eventWorkerDead, "The pod is not ready: %s. %s. Once the worker is back, the pod goes on there", why, next)
	}
	if w.prober != nil {
		started, _, _ := w.prober.Result()
		postStart := w.started // it has run, and does not run twice
		w.stopProber()
		w.started, w.resume = postStart, &inside.Resume{Started: started}
	} else if w.resume != nil {
		w.resume.Ready = false
	}
	w.restBeside()
	w.unawait()
	w.poll = firstPoll
	if machine.GetOn() == "" { // what its worker told last is that it ran
		machine = proto.CloneOf(machine)
		machine.Phase, machine.Wanted, machine.Ended = modelpb.Phase_PHASE_RUNNING, modelpb.Phase_PHASE_RUNNING, nil
	}
	seen := sight{machine: machine, forked: w.comesWarm(pod, machine), unstarted: !hadRun(pod), message: why}
	if len(pod.Status.ContainerStatuses) > 0 {
		started := pod.Status.ContainerStatuses[0].Started
		seen.started = started != nil && *started
	}
	w.tell(seen)
	return true
}

// mayRun says that the machine of a pod that is to go has to stay for now, as it may still run on a dead worker. It is
// neither stopped nor removed then, so that no other machine gets a volume that it may still write to.
func (w *worker) mayRun(ctx context.Context, machine *clusterpb.Placed) (bool, error) {
	if on := machine.GetOn(); on != "" {
		w.on = on
	}
	if w.severed(machine) {
		return true, nil
	}
	volume := slices.ContainsFunc(machine.GetShape().GetDevices(), func(one *modelpb.Device) bool {
		return strings.HasPrefix(one.GetBlock().GetName(), "vol-") // as the mapping calls them
	})
	if !volume || machine.GetPhase() != modelpb.Phase_PHASE_STOPPED {
		return false, nil
	}
	// Its volume is free once it is removed. The news of a death may be on its way, and a controller that starts anew
	// does not know where the machine was, so the cluster is asked.
	return w.onDead(ctx)
}

// onDead asks the cluster whether the pod's worker is dead, or any is when it is not known which was the pod's.
func (w *worker) onDead(ctx context.Context) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, workersTime)
	defer cancel()
	nodes, err := w.p.Virtax.Cluster.Nodes(ctx, &clusterapi.NodesRequest{})
	if err != nil {
		return false, fmt.Errorf("look whether the worker of the machine is dead: %w", err)
	}
	return slices.ContainsFunc(nodes.GetMembers(), func(one *clusterpb.Member) bool {
		worker := one.GetNode().GetWorker()
		return worker != nil && one.GetHealth() == clusterpb.Health_HEALTH_DEAD && (w.on == "" || w.on == worker.GetName())
	}), nil
}
