package provider

import (
	"context"
	"fmt"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/internal/chaos"
	"github.com/Manuel-dev01/vxlet/internal/inside"
	"github.com/Manuel-dev01/vxlet/internal/mapping"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

const (
	// crashFirst and crashMost bound the wait before a container is started again, as in the kubelet.
	crashFirst, crashMost = 10 * time.Second, 5 * time.Minute
	// leastGrace is what a container gets to stop after a preStop hook that took all of the grace.
	leastGrace = 2 * time.Second
	// forceAgain is how long after a forced stop it is asked for again.
	forceAgain = 5 * time.Second
	// pullTime is how long a pod waits for an image until its user is told. A disk that is there takes less.
	pullTime = 2 * time.Second
)

// The reasons of the kubelet's events that the provider makes too.
const (
	eventCreated    = "Created"
	eventPulling    = "Pulling"
	eventPulled     = "Pulled"
	eventUnhealthy  = "Unhealthy"
	eventKilling    = "Killing"
	eventStarted    = "Started"
	eventBackOff    = "BackOff"
	eventPostStart  = "FailedPostStartHook"
	eventPreStop    = "FailedPreStopHook"
	eventNoRoom     = "NoRoom"
	reasonCrashLoop = "CrashLoopBackOff"
)

// halt is a stop of the machine that is under way.
type halt struct {
	since  time.Time
	hook   chan struct{} // closed when the preStop hook has ended; nil without one
	cancel func()        // ends the hook
	least  time.Time     // until when the container may take after its hook, whatever the grace
	asked  bool          // the machine was asked to stop
	ended  chan struct{} // closed when the agent has ended all containers, of a pod with several; nil before it is asked
	// release is closed once no capture needs the machine any more; nil when none can.
	release chan struct{}
	forced  time.Time // when it was last forced to
}

// kill says that the container is stopped to be started again.
type kill struct {
	why   string
	grace time.Duration
}

// crashes is the kubelet's wait before a container that has ended is started again: none the first time,
// then the first one, which doubles each time. It begins anew once the container has run for long.
type crashes struct {
	delay time.Duration
	last  time.Time
}

func (c *crashes) next(ended time.Time, first, most time.Duration) time.Duration {
	wait := c.delay
	if c.delay == 0 || ended.Sub(c.last) > 2*most {
		wait, c.delay = 0, first
	} else {
		c.delay = min(2*c.delay, most)
	}
	c.last = ended.Add(wait)
	return wait
}

// event tells the pod's user of something that its status does not keep.
func (w *worker) event(kind, reason, format string, args ...any) {
	path := ""
	if pod := w.pod(); len(pod.Spec.Containers) > 0 {
		path = "spec.containers{" + pod.Spec.Containers[0].Name + "}"
	}
	w.eventOf(path, kind, reason, format, args...)
}

// eventOf is event for what path names in the pod.
func (w *worker) eventOf(path, kind, reason, format string, args ...any) {
	if w.p.Events == nil {
		return
	}
	pod := w.pod()
	about := &corev1.ObjectReference{
		Kind: "Pod", APIVersion: "v1", Namespace: pod.Namespace, Name: pod.Name, UID: pod.UID, ResourceVersion: pod.ResourceVersion,
		FieldPath: path,
	}
	w.p.Events.Eventf(about, kind, reason, format, args...)
}

// execOptions have a command run as the machine's own.
func execOptions(machine *clusterpb.Placed) inside.ExecOptions {
	run := machine.GetInside().GetRun()
	options := inside.ExecOptions{User: run.GetUser(), Cwd: mapping.Workdir(run), Env: map[string]string{}}
	// The agent tells only the pod's own command its address and its hostname.
	variables := machine.GetInside().GetEnvironment().GetEnv()
	for name, value := range variables {
		if text := value.GetValue(); strings.Contains(text, agentv1.PodIPHere) {
			options.Env[name] = strings.ReplaceAll(text, agentv1.PodIPHere, addressOf(machine))
		}
	}
	config, ok := mapping.AgentConfig(machine)
	if _, own := variables["HOSTNAME"]; ok && !own && config.Pod.Hostname != "" {
		options.Env["HOSTNAME"] = config.Pod.Hostname
	}
	if ok && config.Main != nil {
		// The machine's own user is root here, and only the agent knows how to be the container.
		through := inside.In(config.Main.Name)
		through.Env = options.Env
		return through
	}
	return options
}

// known is what an earlier controller said last of the pod's container, when it ran.
func known(pod *corev1.Pod) *inside.Resume {
	if len(pod.Status.ContainerStatuses) == 0 {
		return nil
	}
	container := pod.Status.ContainerStatuses[0]
	if container.State.Running == nil || container.Started == nil {
		return nil
	}
	return &inside.Resume{Started: *container.Started, Ready: container.Ready}
}

// startProber begins to probe the container that runs.
func (w *worker) startProber(pod *corev1.Pod, machine *clusterpb.Placed) {
	config := inside.ProberConfig{
		Client: w.p.Virtax, Machine: machine.GetId(), Container: &pod.Spec.Containers[0], Exec: execOptions(machine),
		Forked: w.comesWarm(pod, machine), Resume: w.resume, StartedAt: w.anew,
		OnChange: func(bool, bool, string) { w.wake() },
		OnSilent: w.wake,
		OnUnhealthy: func(_ inside.ProbeKind, message string) {
			w.event(corev1.EventTypeWarning, eventUnhealthy, "%s", message)
		},
		OnFailed: func(failed inside.Failed) {
			w.mu.Lock()
			w.failed = &failed
			w.mu.Unlock()
			w.wake()
		},
	}
	if len(pod.Status.ContainerStatuses) > 0 && w.anew.IsZero() {
		if running := pod.Status.ContainerStatuses[0].State.Running; running != nil {
			config.StartedAt = running.StartedAt.Time
		}
	}
	config.Probes = &w.probes                // sleep.go
	if w.resume != nil && !w.slumber.slept { // sleep.go; otherwise the pods start at times of their own, and so do their probes
		config.ControllerStarted = w.p.began
	}
	w.resume = nil

	prober := inside.NewProber(config)
	ctx, cancel := context.WithCancel(w.p.ctx)
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		prober.Run(ctx)
	}()
	w.prober, w.endProber = prober, func() { cancel(); <-ended }
}

// comesWarm says whether the container that runs came out of the memory of another one. Started again, it
// boots from its disk.
func (w *worker) comesWarm(pod *corev1.Pod, machine *clusterpb.Placed) bool {
	again := len(pod.Status.ContainerStatuses) > 0 && pod.Status.ContainerStatuses[0].RestartCount > 0
	return forks(machine) && !again && w.anew.IsZero()
}

// stopProber ends what is known of the run of the container. No callback of the prober comes after it.
func (w *worker) stopProber() {
	if w.prober != nil {
		w.endProber()
	}
	w.prober, w.endProber, w.started = nil, nil, nil
	w.mu.Lock()
	w.failed = nil
	w.mu.Unlock()
}

func (w *worker) failure() *inside.Failed {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.failed
}

// hook runs a hook of the container in the background, and wakes the worker when it has ended. It gives what
// ends it early.
func (w *worker) hook(
	pod *corev1.Pod, machine *clusterpb.Placed, handler *corev1.LifecycleHandler, atMost time.Duration, ended func(error),
) (cancel func()) {
	return w.hookOf(machine, &pod.Spec.Containers[0], handler, atMost, execOptions(machine), ended)
}

// hookOf is hook for a container whose commands run as options say.
func (w *worker) hookOf(
	machine *clusterpb.Placed, container *corev1.Container, handler *corev1.LifecycleHandler, atMost time.Duration,
	options inside.ExecOptions, ended func(error),
) (cancel func()) {
	ctx, cancel := context.WithTimeout(w.p.ctx, atMost)
	go func() {
		defer w.wake()
		defer cancel()
		ended(inside.Hook(ctx, w.p.Virtax, machine.GetId(), container, handler, options))
	}()
	return cancel
}

// postStart runs the container's postStart hook. As in the kubelet, the container has not started before
// that has ended, and a hook that fails has it killed. A controller that restarts meanwhile runs it again.
func (w *worker) postStart(pod *corev1.Pod, machine *clusterpb.Placed) (done bool, err error) {
	lifecycle := pod.Spec.Containers[0].Lifecycle
	if lifecycle == nil || lifecycle.PostStart == nil || w.resume != nil && w.resume.Started || w.comesWarm(pod, machine) {
		return true, nil
	}
	if w.started == nil {
		started := make(chan error, 1)
		w.started = started
		w.hook(pod, machine, lifecycle.PostStart, callTime, func(err error) { started <- err })
	}
	select {
	case err := <-w.started:
		w.started <- err // for the next look
		return true, err
	default:
		return false, nil
	}
}

// killed has the container stopped and, when the pod's policy says so, started again.
func (w *worker) killed(ctx context.Context, pod *corev1.Pod, machine *clusterpb.Placed, why string, grace *int64) (time.Duration, error) {
	if several(pod) || w.inPlace && pod.Spec.RestartPolicy != corev1.RestartPolicyNever {
		return w.killMain(pod, machine, why, grace) // the others are not to end with it, nor what is in memory
	}
	name := pod.Spec.Containers[0].Name
	if pod.Spec.RestartPolicy == corev1.RestartPolicyNever {
		w.event(corev1.EventTypeNormal, eventKilling, "Stopping container %s: %s", name, why)
	} else {
		w.event(corev1.EventTypeNormal, eventKilling, "Container %s will be restarted: %s", name, why)
	}
	if grace == nil {
		grace = pod.Spec.TerminationGracePeriodSeconds
	}
	return w.stops(ctx, pod, machine, why, graceOf(grace))
}

// stops has the machine stopped, to be started again when the pod's policy says so.
func (w *worker) stops(ctx context.Context, pod *corev1.Pod, machine *clusterpb.Placed, why string, grace time.Duration) (time.Duration, error) {
	w.log.Info("the container is stopped", "why", why)
	w.keepLog(ctx, machine, killLogTime) // without what it writes while it stops
	w.lastWords(ctx, machine)
	w.kill = &kill{why: why, grace: grace}
	return w.stop(ctx, pod, machine, grace)
}

func graceOf(seconds *int64) time.Duration {
	if seconds == nil {
		return defaultGrace
	}
	return max(0, time.Duration(*seconds)*time.Second)
}

// inSeconds is a grace as virtax takes it: in whole seconds, though the API does not say so. A part of one counts
// as all of it. The worker ends the stop no sooner than the pod may expect, and vxlet does on time.
func inSeconds(grace time.Duration) *uint64 {
	return proto.Uint64(uint64((grace + time.Second - 1) / time.Second))
}

// stop asks the machine to stop once the container's preStop hook has run, and forces it when its time is
// over. The hook counts against the grace.
//
// The provider keeps the time itself as well. The API does not say what unit the grace is in; a real cluster takes it
// as seconds (virtax 0.1.18).
func (w *worker) stop(ctx context.Context, pod *corev1.Pod, machine *clusterpb.Placed, grace time.Duration) (time.Duration, error) {
	now, h := time.Now(), &w.halt
	if h.since.IsZero() {
		h.since, h.release = now, w.release(pod, machine)
		runs := machine.GetPhase() == modelpb.Phase_PHASE_RUNNING && len(pod.Spec.Containers) > 0
		if grace > 0 && runs && several(pod) {
			h.hook, h.cancel = w.preStops(pod, machine, grace)
		} else if grace > 0 && runs && pod.Spec.Containers[0].Lifecycle != nil && pod.Spec.Containers[0].Lifecycle.PreStop != nil {
			ended := make(chan struct{})
			h.hook = ended
			h.cancel = w.hook(pod, machine, pod.Spec.Containers[0].Lifecycle.PreStop, grace, func(err error) {
				if err != nil {
					w.unhooked.Store(true)
					w.event(corev1.EventTypeWarning, eventPreStop, "PreStopHook failed: %v", err)
				}
				close(ended)
			})
		}
	}
	until := h.since.Add(grace)
	if h.hook != nil && grace > 0 {
		select {
		case <-h.hook:
			h.hook, h.least = nil, now.Add(leastGrace)
		default:
			if left := until.Sub(now); left > 0 {
				return left, nil
			}
			h.cancel() // the grace can be shorter by now than when the hook began
			h.hook, h.least = nil, now.Add(leastGrace)
		}
	}
	if grace > 0 && h.least.After(until) {
		until = h.least
	}
	if left := until.Sub(now); left > 0 {
		if !h.asked && h.release != nil {
			// The capture may take half of the grace. The rest is for the container to stop by itself.
			most := h.since.Add(grace / 2).Sub(now)
			select {
			case <-h.release:
			default:
				if most > 0 {
					return most, nil
				}
			}
		}
		if !h.asked && several(pod) && machine.GetPhase() == modelpb.Phase_PHASE_RUNNING {
			// The machine ends with its own command, and the others are to end in their order.
			if h.ended == nil {
				h.ended = w.end(machine, left)
			}
			select {
			case <-h.ended:
				left = min(left, partingGrace)
			default:
				return left, nil
			}
		}
		if !h.asked {
			if w.unhooked.Load() || w.silent {
				// The worker may be dead, and that news on its way. virtax would take the stop for done.
				if dead, err := w.onDead(ctx); dead || err != nil {
					return idle, err
				}
			}
			_, err := w.p.Virtax.Machine.Stop(ctx, &machinepb.StopRequest{
				Machine: machine.GetId(), Grace: inSeconds(left),
			})
			if err != nil && !client.Is(err, "no-such-machine") {
				return 0, fmt.Errorf("stop the machine: %w", err)
			}
			h.asked = true
			chaos.At("delete.after-stop")
		}
		return left, nil // an event comes when it has stopped
	}
	if left := h.forced.Add(forceAgain).Sub(now); left > 0 {
		return left, nil
	}
	_, err := w.p.Virtax.Machine.Stop(ctx, &machinepb.StopRequest{Machine: machine.GetId(), Force: proto.Bool(true)})
	if err != nil && !client.Is(err, "no-such-machine") {
		return 0, fmt.Errorf("force the machine to stop: %w", err)
	}
	h.forced = now
	chaos.At("delete.after-stop")
	return forceAgain, nil
}

// startsAgain says whether a container that has ended is started again. The cluster does so itself when the
// command ends. This is for a machine that was stopped, by vxlet for a probe that failed or by somebody else.
func startsAgain(pod *corev1.Pod, machine *clusterpb.Placed, killed bool) bool {
	switch pod.Spec.RestartPolicy {
	case corev1.RestartPolicyNever:
		return false
	case corev1.RestartPolicyOnFailure:
		how, exited := machine.GetEnded().(*clusterpb.Placed_Code)
		return killed || !exited || how.Code != 0
	}
	return true // an empty policy means Always
}

// startAgain starts the machine of a container that has ended, when its wait is over.
func (w *worker) startAgain(ctx context.Context, pod *corev1.Pod, machine *clusterpb.Placed, seen *sight) (time.Duration, error) {
	now := time.Now()
	if w.ended.IsZero() {
		w.ended = now
		w.crashWait = w.crashes.next(now, w.p.crashFirst, w.p.crashMost)
		if w.crashWait > 0 {
			w.event(corev1.EventTypeWarning, eventBackOff, "Back-off restarting failed container %s in pod %s_%s(%s)",
				pod.Spec.Containers[0].Name, pod.Name, pod.Namespace, pod.UID)
		}
	}
	seen.again, seen.waiting = true, &Waiting{Reason: reasonCreating, Message: "the container is started again"}
	if left := w.ended.Add(w.crashWait).Sub(now); left > 0 {
		seen.waiting = &Waiting{Reason: reasonCrashLoop, Message: fmt.Sprintf("back-off %s restarting failed container=%s pod=%s_%s(%s)",
			w.crashWait, pod.Spec.Containers[0].Name, pod.Name, pod.Namespace, pod.UID)}
		w.tell(*seen)
		return left, nil
	}
	w.tell(*seen)
	if _, err := w.p.Virtax.Machine.Start(ctx, &machinepb.StartRequest{Machine: machine.GetId()}); err != nil {
		return 0, fmt.Errorf("start the machine again: %w", err)
	}
	// Should the cluster call this start off, the next try waits its turn.
	w.startedAgain(machine)
	return idle, nil // an event comes when it runs
}

// ailing sees to a container whose liveness or startup probe has failed. It says so when there is none to
// see to, and the probes go on.
//
// unanswered is what became of a call to the agent that was made after it: an error, or nil.
func (w *worker) ailing(
	ctx context.Context, pod *corev1.Pod, machine *clusterpb.Placed, unanswered error,
) (handled bool, after time.Duration, err error) {
	failed := w.failure()
	if failed == nil {
		return false, 0, nil
	}
	if failed.Err != nil {
		// Nobody in the machine answered in time. Either it hangs, or the way to it did for a while.
		if unanswered != nil && !client.Is(unanswered, client.CodeTimedOut) {
			return false, 0, nil // the cluster knows of something else, and serve says it
		}
		if unanswered == nil {
			started, ready, _ := w.prober.Result()
			postStart := w.started // it has run, and does not run twice
			w.log.Info("the agent answers again, and the container is probed anew", "probe", failed.Probe)
			w.stopProber()
			w.started = postStart
			w.resume = &inside.Resume{Started: started, Ready: ready}
			return false, 0, nil
		}
	}
	after, err = w.killed(ctx, pod, machine, failed.Message, failed.GracePeriodSeconds)
	return true, after, err
}
