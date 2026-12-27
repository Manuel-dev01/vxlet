package provider

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/internal/inside"
	"github.com/Manuel-dev01/vxlet/internal/mapping"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

const (
	// followTime is how long a call to AwaitRun may take, which the agent answers after 30 s at the latest, and
	// followAgain is the wait after one that failed.
	followTime, followAgain = 45 * time.Second, 2 * time.Second
	// partingGrace is what a machine gets to stop whose container has ended already.
	partingGrace = 5 * time.Second
	// arrivePoll is how often it is looked whether Kubernetes knows how the container ended.
	arrivePoll = 250 * time.Millisecond
)

// runs is what the agent says of the container's main command.
type runs struct {
	last []*agentv1.Run // the newest at the end; empty when nothing is known
	// before is how many there were in this boot before those in last.
	before int
	// held says that the last one is not followed by another, and that the machine waits to be stopped.
	held bool
}

func runsOf(status *agentv1.PodStatus) runs {
	last := status.GetRuns()
	return runs{last: last, before: max(0, int(status.GetMainRestarts())+1-len(last)), held: status.GetMainHeld()}
}

// now is the last run, or nil.
func (r runs) now() *agentv1.Run {
	if len(r.last) == 0 {
		return nil
	}
	return r.last[len(r.last)-1]
}

// second is a time as exact as Kubernetes keeps it. Init waits a second or longer before it starts a command
// again, so two runs never have the same.
func second(unixMs int64) metav1.Time { return metav1.Unix(unixMs/1000, 0) }

// since is how often the command was started again after a moment. The first run of a boot is none of these: it
// comes with the start of the machine. counted is how many restarts were told of before that moment.
func (r runs) since(moment metav1.Time, counted int32) (again int32) {
	for i, run := range r.last {
		if at := second(run.StartedUnixMs); r.before+i > 0 && moment.Before(&at) {
			again++
		}
	}
	if again > 0 && int(again) == len(r.last) {
		// There were more than are told of. The older ones were counted already, but for those that are missing in
		// counted. It can hold those of an earlier boot too, and then this is too low.
		again = max(again, int32(r.before+len(r.last)-1)-counted)
	}
	return again
}

// ended is the newest run that has ended, of those before the run at end, unless it ended before a moment.
func (r runs) ended(end int, moment metav1.Time) *agentv1.Run {
	for i := end - 1; i >= 0; i-- {
		if run := r.last[i]; run.EndedUnixMs != 0 {
			if at := second(run.EndedUnixMs); at.Before(&moment) {
				return nil
			}
			return run
		}
	}
	return nil
}

// quote gives each run that failed without a last word the end of its log for one, when the pod asks for that.
func (w *worker) quote(ctx context.Context, pod *corev1.Pod, machine *clusterpb.Placed, last []*agentv1.Run) {
	if len(pod.Spec.Containers) > 0 {
		w.quoted = w.quoteOf(ctx, &pod.Spec.Containers[0], w.p.streams, machine, last, w.quoted)
	}
}

// quoteOf is quote for one container, whose log streams gives. It knows the ends of logs that were read before, and
// gives those that it has now.
func (w *worker) quoteOf(
	ctx context.Context, container *corev1.Container, streams *inside.Streams, machine *clusterpb.Placed, last []*agentv1.Run, before map[int64]string,
) map[int64]string {
	if container.TerminationMessagePolicy != corev1.TerminationMessageFallbackToLogsOnError {
		return nil
	}
	quoted := map[int64]string{} // of these runs alone, so that it does not grow
	for i, run := range last {
		if run.EndedUnixMs == 0 || run.ExitCode == 0 || run.Message != "" {
			continue
		}
		text, known := before[run.StartedUnixMs]
		if !known {
			var err error
			text, err = streams.LastLines(ctx, machine.GetId(), len(last)-1-i, time.UnixMilli(run.StartedUnixMs), time.UnixMilli(run.EndedUnixMs))
			if err != nil {
				w.log.Warn("the end of the container's log could not be read", "error", err)
				continue // the next look tries again
			}
		}
		quoted[run.StartedUnixMs], run.Message = text, text
	}
	return quoted
}

// terminated is what Kubernetes says of a run that has ended.
func terminated(run *agentv1.Run, id string) *corev1.ContainerStateTerminated {
	end := &corev1.ContainerStateTerminated{
		ExitCode: run.ExitCode, Signal: run.Signal, Reason: "Completed", Message: run.Message,
		StartedAt: second(run.StartedUnixMs), FinishedAt: second(run.EndedUnixMs), ContainerID: id,
	}
	switch {
	case run.OomKilled && run.ExitCode != 0:
		end.Reason = "OOMKilled"
	case run.ExitCode != 0:
		end.Reason = "Error"
	}
	return end
}

// reckon puts what is known of the main command into the container's status: how often it was started again, how
// the run before ended, and since when this one runs. It says whether the command runs now. before is the status
// as last told.
//
// It works from the times in the status alone, so a controller that was away meanwhile comes to the same.
func (r runs) reckon(container *corev1.ContainerStatus, before corev1.ContainerStatus, podStarted metav1.Time, forked bool) (runsNow bool) {
	now := r.now()
	since, seen := podStarted, true
	switch {
	case !forked && before.RestartCount == 0 && before.LastTerminationState.Terminated == nil:
		// Nothing was told of any run but the first, also when that was told to run before the agent could say more.
	case before.State.Running != nil:
		since = before.State.Running.StartedAt
	case before.LastTerminationState.Terminated != nil:
		since = before.LastTerminationState.Terminated.FinishedAt
	default:
		seen = !forked // what a fork's memory knows of happened to the pod it was forked from
	}
	if !seen {
		return now.EndedUnixMs == 0
	}
	again := r.since(since, before.RestartCount)
	container.RestartCount += again
	end := len(r.last)
	if now.EndedUnixMs != 0 && r.held {
		end-- // that one is the container's state, and not its last one
	}
	if last := r.ended(end, since); last != nil {
		container.LastTerminationState.Terminated = terminated(last, container.ContainerID)
	}
	if at := second(now.StartedUnixMs); since.Before(&at) {
		container.State.Running = &corev1.ContainerStateRunning{StartedAt: at}
	}
	return now.EndedUnixMs == 0
}

// follower waits in the background for the main command to end or to start again, and wakes the worker then.
type follower struct {
	started, ended int64  // the run it began with, or
	digest         string // the runs of a pod with several containers
	stop           context.CancelFunc
}

// await has the worker woken when the run that it knows of is over. In a pod with several containers digest tells
// their runs apart.
func (w *worker) await(agent agentv1.AgentClient, run *agentv1.Run, digest string) {
	started, ended := run.GetStartedUnixMs(), run.GetEndedUnixMs()
	if pod := w.pod(); !several(pod) && len(pod.Spec.EphemeralContainers) == 0 {
		digest = ""
	}
	if f := w.follower; f != nil {
		if f.started == started && f.ended == ended && f.digest == digest {
			return
		}
		f.stop()
	}
	ctx, stop := context.WithCancel(w.p.ctx)
	w.follower = &follower{started, ended, digest, stop}
	go func() {
		for ctx.Err() == nil {
			call, cancel := context.WithTimeout(ctx, followTime)
			answer, err := agent.AwaitRun(call, &agentv1.AwaitRunRequest{StartedUnixMs: started, EndedUnixMs: ended, RunsDigest: digest})
			cancel()
			switch {
			case answer.GetChanged():
				w.wake()
				return
			case client.IsClass(err, client.Missing), client.Is(err, client.CodeNotInAPI):
				return // the machine is gone, or it has an agent that does not know
			case err != nil:
				select {
				case <-ctx.Done():
				case <-time.After(followAgain):
				}
			}
		}
	}()
}

func (w *worker) unawait() {
	if w.follower != nil {
		w.follower.stop()
		w.follower = nil
	}
}

// rebooted says whether the machine booted anew after the last controller had seen the container started. By then it
// knew when the command had begun, so a later first run is one of another boot.
func (r runs) rebooted(container corev1.ContainerStatus) bool {
	running := container.State.Running
	if running == nil || container.Started == nil || !*container.Started || len(r.last) == 0 || r.before > 0 {
		return false
	}
	first := second(r.last[0].StartedUnixMs)
	return running.StartedAt.Before(&first)
}

// partingTime is how long the agent of a machine that is to stop may take to say how the command does.
const partingTime = time.Second

// lastWords asks for the runs of a container that is being stopped, since a machine that has stopped says nothing.
// The shim holds the machine for a moment after the end of a command that is not started again.
func (w *worker) lastWords(ctx context.Context, machine *clusterpb.Placed) {
	if w.silent || machine.GetPhase() != modelpb.Phase_PHASE_RUNNING {
		return
	}
	agent := agentv1.NewAgentClient(w.p.Virtax.GuestConn(machine.GetId(), agentv1.ServiceName))
	call, cancel := context.WithTimeout(ctx, partingTime)
	defer cancel()
	status, err := agent.Status(call, &agentv1.StatusRequest{})
	if err != nil {
		w.silent = true // the stop is not to wait for it again
		return
	}
	if !status.GetReidentified() {
		return // what its memory has is of another pod
	}
	if runs := runsOf(status); runs.now() != nil {
		w.quote(call, w.pod(), machine, runs.last)
		w.farewell = runs
	}
	if pod := w.pod(); several(pod) {
		w.several.farewell = map[string]besideSight{}
		for _, container := range mapping.Besides(pod) {
			w.several.farewell[container.Name] = w.heard(call, container, machine, status)
		}
	}
	if last := w.farewell.now(); last != nil && last.EndedUnixMs == 0 {
		w.await(agent, last, status.GetRunsDigest())
	}
}

// finish stops the machine of a container that has ended for good, once Kubernetes knows how
// it did. Until then only the machine can say so.
func (w *worker) finish(ctx context.Context, machine *clusterpb.Placed) (time.Duration, error) {
	stopped := modelpb.Phase_PHASE_STOPPED
	if machine == nil || machine.GetPhase() == stopped && machine.GetWanted() == stopped {
		return idle, nil
	}
	if pod := w.inKubernetes(); pod == nil || !ended(pod) {
		return arrivePoll, nil
	}
	now, h := time.Now(), &w.halt
	if h.since.IsZero() {
		if w.logTries.IsZero() {
			w.logTries = now
		}
		if !w.keepLog(ctx, machine, keepLogTime) && now.Sub(w.logTries) < keepLogTime {
			return followAgain / 2, nil
		}
		h.since, now = time.Now(), time.Now()
	}
	request := &machinepb.StopRequest{Machine: machine.GetId(), Grace: inSeconds(partingGrace)}
	after := partingGrace + forceAgain
	if now.Sub(h.since) >= after {
		request = &machinepb.StopRequest{Machine: machine.GetId(), Force: proto.Bool(true)}
	} else if h.asked {
		return h.since.Add(after).Sub(now), nil // an event comes when it has stopped
	}
	if _, err := w.p.Virtax.Machine.Stop(ctx, request); err != nil && !client.Is(err, "no-such-machine") {
		return 0, fmt.Errorf("stop the machine of a container that has ended: %w", err)
	}
	h.asked = true
	return after, nil
}
