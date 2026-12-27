package provider

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	sleeping "github.com/Manuel-dev01/vxlet/internal/idle"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// Reasons that a container waits or has ended, where Kubernetes has a word of its own the kubelet's.
const (
	reasonCreating     = "ContainerCreating"
	reasonCreateFailed = "CreateContainerError"
	reasonLost         = "MachineLost"
	reasonStopped      = "MachineStopped"
	reasonRemoved      = "PodRemoved"
	reasonExpired      = "DeadlineExceeded"

	expiredMessage = "Pod was active on the node longer than the specified deadline"
)

// conditions are those of a status that vxlet sets, or else those of others, such as readiness gates.
func conditions(status corev1.PodStatus, ours bool) []corev1.PodCondition {
	var found []corev1.PodCondition
	for _, c := range status.Conditions {
		switch c.Type {
		case corev1.PodScheduled, corev1.PodReadyToStartContainers, corev1.PodInitialized, corev1.ContainersReady, corev1.PodReady,
			corev1.PodResizePending, corev1.PodResizeInProgress, // resize.go
			sleeping.Hibernated, // sleep.go
			Primed:              // prime.go
			if ours {
				found = append(found, c)
			}
		default:
			if !ours {
				found = append(found, c)
			}
		}
	}
	return found
}

// sameStatus says whether two statuses are the same in what vxlet sets.
func sameStatus(a, b corev1.PodStatus) bool {
	own := func(s corev1.PodStatus) corev1.PodStatus {
		is := corev1.PodStatus{Phase: s.Phase, Reason: s.Reason, Message: s.Message, HostIP: s.HostIP, PodIP: s.PodIP, StartTime: s.StartTime}
		for _, c := range conditions(s, true) {
			is.Conditions = append(is.Conditions, corev1.PodCondition{Type: c.Type, Status: c.Status, Reason: c.Reason, Message: c.Message})
		}
		slices.SortFunc(is.Conditions, func(a, b corev1.PodCondition) int { return cmp.Compare(a.Type, b.Type) })
		for _, c := range slices.Concat(s.InitContainerStatuses, s.ContainerStatuses, s.EphemeralContainerStatuses) {
			is.ContainerStatuses = append(is.ContainerStatuses, corev1.ContainerStatus{
				Name: c.Name, State: c.State, LastTerminationState: c.LastTerminationState, Ready: c.Ready, RestartCount: c.RestartCount,
				Image: c.Image, ImageID: c.ImageID, ContainerID: c.ContainerID, Started: c.Started,
			})
		}
		return is
	}
	return equality.Semantic.DeepEqual(own(a), own(b)) && sameResources(a, b)
}

// containerScheme is in front of the machine's id in a container's id.
const containerScheme = "virtax://"

// Waiting is an error that says what a container waits for. Reason and Message go into its status.
type Waiting struct{ Reason, Message string }

func (w *Waiting) Error() string { return w.Reason + ": " + w.Message }

// sight is what there is to say of a pod.
type sight struct {
	// machine is nil while there is none.
	machine *clusterpb.Placed
	// image is what the container's image is, by digest, when it was fetched just now.
	image string
	// images is the same for the containers besides the main one.
	images map[string]string
	// waiting is why there is none yet, or why it does not start, and waitingOf the container that it is about;
	// empty for all.
	waiting   *Waiting
	waitingOf string
	// gone says that there is no machine any more. machine is then as last seen, when it was seen.
	gone, removing bool
	// again says that the container has ended and will be started again, and why is why it was killed.
	again bool
	why   string
	// expired says that the pod ran for longer than its activeDeadlineSeconds.
	expired bool
	// rejected is why the pod will never have a machine, for which it fails. A kubelet has such pods fail too.
	rejected *Waiting

	started, ready bool
	message        string // why it is not ready
	// unstarted says that nothing is known yet of a run of the main command, in a machine that has an agent.
	unstarted bool
	// runs is what the agent says of the main command, and forked that the machine came out of another pod's.
	runs   runs
	forked bool
	// beside is the same for the containers besides the main one; nil when nothing is known of them.
	beside map[string]besideSight
	// ephemeral is the same for the ephemeral ones, and ephemerals what the agent does not know of them.
	ephemeral  map[string]besideSight
	ephemerals ephemeralSight
	// restarts is how often the container was started again since the last sight, other than after one that
	// said again.
	restarts int32
	// sizing is nil when nothing is known of the pod's size.
	sizing *sizing
	// asleep says that the pod is asleep, or not ready again since (sleep.go).
	asleep bool
	// primed is the condition Primed, and nil when there is nothing new to say of it (prime.go).
	primed *corev1.PodCondition
}

// ended says how the main command ended, or nil when it has not.
func (s sight) ended() *corev1.ContainerStateTerminated {
	m := s.machine
	if m == nil && s.removing {
		return &corev1.ContainerStateTerminated{Reason: reasonRemoved, Message: "the pod was deleted before it ran"}
	}
	if m == nil && s.gone {
		return &corev1.ContainerStateTerminated{ExitCode: 137, Reason: reasonLost, Message: "the machine is not there any more"}
	}
	if m == nil || !s.gone && (m.GetPhase() != modelpb.Phase_PHASE_STOPPED || m.GetWanted() != modelpb.Phase_PHASE_STOPPED) {
		return nil
	}
	end := &corev1.ContainerStateTerminated{ContainerID: containerScheme + m.GetId()}
	switch how := m.GetEnded().(type) {
	case *clusterpb.Placed_Code:
		end.ExitCode, end.Reason = how.Code, "Completed"
		if how.Code != 0 {
			end.Reason = "Error"
		}
	case *clusterpb.Placed_Signal:
		end.Signal, end.Reason = signalNumber(how.Signal), "Error"
		end.ExitCode, end.Message = 128+end.Signal, "ended by the signal "+how.Signal
	default:
		if s.waiting != nil && !s.again {
			return nil // it never ran
		}
		end.ExitCode, end.Reason, end.Message = 137, reasonStopped, "the machine was stopped"
		if s.removing || s.why != "" {
			end.Reason = "Error"
		}
	}
	if s.why != "" {
		end.Message = s.why
	}
	return end
}

// podStatus is the pod's status by what is seen. What only time tells, such as since when a condition
// holds, comes from the status before.
func podStatus(pod *corev1.Pod, hostIP string, now metav1.Time, seen sight) corev1.PodStatus {
	seen.waiting = cmp.Or(seen.waiting, seen.rejected) // or kubectl get pods would say that the containers are being made
	status := *pod.Status.DeepCopy()                   // the API server's own fields, such as the QoS class, stay
	status.ObservedGeneration = pod.Generation
	spec := &pod.Spec.Containers[0]
	var before corev1.ContainerStatus
	if len(status.ContainerStatuses) > 0 {
		before = status.ContainerStatuses[0]
	}
	if status.StartTime == nil {
		status.StartTime = &now
	}
	status.Reason, status.Message = "", ""
	status.HostIP, status.HostIPs = hostIP, []corev1.HostIP{{IP: hostIP}}

	container := corev1.ContainerStatus{
		Name: spec.Name, Image: spec.Image, ImageID: cmp.Or(seen.image, before.ImageID), ContainerID: before.ContainerID,
		RestartCount: before.RestartCount, LastTerminationState: before.LastTerminationState,
	}
	if m := seen.machine; m != nil {
		container.ContainerID = containerScheme + m.GetId()
		if address := addressOf(m); address != "" {
			status.PodIP, status.PodIPs = address, []corev1.PodIP{{IP: address}}
		}
	}

	ran := before.State.Running != nil
	end := seen.ended()
	rests := false // the command has ended, and is started again after a wait
	up := seen.machine != nil && !seen.gone && seen.machine.GetPhase() != modelpb.Phase_PHASE_STOPPED
	if last := seen.runs.now(); last != nil {
		switch runs := up && seen.runs.reckon(&container, before, *status.StartTime, seen.forked); {
		case runs:
		case !up: // these are from before it was stopped
			if end != nil && last.EndedUnixMs != 0 {
				end = terminated(last, container.ContainerID)
				if seen.why != "" {
					end.Message = seen.why
				}
			}
		case seen.runs.held:
			end = terminated(last, container.ContainerID)
		default:
			rests = true
			container.LastTerminationState.Terminated = terminated(last, container.ContainerID)
		}
	} else if waiting := before.State.Waiting; up && waiting != nil && waiting.Reason == reasonCrashLoop {
		rests = true // as far as is known: nothing says that it was started again
	}
	running := container.State.Running
	container.State.Running = nil
	// As with the kubelet, a pod only counts as running once its command has started. This is for the first start.
	starts := up && seen.unstarted && !several(pod) && !ran && before.State.Terminated == nil &&
		before.LastTerminationState.Terminated == nil && (status.Phase == "" || status.Phase == corev1.PodPending)
	// timed fills in what only the time of the look tells.
	timed := func(end *corev1.ContainerStateTerminated) {
		if !end.FinishedAt.IsZero() {
			return
		}
		end.StartedAt, end.FinishedAt = *status.StartTime, now
		if ran {
			end.StartedAt = before.State.Running.StartedAt
		}
	}
	if end != nil && seen.again {
		if ran || container.LastTerminationState.Terminated == nil { // or else it was told already
			timed(end)
			container.LastTerminationState.Terminated = end
		}
		end = nil
	}
	switch {
	case end != nil:
		if done := before.State.Terminated; done != nil {
			end = done // it was told already
		} else {
			timed(end)
			container.RestartCount += seen.restarts
		}
		container.State.Terminated, container.Started = end, new(bool)
		status.Phase = corev1.PodFailed
		if end.ExitCode == 0 && end.Reason == "Completed" {
			status.Phase = corev1.PodSucceeded
		} else if end.Reason != "Error" {
			status.Reason, status.Message = end.Reason, end.Message
		}
	case rests:
		container.RestartCount += seen.restarts
		container.State.Waiting = &corev1.ContainerStateWaiting{Reason: reasonCrashLoop, Message: "the command has ended, and is started again after a wait"}
		container.Started = new(bool)
		status.Phase = corev1.PodRunning
	case up && !starts:
		container.RestartCount += seen.restarts
		if !ran && before.LastTerminationState.Terminated != nil && container.RestartCount == before.RestartCount {
			container.RestartCount++ // the machine was started again
		}
		switch {
		case running != nil:
		case ran && seen.restarts == 0:
			running = before.State.Running
		default:
			running = &corev1.ContainerStateRunning{StartedAt: now}
		}
		container.State.Running = running
		container.Started = &seen.started
		container.Ready = seen.ready
		status.Phase = corev1.PodRunning
	default:
		waiting := &corev1.ContainerStateWaiting{Reason: reasonCreating}
		if seen.waiting != nil {
			waiting.Reason, waiting.Message = seen.waiting.Reason, seen.waiting.Message
		} else if why := seen.machine.GetWaiting(); why != "" {
			waiting.Message = why
		} else if starts {
			waiting.Message = seen.message
		}
		container.State.Waiting = waiting
		if status.Phase == "" {
			status.Phase = corev1.PodPending
		}
	}
	status.ContainerStatuses = []corev1.ContainerStatus{container}
	unready, uninitialized := []string{spec.Name}, []string(nil)
	if several(pod) {
		unready, uninitialized = severalStatus(pod, &status, before, now, up, seen)
		container = status.ContainerStatuses[0]
		container.Ready = len(unready) == 0
	}
	status.EphemeralContainerStatuses = ephemeralStatuses(pod, now, up, seen)
	if seen.expired {
		status.Phase, status.Reason, status.Message = corev1.PodFailed, reasonExpired, seen.why
	}
	if why := seen.rejected; why != nil {
		status.Phase, status.Reason, status.Message = corev1.PodFailed, why.Reason, "Pod was rejected: "+why.Message
	}

	set := func(kind corev1.PodConditionType, is bool, reason, message string) {
		want := corev1.PodCondition{Type: kind, Status: corev1.ConditionFalse, Reason: reason, Message: message,
			ObservedGeneration: pod.Generation, LastTransitionTime: now}
		if is {
			want.Status, want.Reason, want.Message = corev1.ConditionTrue, "", ""
		}
		i := slices.IndexFunc(status.Conditions, func(c corev1.PodCondition) bool { return c.Type == kind })
		if i < 0 {
			status.Conditions = append(status.Conditions, want)
			return
		}
		if old := status.Conditions[i]; old.Status == want.Status {
			want.LastTransitionTime = old.LastTransitionTime
		}
		status.Conditions[i] = want
	}
	reason, message := "ContainersNotReady", fmt.Sprintf("containers with unready status: %s", unready)
	if seen.message != "" {
		message += ": " + seen.message
	}
	if status.Phase == corev1.PodSucceeded {
		reason, message = "PodCompleted", ""
	}
	set(corev1.PodScheduled, true, "", "")
	set(corev1.PodReadyToStartContainers, container.State.Running != nil || (several(pod) || starts) && up, "", "")
	set(corev1.PodInitialized, len(uninitialized) == 0, "ContainersNotInitialized", fmt.Sprintf("containers with incomplete status: %s", uninitialized))
	set(corev1.ContainersReady, container.Ready, reason, message)

	ready := container.Ready
	for _, gate := range pod.Spec.ReadinessGates {
		i := slices.IndexFunc(status.Conditions, func(c corev1.PodCondition) bool { return c.Type == gate.ConditionType })
		if ready && (i < 0 || status.Conditions[i].Status != corev1.ConditionTrue) {
			ready, reason, message = false, "ReadinessGatesNotReady", fmt.Sprintf("the readiness gate %q is not true", gate.ConditionType)
		}
	}
	set(corev1.PodReady, ready, reason, message)
	seen.sizing.tell(pod, &pod.Status, &status, now)
	if seen.asleep || sleeping.Asleep(pod) { // sleep.go
		set(sleeping.Hibernated, seen.asleep, "Awake", "")
	}
	if seen.primed != nil {
		tellPrimed(&status, *seen.primed, pod.Generation, now)
	}
	return status
}

// addressOf is the address of a machine's net.
func addressOf(machine *clusterpb.Placed) string {
	for _, device := range machine.GetShape().GetDevices() {
		if net := device.GetNet(); net != nil {
			return net.GetAddress()
		}
	}
	return ""
}

// signalNumber is the number Linux has for a signal, and 0 for one it does not name so. Whether virtax says
// KILL or SIGKILL is unverified.
func signalNumber(name string) int32 {
	return map[string]int32{"HUP": 1, "INT": 2, "QUIT": 3, "ILL": 4, "TRAP": 5, "ABRT": 6, "BUS": 7, "FPE": 8, "KILL": 9,
		"USR1": 10, "SEGV": 11, "USR2": 12, "PIPE": 13, "ALRM": 14, "TERM": 15}[strings.TrimPrefix(strings.ToUpper(name), "SIG")]
}
