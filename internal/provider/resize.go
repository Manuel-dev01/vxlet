package provider

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	sleeping "github.com/Manuel-dev01/vxlet/internal/idle"
	"github.com/Manuel-dev01/vxlet/internal/mapping"
	"github.com/Manuel-dev01/vxlet/internal/state"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// The resources of a pod can change while it runs. Its machine then grows, without a restart. It never gets smaller:
// the cluster would accept that, but the guest keeps the size it had.

const (
	// resizedInputs is in the place of the inputs' hash of a machine whose pod has other resources than its template.
	// No other replica is to start from its memory, and what the pod would get now says nothing of the others.
	resizedInputs = "resized"
	// phaseWait is the wait after the cluster said that the machine is busy.
	phaseWait = 2 * time.Second
	// growTime is how long a guest may take to see the memory that its machine was given, before the pod's status
	// calls it an error, and growPoll is how often it is looked at until then.
	growTime, growPoll = 30 * time.Second, 500 * time.Millisecond
)

// resources are what each container of a pod asks for, by its name, and under "" what the pod does as a whole.
type resources map[string]corev1.ResourceRequirements

func resourcesOf(pod *corev1.Pod) resources {
	all := resources{}
	add := func(name string, one corev1.ResourceRequirements) {
		all[name] = corev1.ResourceRequirements{Limits: one.Limits.DeepCopy(), Requests: one.Requests.DeepCopy()}
	}
	for _, container := range slices.Concat(pod.Spec.InitContainers, pod.Spec.Containers) {
		add(container.Name, container.Resources)
	}
	if pod.Spec.Resources != nil {
		add("", *pod.Spec.Resources)
	}
	return all
}

// toldResources are those that the pod's status has. They are the pod's own when it has none, as of an earlier vxlet:
// Kubernetes lets nobody change them then.
func toldResources(pod *corev1.Pod) resources {
	all := resourcesOf(pod)
	if len(pod.Status.ContainerStatuses) == 0 || pod.Status.ContainerStatuses[0].Resources == nil {
		return all
	}
	for name := range all {
		if name == "" {
			if pod.Status.Resources != nil {
				all[name] = *pod.Status.Resources.DeepCopy()
			}
		} else if one := statusOf(&pod.Status, name); one != nil && one.Resources != nil {
			all[name] = *one.Resources.DeepCopy()
		}
	}
	return all
}

func (r resources) equal(other resources) bool { return equality.Semantic.DeepEqual(r, other) }

// in is the pod with these resources.
func (r resources) in(pod *corev1.Pod) *corev1.Pod {
	pod = pod.DeepCopy()
	for _, containers := range [][]corev1.Container{pod.Spec.InitContainers, pod.Spec.Containers} {
		for i := range containers {
			containers[i].Resources = r[containers[i].Name]
		}
	}
	if whole, there := r[""]; there {
		pod.Spec.Resources = &whole
	}
	return pod
}

// sizing is what a worker knows of the size of its pod. The pod's status has what a later controller needs of it.
type sizing struct {
	// given is what the pod's machine is large enough for, and seen the same once the guest knows of it too. Both are
	// nil while nothing is known.
	given, seen resources
	// pending is why the pod does not get what it asks for, and growing what there is to say while the guest does not
	// see all of it yet; nil when there is nothing.
	pending, growing *Waiting

	refused resources // what the cluster would never give, so that it is not asked again
	waits   resources // what it cannot give now,
	lacks   *Waiting  // why,
	again   time.Time // and when to ask again
	since   time.Time // when the machine was given more memory,
	had     uint64    // what the guest had before, or 0 when that is not known,
	more    uint64    // and how much it was
	// release is closed once no capture needs the machine as it was made; nil when nobody waits for that.
	release chan struct{}
}

// resize has the pod's machine follow the pod's resources, and says when to look again.
func (w *worker) resize(ctx context.Context, pod *corev1.Pod, machine *clusterpb.Placed) (time.Duration, error) {
	s, after := &w.sizing, idle
	if s.given == nil {
		s.given = toldResources(pod)
		s.seen = s.given
	}
	var err error
	var marked bool
	if asked := resourcesOf(pod); asked.equal(s.given) {
		s.pending, s.refused = nil, nil
		w.unmark(machine)
	} else if marked, err = w.mark(ctx, pod, machine); marked && !asked.equal(s.refused) {
		s.refused = nil
		after, err = w.grow(ctx, pod, machine, asked)
	}
	if s.growing == nil {
		s.seen = s.given
		return after, err
	}
	return min(after, w.grown(ctx, machine)), err
}

// mark notes on a machine that its pod is no longer like the others of its ReplicaSet. A capture that is under way comes
// to its end first: the others are to have the size of the template, and it writes to the machine's labels too.
func (w *worker) mark(ctx context.Context, pod *corev1.Pod, machine *clusterpb.Placed) (done bool, err error) {
	s := &w.sizing
	if hash := machine.GetLabels()[state.LabelInputsHash]; hash == "" || hash == resizedInputs && s.release == nil {
		return true, nil
	}
	if s.release == nil {
		s.release = w.release(pod, machine)
	}
	if s.release != nil {
		select {
		case <-s.release:
		default: // the worker is woken then
			s.pending = &Waiting{Reason: corev1.PodReasonDeferred, Message: "the pod may be being captured, for others to start from its memory"}
			return false, nil
		}
	}
	now, err := w.p.Virtax.Machine.Get(ctx, &machinepb.GetRequest{Machine: machine.GetId()})
	if err != nil {
		return false, fmt.Errorf("look at the machine before it is resized: %w", err)
	}
	labels := state.Labels(now.GetLabels()).With(state.LabelInputsHash, resizedInputs)
	_, err = w.p.Virtax.Machine.Update(ctx, &machinepb.UpdateRequest{Machine: machine.GetId(), Described: &modelpb.Described{Labels: &modelpb.Labels{Labels: labels}}})
	if err != nil {
		return false, fmt.Errorf("mark the machine before it is resized: %w", err)
	}
	machine.Labels = labels // the rest of this step goes by it too
	if w.p.Forks != nil {
		w.p.Forks.Resized(pod, machine.GetId())
	}
	s.release = nil
	return true, nil
}

// unmark is for a pod that is to stay as it is after all, before its machine was marked. It may be captured again.
func (w *worker) unmark(machine *clusterpb.Placed) {
	select {
	case <-w.sizing.release:
		w.stays(machine)
		w.sizing.release = nil
	default: // there is none, or the worker is woken once it is over
	}
}

// grow asks for a larger machine when the pod needs one.
func (w *worker) grow(ctx context.Context, pod *corev1.Pod, machine *clusterpb.Placed, asked resources) (time.Duration, error) {
	s := &w.sizing
	never := func(format string, args ...any) (time.Duration, error) {
		s.pending, s.refused = &Waiting{Reason: corev1.PodReasonInfeasible, Message: fmt.Sprintf(format, args...)}, asked
		w.log.Info("the pod is not resized", "why", s.pending.Message)
		return idle, nil
	}
	later := func(wait time.Duration, why string) (time.Duration, error) {
		s.lacks, s.waits, s.again = &Waiting{Reason: corev1.PodReasonDeferred, Message: why}, asked, time.Now().Add(wait)
		s.pending = s.lacks
		return wait, nil
	}
	for _, container := range mapping.Besides(pod) {
		if !equality.Semantic.DeepEqual(asked[container.Name].Limits, s.given[container.Name].Limits) {
			return never("the limits of the container %s cannot change while the pod runs: only the pod's first container can be resized", container.Name)
		}
	}
	cpus, memory := sizeFor(pod, s.given, machine.GetShape())
	has, most := machine.GetShape(), machine.GetShape().GetMost()
	switch {
	case cpus < has.GetCpus() || memory < has.GetMemory():
		return never("the machine of a pod that runs cannot get smaller: it has %s, and would need %s", size(has.GetCpus(), has.GetMemory()), size(cpus, memory))
	case cpus == has.GetCpus() && memory == has.GetMemory():
		s.given, s.pending = asked, nil // also when an earlier controller had it grow, and did not get to say so
		return idle, nil
	case most != nil && (cpus > most.GetCpus() || memory > most.GetMemory()):
		if !slices.ContainsFunc(pod.Spec.Containers, func(one corev1.Container) bool { return len(one.ResizePolicy) > 0 }) {
			return never("the machine has no room to grow: it gets some when the pod is made with a resizePolicy for cpu or memory in its first container")
		}
		return never("the pod would need a machine of %s, and this one can grow to %s", size(cpus, memory), size(most.GetCpus(), most.GetMemory()))
	}
	if w.sleepy() {
		s.pending = &Waiting{Reason: corev1.PodReasonDeferred, Message: "the pod sleeps, and gets its new size once it is awake"}
		if goesOn(machine) {
			return phaseWait, nil
		}
		return idle, nil // and an event comes when it wakes
	}
	if !goesOn(machine) || machine.Moving != nil || machine.Arriving != nil {
		s.pending = &Waiting{Reason: corev1.PodReasonDeferred, Message: "the machine does not run, or is being moved"}
		return idle, nil // and an event comes when it runs
	}
	if left := time.Until(s.again); left > 0 && asked.equal(s.waits) {
		s.pending = s.lacks // it can have been something else meanwhile
		return left, nil
	}

	had := w.guestMemory(ctx, machine)
	request := &machinepb.ResizeRequest{Machine: machine.GetId()}
	if cpus != has.GetCpus() {
		request.Cpus = proto.Uint32(cpus)
	}
	if memory != has.GetMemory() {
		request.Memory = proto.Uint64(memory)
	}
	if _, err := w.p.Virtax.Machine.Resize(ctx, request); err != nil {
		failure, ok := errors.AsType[*client.Failure](client.FromError(err))
		if !ok {
			return 0, fmt.Errorf("resize the machine: %w", err)
		}
		switch {
		case failure.Code == "no-room":
			why := failure.Message
			if room, ok := failure.Detail.(*modelpb.NoRoom); ok && room.GetWhy() != "" {
				why += ": " + room.GetWhy()
			}
			return later(idle, why)
		case failure.Code == "wrong-phase":
			return later(phaseWait, "the machine is busy: "+failure.Message)
		case failure.Class == client.Invalid:
			return never("the cluster refuses a machine of %s: %s", size(cpus, memory), failure.Message)
		}
		s.pending = &Waiting{Reason: corev1.PodReasonDeferred, Message: "the cluster did not do it, and is asked again: " + failure.Message}
		return 0, fmt.Errorf("resize the machine: %w", err)
	}
	w.log.Info("resized the machine", "machine", machine.GetId(), "cpus", cpus, "memory", memory)
	s.given, s.pending, s.waits = asked, nil, nil
	if more := memory - has.GetMemory(); more > 0 {
		if s.growing == nil {
			s.had, s.more = had, 0
		}
		s.growing, s.since, s.more = &Waiting{}, time.Now(), s.more+more
	}
	return idle, nil
}

// goesOn says that a machine runs and is to go on.
func goesOn(machine *clusterpb.Placed) bool {
	return machine.GetPhase() == modelpb.Phase_PHASE_RUNNING && machine.GetWanted() == modelpb.Phase_PHASE_RUNNING
}

// sleepy says that the pod sleeps or is about to. A machine is not to be hibernated while it grows, nor the other way
// round.
func (w *worker) sleepy() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	s := &w.slumber
	return s.state == sleeping.Dozing || s.state == sleeping.Sleeping || s.wish == toDoze || s.wish == toHibernate
}

// sizeFor is the machine that a pod needs by its resources now, when its machine has another size than for those that
// were given to it. What did not change stays as the machine has it, which can be another size than a new machine
// would have: it may have been too large for any worker, or have come out of another pod's memory.
func sizeFor(pod *corev1.Pod, given resources, has *modelpb.Shape) (cpus uint32, memory uint64) {
	was, is := mapping.Resources(given.in(pod), mapping.Worker{}), mapping.Resources(pod, mapping.Worker{})
	cpus, memory = has.GetCpus(), has.GetMemory()
	if is.GetCpus() != was.GetCpus() {
		cpus = is.GetCpus()
	}
	if is.GetMemory() == was.GetMemory() {
		return cpus, memory
	}
	if is.GetMemory() >= memory {
		return cpus, memory + mapping.MemorySteps(is.GetMemory()-memory)
	}
	return cpus, memory - (memory-is.GetMemory())/mapping.MemoryStep*mapping.MemoryStep
}

func size(cpus uint32, memory uint64) string {
	return fmt.Sprintf("%d CPUs and %d MiB", cpus, memory>>20)
}

// grown looks whether the guest sees the memory that its machine was given. How many processors it sees, the agent
// does not say.
func (w *worker) grown(ctx context.Context, machine *clusterpb.Placed) time.Duration {
	s := &w.sizing
	if !goesOn(machine) {
		return idle
	}
	sees := uint64(0)
	if s.had > 0 {
		sees = w.guestMemory(ctx, machine)
	}
	// The guest's kernel keeps a small part of it for itself.
	if s.had == 0 || sees >= s.had+s.more/10*9 {
		s.growing, s.seen = nil, s.given
		return idle
	}
	if time.Since(s.since) < growTime {
		return growPoll
	}
	s.growing = &Waiting{Reason: corev1.PodReasonError, Message: fmt.Sprintf("the machine was given %d MiB more, and the guest does not have them yet", s.more>>20)}
	return idle
}

// guestMemory is how much memory the guest has by its own account, and 0 when it does not say.
func (w *worker) guestMemory(ctx context.Context, machine *clusterpb.Placed) uint64 {
	ctx, cancel := context.WithTimeout(ctx, agentTime)
	defer cancel()
	stats, err := agentv1.NewAgentClient(w.p.Virtax.GuestConn(machine.GetId(), agentv1.ServiceName)).Stats(ctx, &agentv1.StatsRequest{})
	if err != nil {
		w.log.Debug("the agent does not say how much memory the guest has", "error", err)
		return 0
	}
	return stats.GetMemoryWorkingSetBytes() + stats.GetMemoryAvailableBytes()
}

// tell puts the resources of the containers into the pod's status, and how far a change of them is. Kubernetes lets
// nobody change those of a container whose status has none. was is the status before.
func (s *sizing) tell(pod *corev1.Pod, was, status *corev1.PodStatus, now metav1.Time) {
	for _, all := range [][]corev1.ContainerStatus{status.InitContainerStatuses, status.ContainerStatuses} {
		for i := range all {
			if one := statusOf(was, all[i].Name); one != nil {
				all[i].Resources, all[i].AllocatedResources = one.Resources, one.AllocatedResources
			}
			if s.known() {
				seen := s.seen[all[i].Name]
				all[i].Resources, all[i].AllocatedResources = seen.DeepCopy(), s.given[all[i].Name].Requests.DeepCopy()
			}
		}
	}
	if !s.known() {
		return
	}
	if whole, there := s.seen[""]; there {
		status.Resources, status.AllocatedResources = whole.DeepCopy(), s.given[""].Requests.DeepCopy()
	}
	set := func(kind corev1.PodConditionType, why *Waiting) {
		i := slices.IndexFunc(status.Conditions, func(c corev1.PodCondition) bool { return c.Type == kind })
		if why == nil {
			if i >= 0 {
				status.Conditions = slices.Delete(status.Conditions, i, i+1)
			}
			return
		}
		want := corev1.PodCondition{Type: kind, Status: corev1.ConditionTrue, Reason: why.Reason, Message: why.Message,
			ObservedGeneration: pod.Generation, LastTransitionTime: now}
		if i < 0 {
			status.Conditions = append(status.Conditions, want)
			return
		}
		want.LastTransitionTime = status.Conditions[i].LastTransitionTime
		status.Conditions[i] = want
	}
	set(corev1.PodResizePending, s.pending)
	set(corev1.PodResizeInProgress, s.growing)
}

// underway says that the guest may still be taking in what its machine was given, or that the machine is about to grow.
func (s *sizing) underway() bool {
	return s.release != nil || s.growing != nil && s.growing.Reason == ""
}

func (s *sizing) known() bool { return s != nil && s.given != nil }

// sameResources says whether two statuses have the same resources. An API server that does not know them leaves them
// out, and that is no difference.
func sameResources(a, b corev1.PodStatus) bool {
	for _, one := range slices.Concat(a.InitContainerStatuses, a.ContainerStatuses) {
		other := statusOf(&b, one.Name)
		if other != nil && one.Resources != nil && other.Resources != nil && !equality.Semantic.DeepEqual(one.Resources, other.Resources) {
			return false
		}
	}
	return true
}
