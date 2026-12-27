package provider

import (
	"cmp"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"
	certificatesv1 "k8s.io/api/certificates/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/internal/chaos"
	"github.com/Manuel-dev01/vxlet/internal/forkscale"
	sleeping "github.com/Manuel-dev01/vxlet/internal/idle"
	"github.com/Manuel-dev01/vxlet/internal/inside"
	"github.com/Manuel-dev01/vxlet/internal/mapping"
	"github.com/Manuel-dev01/vxlet/internal/state"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

const (
	// idle is how often a pod is looked at that nothing happens to.
	idle = time.Minute
	// firstRetry and lastRetry bound the wait after a step that failed, which doubles each time.
	firstRetry, lastRetry = 200 * time.Millisecond, 30 * time.Second
	// agentTime is how long the agent may take to answer.
	agentTime = 5 * time.Second
	// firstPoll and lastPoll bound the wait for an agent that is not ready yet.
	firstPoll, lastPoll = 25 * time.Millisecond, 2 * time.Second
	// crowdedTime is how often a pod that waits for room says so.
	crowdedTime = 5 * time.Minute
	// callTime is how long one step may take. Images can be large.
	callTime = 15 * time.Minute
	// defaultGrace is for a pod that does not say how long it takes to stop.
	defaultGrace = 30 * time.Second
	// driftTime is how long a status that was told may take to show in Kubernetes before it is told again.
	driftTime = 2 * time.Second
)

// errDone says that nothing is left of the pod.
var errDone = errors.New("nothing is left of the pod")

// errUnwanted says that the pod was deleted while it was being made.
var errUnwanted = errors.New("the pod is deleted")

// worker does all there is to do for one pod.
type worker struct {
	p     *Provider
	uid   types.UID
	log   *slog.Logger
	woken chan struct{}

	mu sync.Mutex
	// latest is the pod as Kubernetes last gave it, with the status that was last told.
	latest   *corev1.Pod
	told     bool // the status in latest was passed on
	toldAt   time.Time
	again    int // how often one was told again that did not arrive
	removing bool
	unwanted chan struct{} // closed once removing is true
	grace    time.Duration
	machine  string         // virtax's id, once known
	entry    Entry          // entry.go
	unformed bool           // the machine still has the identity of the pod it was forked from
	forked   bool           // what runs in it came out of the memory of another pod's
	failed   *inside.Failed // what the prober says of a container that has to be killed
	backsOff bool           // a step failed, and the next one waits
	lent     atomic.Int32   // how many captures need the machine that other pods are to start from
	// unaskedAt is when the pod was last seen without a request to move it.
	unaskedAt time.Time

	slumber slumber       // sleep.go; most of it with mu held
	probes  inside.Probes // the connections of the probes, for sleep.go

	// The rest is for the worker's own goroutine.
	last      *clusterpb.Placed // the machine as last seen
	image     string            // the pod's image by digest, when this controller fetched it
	renewAt   time.Time
	about     [sha256.Size]byte // of the labels and annotations that the pod's files have, as this controller wrote them
	files     [sha256.Size]byte // of which files its volumes have, once the machine has them
	gone      []string          // files that were removed from the machine, and that it was not yet told not to have
	poll      time.Duration
	waits     *Waiting  // what the pod waits for that has no machine yet
	said      string    // why it cannot be as it is asked for, as an event told last
	crowdedAt time.Time // when an event last told that no worker has room
	making    *made     // what its machine was made with, until a fork has it all
	forming   time.Time // since when a fork runs without an identity of its own
	doomed    *doomed   // a fork that failed and is to be removed
	tried     bool      // a disk was made for the pod, or may have been
	parted    bool      // the others of its ReplicaSet know that it is no first replica
	marked    bool      // the pod says which one it was forked from, and its point is gone
	passed    time.Time // when its probes first passed, unless it served by then
	serving   bool      // it may be Ready as soon as its probes pass, and is not kept for its capture
	priming   priming   // prime.go

	times Start // when each step of the pod's start was over
	kept  bool  // they were kept, once it was ready

	on         string    // the worker that the machine was last seen on, as was told
	mover      *mover    // the move that is under way
	between    time.Time // since when its machine runs on no worker
	answered   string    // the last request for a move that was taken out of the annotations, and
	answeredAt time.Time // when
	askedAt    time.Time // when it was taken up
	unasked    time.Time // unaskedAt, as it was before this step's look at the pod

	// The run of the container, as far as this controller knows it.
	boot      string         // the guest's boot, and
	unheard   bool           // nothing was told of a run in it, though an earlier controller saw the container run
	waited    int64          // when the last run began after which an event told of a wait
	runAt     int64          // when the run of its command began that was seen last, 0 before one was, and
	follower  *follower      // what waits for its end
	anew      time.Time      // when the container was seen to run anew, if it was
	resume    *inside.Resume // what was known of it before there was a prober
	started   chan error     // how its postStart hook ended
	prober    *inside.Prober
	endProber func()

	runsAnew   bool             // this controller saw the container run, and dropped the log of a run before
	logged     bool             // the log was kept
	logTries   time.Time        // when it was first tried to keep it
	quoted     map[int64]string // the ends of the logs of the last runs that failed, by when they began
	farewell   runs             // what the agent said last of a container that is being stopped
	silent     bool             // the agent did not answer while the container was being stopped
	halt       halt
	unhooked   atomic.Bool // a preStop hook failed, as all do on a worker that has just died
	inPlace    bool        // the container can be started again without its machine, by the agent's last word
	kill       *kill       // set while the container is stopped to be started again
	down       bool        // the machine was seen stopped, and not since to be on its way up
	several    others
	ephemerals ephemerals
	sizing     sizing
	// ended is when it ended, while it waits to be started again.
	ended     time.Time
	crashes   crashes
	crashWait time.Duration
}

func newWorker(p *Provider, pod *corev1.Pod) *worker {
	return &worker{
		p: p, uid: pod.UID, latest: pod.DeepCopy(), woken: make(chan struct{}, 1),
		unwanted: make(chan struct{}), poll: firstPoll, resume: known(pod),
		log: p.Log.With("pod", nameOf(pod), "uid", pod.UID), times: Start{Taken: time.Now()},
	}
}

// wake has the worker take a step soon.
func (w *worker) wake() {
	select {
	case w.woken <- struct{}{}:
	default: // it will look anyway
	}
}

// nudge is wake for what can wait: a step that failed is not tried again before its time.
func (w *worker) nudge() {
	w.mu.Lock()
	waits := w.backsOff
	w.mu.Unlock()
	if !waits {
		w.wake()
	}
}

func (w *worker) update(pod *corev1.Pod) {
	w.mu.Lock()
	w.replace(pod)
	w.mu.Unlock()
	w.wake()
}

// replace takes over all of the pod as Kubernetes has it but for the part of the status that is the worker's,
// who knows better. With w.mu held.
func (w *worker) replace(pod *corev1.Pod) {
	status := w.latest.Status
	status.Conditions = append(conditions(status, true), conditions(pod.Status, false)...)
	w.latest = pod.DeepCopy()
	w.latest.Status = status
}

// inKubernetes is the pod as the lister has it, and nil when it has another of its name or none.
func (w *worker) inKubernetes() *corev1.Pod {
	of := nameOf(w.pod())
	pod, err := w.p.Pods.Pods(of.Namespace).Get(of.Name)
	if err != nil || pod.UID != w.uid {
		return nil
	}
	return pod
}

// refresh takes over what others changed in the pod. virtual-kubelet does not hand over all of it, such as a
// condition or a finalizer, and what it writes later would undo the change.
func (w *worker) refresh() {
	if pod := w.inKubernetes(); pod != nil {
		w.mu.Lock()
		w.replace(pod)
		w.mu.Unlock()
	}
}

// drifted says whether Kubernetes has another status than the one that was told, for longer than that takes
// to arrive: somebody else wrote it, or the write was given up.
func (w *worker) drifted() bool {
	pod := w.inKubernetes()
	w.mu.Lock()
	defer w.mu.Unlock()
	return pod != nil && w.told && time.Since(w.toldAt) >= driftTime && !sameStatus(pod.Status, w.latest.Status)
}

// seen is for a pod that changed in Kubernetes.
func (w *worker) seen(pod *corev1.Pod) {
	w.mu.Lock()
	news := !equality.Semantic.DeepEqual(conditions(pod.Status, false), conditions(w.latest.Status, false)) ||
		pod.Annotations[state.AnnotationMoveTo] != w.latest.Annotations[state.AnnotationMoveTo] ||
		!resourcesOf(pod).equal(resourcesOf(w.latest))
	more := len(pod.Spec.EphemeralContainers) != len(w.latest.Spec.EphemeralContainers)
	differs := !sameStatus(pod.Status, w.latest.Status)
	if pod.Annotations[state.AnnotationMoveTo] == "" {
		w.unaskedAt = time.Now()
	}
	w.mu.Unlock()
	if more && sleeping.Sleeps(pod) {
		w.toWake() // sleep.go
	}
	if news || more {
		w.wake()
	}
	if differs { // most often because the last status is still on its way
		time.AfterFunc(driftTime+firstRetry, func() {
			if w.drifted() {
				w.wake()
			}
		})
	}
}

// remove has the pod stopped and removed. grace is in seconds, and nil when only the pod says it. A second
// call can only make it shorter.
func (w *worker) remove(grace *int64) {
	w.mu.Lock()
	defer w.wake()
	defer w.mu.Unlock()
	if grace == nil {
		grace = w.latest.Spec.TerminationGracePeriodSeconds
	}
	span := graceOf(grace)
	if !w.removing || span < w.grace {
		w.grace = span
	}
	if !w.removing {
		close(w.unwanted)
	}
	w.removing = true
}

func (w *worker) pod() *corev1.Pod {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.latest.DeepCopy()
}

func (w *worker) machineID() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.machine
}

// has notes which machine is the pod's, so that its events wake the worker.
func (w *worker) has(id string) {
	w.mu.Lock()
	before := w.machine
	w.machine = id
	w.mu.Unlock()
	if before == id {
		return
	}
	w.p.mu.Lock()
	defer w.p.mu.Unlock()
	delete(w.p.machines, before)
	if id != "" {
		w.p.machines[id] = w
	}
}

// tell passes on what is seen, if it is news.
func (w *worker) tell(seen sight) {
	w.refresh()
	drifted := w.drifted()
	w.mu.Lock()
	if len(w.latest.Spec.Containers) == 0 { // all that is known of the pod is its name
		w.mu.Unlock()
		return
	}
	seen.ephemerals = w.ephemerals.sight()
	seen.image, seen.images, seen.sizing = w.image, w.several.images, &w.sizing
	status := podStatus(w.latest, w.p.Cluster.HostIP, metav1.Now().Rfc3339Copy(), seen) // as exact as Kubernetes keeps it
	if w.told && !drifted && equality.Semantic.DeepEqual(status, w.latest.Status) {
		w.mu.Unlock()
		return
	}
	if status.Phase != w.latest.Status.Phase {
		w.log.Info("phase", "was", w.latest.Status.Phase, "is", status.Phase, "machine", w.machine)
		chaos.At("create.before-status")
	}
	w.latest.Status = status
	w.forked = forks(seen.machine) && status.ContainerStatuses[0].RestartCount == 0
	w.mu.Unlock()
	w.send(drifted)
}

// send passes on the status as it is. again is for one that was passed on before: virtual-kubelet takes no
// notice of a pod that equals the last one, and it puts in the right version itself.
func (w *worker) send(again bool) {
	w.mu.Lock()
	w.told = false
	pod := w.latest.DeepCopy()
	if again {
		w.again++
		pod.ResourceVersion += fmt.Sprint("+", w.again)
	}
	w.mu.Unlock()
	if w.p.tell(pod) {
		w.mu.Lock()
		w.told, w.toldAt = true, time.Now()
		w.mu.Unlock()
	}
}

func (w *worker) run(ctx context.Context) {
	defer w.stopProber()
	defer w.stopBeside()
	defer w.unawait()
	defer w.unprime()
	retry := firstRetry
	for ctx.Err() == nil {
		w.mu.Lock()
		w.backsOff = false // what comes during the step must be looked at after it
		w.mu.Unlock()
		stepCtx, cancel := context.WithTimeout(ctx, callTime)
		after, err := w.step(stepCtx)
		cancel()
		switch {
		case errors.Is(err, errDone):
			w.p.forget(w)
			return
		case err != nil && ctx.Err() == nil:
			w.log.Warn("a step failed, and will be tried again", "error", err, "after", retry)
			after, retry = retry, min(2*retry, lastRetry)
		default:
			retry = firstRetry
		}
		w.mu.Lock()
		w.backsOff = err != nil
		w.mu.Unlock()
		timer := time.NewTimer(after)
		select {
		case <-ctx.Done():
		case <-w.woken:
			retry = firstRetry // there is news, so the next failure is another
		case <-timer.C:
		}
		timer.Stop()
	}
}

// step does what is next for the pod, and says when to look again.
func (w *worker) step(ctx context.Context) (time.Duration, error) {
	w.mu.Lock()
	w.unasked = w.unaskedAt // before the pod is read, so that the pod is no older than this
	w.mu.Unlock()
	w.refresh()
	w.mu.Lock()
	pod, removing, grace := w.latest.DeepCopy(), w.removing, w.grace
	w.mu.Unlock()

	machine, err := w.find(ctx)
	if err != nil {
		return 0, fmt.Errorf("look for the machine: %w", err)
	}
	unformed := machine != nil && nascent(pod, machine)
	w.mu.Lock()
	w.unformed = unformed
	w.mu.Unlock()
	if machine != nil && !unformed {
		w.last = machine
	}
	if removing || ended(pod) {
		w.part(pod)
		w.unprime()
	}
	if unformed {
		w.p.primes.forms(w.uid, machine.GetOn(), w.p.formTime)
	} else {
		w.p.primes.formed(w.uid)
	}
	if removing {
		w.drop() // or a store could be made after the look for what is left
		w.settles()
	}
	if unformed && (removing || w.doomed == nil && expired(pod)) {
		// Whatever is in it is still the pod it was forked from. No hook and no signal may have it say goodbye.
		return 0, w.destroy(ctx, machine.GetId())
	}
	if removing {
		return w.clear(ctx, pod, machine, grace)
	}
	if ended(pod) {
		w.stopProber()
		w.unawait()
		w.unmovable(ctx, pod)
		if w.mu.Lock(); w.told {
			w.mu.Unlock()
			if w.drifted() {
				w.send(true)
			}
		} else {
			w.mu.Unlock()
			w.send(false)
		}
		return w.finish(ctx, machine) // and it stays as it ended until it is deleted
	}
	until := deadline(pod)
	if expired(pod) {
		return w.expire(ctx, pod, machine)
	}
	after, err := w.live(ctx, pod, machine)
	if !until.IsZero() {
		after = min(after, max(0, time.Until(until)))
	}
	if err == nil && pod.Annotations[state.AnnotationMoveTo] != "" && ended(w.pod()) {
		after = 0 // the request is to be answered
	}
	return after, err
}

func ended(pod *corev1.Pod) bool {
	return pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed
}

// deadline is when a pod with activeDeadlineSeconds has to have ended, and zero for one without.
func deadline(pod *corev1.Pod) time.Time {
	if pod.Spec.ActiveDeadlineSeconds == nil || pod.Status.StartTime == nil {
		return time.Time{}
	}
	return pod.Status.StartTime.Add(time.Duration(*pod.Spec.ActiveDeadlineSeconds) * time.Second)
}

func expired(pod *corev1.Pod) bool {
	until := deadline(pod)
	return !until.IsZero() && !time.Now().Before(until)
}

// expire ends a pod that ran for longer than it may.
func (w *worker) expire(ctx context.Context, pod *corev1.Pod, machine *clusterpb.Placed) (time.Duration, error) {
	stopped := modelpb.Phase_PHASE_STOPPED
	if machine != nil && (machine.GetPhase() != stopped || machine.GetWanted() != stopped) {
		if w.halt.since.IsZero() {
			w.keepLog(ctx, machine, killLogTime) // without what it writes while it stops
		}
		w.lastWords(ctx, machine)
		return w.stop(ctx, pod, machine, graceOf(pod.Spec.TerminationGracePeriodSeconds))
	}
	w.stopProber()
	w.tell(sight{machine: machine, gone: machine == nil && (w.last != nil || hadMachine(pod)), expired: true, why: expiredMessage, runs: w.farewell, beside: w.several.farewell})
	return idle, nil
}

// live takes the next step of a pod that is to run.
func (w *worker) live(ctx context.Context, pod *corev1.Pod, machine *clusterpb.Placed) (time.Duration, error) {
	if w.doomed != nil {
		return 0, w.unmake(ctx, pod, machine)
	}
	if machine == nil {
		if w.last != nil || hadMachine(pod) {
			w.stopProber()
			w.log.Warn("the machine is gone")
			w.tell(sight{gone: true})
			return idle, nil
		}
		if why, no := errors.AsType[*mapping.Error](mapping.SysctlsAllowed(pod, w.p.AllowedSysctls)); no {
			w.refused(why)
			w.tell(sight{rejected: &Waiting{Reason: why.Reason, Message: why.Message}})
			return idle, nil
		}
		w.tell(sight{waiting: w.waits})
		after, err := w.create(ctx, pod)
		if errors.Is(err, errUnwanted) {
			return 0, nil
		}
		if err != nil {
			w.waits = nil
			w.tell(sight{waiting: waitingFor(err), waitingOf: containerOf(err)})
			w.refused(err)
			w.noRoom(err)
			return 0, err
		}
		w.tell(sight{waiting: w.waits})
		return after, nil
	}
	if nascent(pod, machine) {
		if done, after, err := w.form(ctx, pod, machine); !done {
			return after, err
		}
	}
	again, failed := w.resize(ctx, pod, machine) // first, since the status that watch tells has what came of it
	after, err := w.watch(ctx, pod, machine)
	if err == nil {
		err = w.settled(ctx, pod, machine)
	}
	return min(after, again), errors.Join(err, failed)
}

// hadMachine says whether the pod's status names a machine.
func hadMachine(pod *corev1.Pod) bool {
	return slices.ContainsFunc(pod.Status.ContainerStatuses, func(c corev1.ContainerStatus) bool { return c.ContainerID != "" })
}

// waitingFor is what an error says of the container that waits.
func waitingFor(err error) *Waiting {
	if waiting, ok := errors.AsType[*Waiting](err); ok {
		return waiting
	}
	if refused, ok := errors.AsType[*mapping.Error](err); ok {
		return &Waiting{Reason: refused.Reason, Message: refused.Message}
	}
	if client.Is(err, "no-room") {
		return &Waiting{Reason: reasonCreating, Message: err.Error()}
	}
	return &Waiting{Reason: reasonCreateFailed, Message: err.Error()}
}

// refused has an event tell why the pod cannot be as it is asked for. A pod that waits is looked at again and again,
// and is told of the same only once.
func (w *worker) refused(err error) {
	if why, ok := errors.AsType[*mapping.Error](err); ok && why.Event != "" && why.Message != w.said {
		w.said = why.Message
		w.event(corev1.EventTypeWarning, why.Event, "%s", why.Message)
	}
}

// noRoom has an event tell that the pod waits for room on a worker: kubectl describe shows the reason of a container that
// waits, but not the message. It is told again from time to time, since Kubernetes forgets events after an hour.
func (w *worker) noRoom(err error) {
	if !client.Is(err, "no-room") || !w.crowdedAt.IsZero() && time.Since(w.crowdedAt) < crowdedTime {
		return
	}
	w.crowdedAt = time.Now()
	why := err.Error()
	if failure, ok := errors.AsType[*client.Failure](client.FromError(err)); ok {
		why = failure.Message
		if room, ok := failure.Detail.(*modelpb.NoRoom); ok && room.GetWhy() != "" {
			why += ": " + room.GetWhy()
		}
	}
	w.event(corev1.EventTypeWarning, eventNoRoom, "%s. A pod starts only where its whole memory limit is free. It is tried again until there is room", why)
}

// find is the pod's machine, or nil when there is none. When a create was tried again although it had
// worked, there are two: the one that runs stays, or else the older.
func (w *worker) find(ctx context.Context) (*clusterpb.Placed, error) {
	if id := w.machineID(); id != "" {
		machine, err := w.p.Virtax.Machine.Get(ctx, &machinepb.GetRequest{Machine: id})
		if err == nil {
			return machine, nil
		}
		if !client.Is(err, "no-such-machine") {
			return nil, err
		}
		w.has("")
	}
	want := w.p.labels(w.uid)
	want[state.LabelRole] = string(state.RolePod)
	list, err := w.p.Virtax.Machine.List(ctx, &machinepb.ListRequest{Matching: &modelpb.Matching{Labels: want}})
	if err != nil {
		return nil, err
	}
	machines := list.GetMachines()
	if len(machines) == 0 {
		return nil, nil
	}
	runs := func(m *clusterpb.Placed) int {
		if m.GetPhase() == modelpb.Phase_PHASE_STOPPED {
			return 1
		}
		return 0
	}
	slices.SortFunc(machines, func(a, b *clusterpb.Placed) int {
		return cmp.Or(cmp.Compare(runs(a), runs(b)), a.GetMade().AsTime().Compare(b.GetMade().AsTime()), cmp.Compare(a.GetId(), b.GetId()))
	})
	for _, more := range machines[1:] {
		w.log.Warn("removing a second machine of the pod", "machine", more.GetId(), "kept", machines[0].GetId())
		if err := w.destroy(ctx, more.GetId()); err != nil {
			return nil, err
		}
	}
	w.has(machines[0].GetId())
	return machines[0], nil
}

// destroy stops and removes a machine that never served anyone.
func (w *worker) destroy(ctx context.Context, id string) error {
	if w.p.Forks != nil {
		if err := w.p.Forks.Release(ctx, id); err != nil {
			return err
		}
	}
	_, err := w.p.Virtax.Machine.Stop(ctx, &machinepb.StopRequest{Machine: id, Force: proto.Bool(true)})
	if err == nil {
		_, err = w.p.Virtax.UntilPhase(ctx, id, modelpb.Phase_PHASE_STOPPED)
	}
	if err == nil {
		_, err = w.p.Virtax.Machine.Remove(ctx, &machinepb.RemoveRequest{Machine: id})
	}
	if client.Is(err, "no-such-machine") {
		return nil
	}
	return err
}

// create makes the pod's machine, from its image or from the memory of another replica. For a pod that has to
// wait first it says until when, and w.waits says for what.
func (w *worker) create(ctx context.Context, pod *corev1.Pod) (time.Duration, error) {
	if err := mapping.Supported(pod); err != nil {
		return 0, err // before an image is fetched for nothing
	}
	if forksPod(pod) {
		return 0, w.createFork(ctx, pod)
	}
	image, err := w.fetch(ctx, pod)
	if err != nil {
		return 0, err
	}
	if w.several.disks, err = w.fetchBeside(ctx, pod); err != nil {
		return 0, err
	}
	objects, err := w.p.objects(pod.Namespace)
	if err != nil {
		return 0, err
	}
	digest := image.GetLabels()[state.LabelImageDigest]
	gets, err := w.inputs(pod, objects, digest)
	if err != nil {
		return 0, err
	}
	var point *modelpb.Point
	if gets.Label != "" {
		var next forkscale.Decision
		if next, point, err = w.p.Forks.Next(ctx, pod, gets); err != nil {
			return 0, err
		}
		if next.Action == forkscale.ActionWait {
			w.waits = &Waiting{Reason: reasonCreating, Message: next.Message}
			if next.Until.IsZero() {
				return idle, nil
			}
			return min(idle, max(0, time.Until(next.Until))), nil
		}
	}
	w.waits = nil

	if point != nil {
		w.p.primes.forms(w.uid, "", w.p.formTime)
	}
	err = w.start(ctx, pod, image, objects, point, gets.Label)
	if err != nil {
		w.p.primes.formed(w.uid)
		w.drop()
	}
	if failed, ok := errors.AsType[forkFailed](err); ok && point != nil {
		w.p.Forks.Forked(pod, point.GetId(), failed.error)
	}
	if errors.Is(err, errChanged) {
		return 0, nil
	}
	return 0, err
}

// errChanged says that the pod would get something else by now than when it was said how it starts.
var errChanged = errors.New("what the pod gets has changed")

// start makes the pod's machine from a point, or from the image when there is none. label is of what the pod
// was to get when that was decided, which objects have.
func (w *worker) start(
	ctx context.Context, pod *corev1.Pod, image *modelpb.Disk, objects mapping.Objects, point *modelpb.Point, label string,
) error {
	// The stores are filled meanwhile. A fork needs them only once it runs.
	making, err := w.make(ctx, pod, mapping.Input{Objects: objects, Image: image.GetSays(), Beside: besideInput(w.several.disks), InputsHash: label})
	if err != nil {
		return err
	}
	w.times = Start{Taken: w.times.Taken, Copying: time.Now()}
	beside, err := w.besideDisks(ctx, pod)
	if err != nil {
		return err
	}
	root, err := w.root(ctx, pod, image, point)
	w.times.Copied = time.Now()
	if errors.Is(err, errUnwanted) {
		return err
	}
	if err != nil {
		return fmt.Errorf("the root disk: %w", forkFailed{err})
	}
	var request *machinepb.CreateRequest
	if point != nil {
		if request, err = making.plan.ForkRequest(point); err != nil {
			return forkFailed{err}
		}
		request.GetStart().GetPoint().Disk = root
	} else {
		stores, err := w.filled(ctx, making)
		if err != nil {
			return err
		}
		if request, err = making.plan.Request(stores); err != nil {
			return err
		}
		request.GetStart().GetOci().Disk = root
		for _, device := range request.GetDevices() {
			if block := device.GetBlock(); beside[block.GetDisk()] != "" { // it has a name of withDisks until here
				block.Disk = beside[block.GetDisk()]
			}
		}
	}
	machine, err := w.ask(ctx, pod, image, request, label)
	if err != nil {
		if point == nil { // a fork names none of them yet
			w.p.forgetStores(err, making.stores)
		}
		return err
	}
	for _, warning := range making.plan.Warnings {
		w.log.Warn("not as on another node", "warning", warning)
	}
	for _, skipped := range making.plan.Skipped {
		w.event(corev1.EventTypeWarning, skipped.Event, "%s", skipped.Message)
	}
	w.primeAsked(pod)
	w.log.Info("made the machine", "machine", machine.GetId(), "point", point.GetId())
	if point != nil {
		chaos.At("fork.after-create")
		w.mu.Lock()
		w.unformed = true
		w.mu.Unlock()
		w.event(corev1.EventTypeNormal, eventCreated, "Created machine %s from the memory of the pod %s", machine.GetId(), point.GetLabels()[state.LabelPod])
	} else {
		chaos.At("create.after-machine-create")
		w.making = nil
		w.event(corev1.EventTypeNormal, eventCreated, "Created machine %s", machine.GetId())
	}
	w.has(machine.GetId())
	w.sizing = sizing{given: resourcesOf(pod), seen: resourcesOf(pod)}
	return nil
}

// ask has the cluster make the machine, when it is this pod's turn and the pod would still get the same.
func (w *worker) ask(ctx context.Context, pod *corev1.Pod, image *modelpb.Disk, request *machinepb.CreateRequest, label string) (*clusterpb.Placed, error) {
	select {
	case w.p.creating <- struct{}{}:
		defer func() { <-w.p.creating }()
	case <-w.unwanted:
		return nil, errUnwanted
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if label != "" {
		objects, err := w.p.objects(pod.Namespace)
		if err != nil {
			return nil, err
		}
		now, err := w.inputs(pod, objects, image.GetLabels()[state.LabelImageDigest])
		if err != nil {
			return nil, err
		}
		if !now.Same(label) {
			return nil, errChanged
		}
	}
	w.times.Creating = time.Now()
	machine, err := w.p.spread(ctx, pod, request)
	w.times.Created = time.Now()
	if err != nil {
		return nil, fmt.Errorf("the machine: %w", forkFailed{err})
	}
	return machine, nil
}

// fetch waits for the pod's image, for as long as the pod is wanted. The steps after it are short and are
// not cut off: a change whose answer nobody waits for can still be made, after the look for what is left.
func (w *worker) fetch(ctx context.Context, pod *corev1.Pod) (*modelpb.Disk, error) {
	ctx, cancel := w.whileWanted(ctx, pod)
	defer cancel(nil)
	image, err := w.imageOf(ctx, pod, &pod.Spec.Containers[0])
	if err != nil && context.Cause(ctx) == errUnwanted {
		return nil, errUnwanted
	}
	if err != nil {
		err = ofContainer{pod.Spec.Containers[0].Name, err}
	}
	if digest := image.GetLabels()[state.LabelImageDigest]; err == nil && digest != "" {
		w.image = image.GetLabels()[state.LabelImage] + "@" + digest
		w.p.digests.Store(pod.Spec.Containers[0].Image, digest)
	}
	return image, err
}

// imageOf waits for the disk of a container's image. When that takes a while, events tell the pod's user, as the
// kubelet's do. Otherwise the pod would wait for minutes without a word.
func (w *worker) imageOf(ctx context.Context, pod *corev1.Pod, container *corev1.Container) (*modelpb.Disk, error) {
	path := "spec.containers{" + container.Name + "}"
	if mapping.IsImageVolume(container.Name) {
		path = "" // it is the pod's, as with the kubelet
	} else if slices.ContainsFunc(pod.Spec.InitContainers, func(c corev1.Container) bool { return c.Name == container.Name }) {
		path = "spec.initContainers{" + container.Name + "}"
	} else if slices.ContainsFunc(pod.Spec.EphemeralContainers, func(c corev1.EphemeralContainer) bool { return c.Name == container.Name }) {
		path = "spec.ephemeralContainers{" + container.Name + "}"
	}
	began, told := time.Now(), make(chan struct{})
	timer := time.AfterFunc(w.p.pullTime, func() {
		defer close(told)
		w.eventOf(path, corev1.EventTypeNormal, eventPulling, "Pulling image %q and making a disk of it", container.Image)
	})
	disk, err := w.p.Image(ctx, pod, container)
	if !timer.Stop() {
		<-told // so that the two events keep their order
		if err == nil {
			w.eventOf(path, corev1.EventTypeNormal, eventPulled, "Successfully pulled image %q in %s", container.Image, time.Since(began).Round(100*time.Millisecond))
		}
	}
	return disk, err
}

// whileWanted ends a wait, which changes nothing, when the pod is deleted or its time is over.
func (w *worker) whileWanted(ctx context.Context, pod *corev1.Pod) (context.Context, context.CancelCauseFunc) {
	stop := func() {}
	if until := deadline(pod); !until.IsZero() {
		ctx, stop = context.WithDeadline(ctx, until)
	}
	ctx, cancel := context.WithCancelCause(ctx)
	go func() {
		defer stop()
		select {
		case <-w.unwanted:
			cancel(errUnwanted)
		case <-ctx.Done():
		}
	}()
	return ctx, cancel
}

// objects are what the pods of a namespace can name.
func (p *Provider) objects(namespace string) (mapping.Objects, error) {
	objects := mapping.Objects{ConfigMaps: map[string]*corev1.ConfigMap{}, Secrets: map[string]*corev1.Secret{}}
	configMaps, err := p.ConfigMaps.ConfigMaps(namespace).List(labels.Everything())
	if err != nil {
		return objects, err
	}
	for _, configMap := range configMaps {
		objects.ConfigMaps[configMap.Name] = configMap
	}
	secrets, err := p.Secrets.Secrets(namespace).List(labels.Everything())
	if err != nil {
		return objects, err
	}
	for _, secret := range secrets {
		objects.Secrets[secret.Name] = secret
	}
	objects.Services, err = p.Services.Services(namespace).List(labels.Everything())
	if err != nil {
		return objects, err
	}
	if namespace != metav1.NamespaceDefault {
		kubernetes, err := p.Services.Services(metav1.NamespaceDefault).Get("kubernetes")
		if err == nil {
			objects.Services = append(slices.Clone(objects.Services), kubernetes)
		} else if !apierrors.IsNotFound(err) {
			return objects, err
		}
	}
	objects.TrustBundles, err = p.trustBundles()
	return objects, err
}

func (p *Provider) trustBundles() ([]*certificatesv1.ClusterTrustBundle, error) {
	if p.TrustBundles == nil {
		return nil, nil
	}
	return p.TrustBundles.List(labels.Everything())
}

// root is the pod's own disk: a copy of its image's, or of the one that goes with the memory of a point.
func (w *worker) root(ctx context.Context, pod *corev1.Pod, image *modelpb.Disk, point *modelpb.Point) (string, error) {
	name := state.RootName(string(pod.UID))
	want := state.ForPod(w.p.Cluster.Name, state.RolePod, state.Pod{
		UID: string(pod.UID), Namespace: pod.Namespace, Name: pod.Name, Run: pod.Labels[state.LabelRun],
	})
	copies := &diskpb.CopyRequest{Disk: image.GetId(), Described: &modelpb.Described{Name: &name, Labels: &modelpb.Labels{Labels: want}}}
	if point != nil {
		var err error
		if copies, err = mapping.ForkDisk(w.p.Cluster.Name, pod, point); err != nil {
			return "", err
		}
	}
	var there []*modelpb.Disk
	if w.tried || !pod.CreationTimestamp.After(w.p.began) {
		list, err := w.p.Virtax.Disk.List(ctx, &diskpb.ListRequest{Matching: &modelpb.Matching{Name: &name, Labels: want}, Frozen: proto.Bool(false)})
		if err != nil {
			return "", err
		}
		there = list.GetDisks()
	} // Else nobody made one before. Should that be wrong, by the clocks, the other goes with the pod.
	w.tried = true
	var id string
	for _, disk := range there {
		switch {
		case disk.Failed != nil: // removed with the pod
		case point != nil, disk.GetLabels()[state.LabelPoint] != "":
			// Of a try to start the pod in another way, or of a fork that failed. The memory of a point goes with
			// the disk as it was then, and any that a machine has written to since would be ruined by it.
			if _, err := w.p.Virtax.Disk.Remove(ctx, &diskpb.RemoveRequest{Disk: disk.GetId()}); err != nil && !client.Is(err, "no-such-disk") {
				return "", err
			}
		case id == "":
			id = disk.GetId()
		}
	}
	if id == "" {
		disk, err := w.p.Virtax.Disk.Copy(ctx, copies)
		if err != nil {
			return "", err
		}
		chaos.At("create.after-root-copy")
		if disk.GetReady() {
			return disk.GetId(), nil
		}
		id = disk.GetId()
	}
	ctx, cancel := w.whileWanted(ctx, pod)
	defer cancel(nil)
	_, err := w.p.Virtax.DiskReady(ctx, id)
	if err != nil && context.Cause(ctx) == errUnwanted {
		return "", errUnwanted
	}
	return id, err
}

// watch sees to a machine that is there.
func (w *worker) watch(ctx context.Context, pod *corev1.Pod, machine *clusterpb.Placed) (time.Duration, error) {
	w.moving(pod, machine)
	if left := w.nowhere(machine); left > 0 {
		return left, nil
	}
	seen := sight{machine: machine, forked: w.comesWarm(pod, machine)}
	if machine.GetPhase() != modelpb.Phase_PHASE_RUNNING {
		w.unawait()
	}
	if stopped := modelpb.Phase_PHASE_STOPPED; machine.GetPhase() == stopped && machine.GetWanted() == stopped {
		w.down = true
	} else if w.down {
		// It was started again, also when the answer to that was lost. What it was stopped for is over.
		w.startedAgain(machine)
	}
	if done, after, err := w.slumbers(ctx, pod, machine, &seen); done { // sleep.go
		return after, err
	}
	switch machine.GetPhase() {
	case modelpb.Phase_PHASE_RUNNING:
		var after time.Duration
		var err error
		if w.kill != nil {
			w.lastWords(ctx, machine)
			after, err = w.stop(ctx, pod, machine, w.kill.grace)
			w.serves(&seen)
		} else {
			w.begun()
			if !w.runsAnew && pod.Spec.RestartPolicy != corev1.RestartPolicyNever {
				w.runsAnew = true
				w.logAnew() // an earlier controller may have kept one before the container was started again
			}
			after, err = w.serve(ctx, pod, machine, &seen)
		}
		after = min(after, w.keep(pod, machine, &seen))
		w.prime(pod, machine, &seen)
		w.dozes(pod, machine, &seen) // sleep.go
		if seen.ready && w.times.Ready.IsZero() {
			w.times.Ready = time.Now()
		}
		w.tell(seen)
		if seen.ready && !w.kept {
			w.wasReady(pod, forks(machine))
		}
		return after, err
	case modelpb.Phase_PHASE_PAUSED: // for a move or a capture, for a moment
		if len(pod.Status.ContainerStatuses) > 0 {
			before := pod.Status.ContainerStatuses[0]
			seen.started, seen.ready = before.Started != nil && *before.Started, before.Ready
		}
	case modelpb.Phase_PHASE_HIBERNATED:
		w.stopProber()
		seen.started, seen.message = true, "the machine is hibernated"
	case modelpb.Phase_PHASE_STOPPED:
		w.stopProber()
		w.unprimed(&seen)
		w.boot, w.unheard, w.runAt, w.anew, w.resume = "", false, 0, time.Time{}, nil
		if w.kill != nil {
			seen.why = w.kill.why
		}
		seen.runs, seen.beside = w.farewell, w.several.farewell
		w.stopBeside()
		if machine.GetWanted() != modelpb.Phase_PHASE_STOPPED {
			break // it starts
		}
		// The cluster can call a start off, and then wants the machine stopped. Nothing ran.
		off := machine.GetCalledOff()
		if machine.GetEnded() == nil && !hadRun(pod) && off.GetDoing() == clusterpb.Doing_DOING_START && off != nil {
			seen.waiting = &Waiting{Reason: reasonCreateFailed, Message: off.GetWhy()}
			w.tell(seen)
			_, err := w.p.Virtax.Machine.Start(ctx, &machinepb.StartRequest{Machine: machine.GetId()})
			return 0, errors.Join(errors.New("the start was called off: "+off.GetWhy()), err)
		}
		if startsAgain(pod, machine, w.kill != nil) {
			return w.startAgain(ctx, pod, machine, &seen)
		}
	}
	w.tell(seen)
	return idle, nil
}

// startedAgain forgets what the machine was stopped for.
func (w *worker) startedAgain(machine *clusterpb.Placed) {
	w.down, w.ended, w.halt, w.kill = false, time.Time{}, halt{}, nil
	w.farewell, w.silent = runs{}, false
	w.several.farewell, w.several.parted = nil, false
	w.several.killing.Store(0)
	w.several.instead.Store(nil)
	w.logAnew()
	if w.p.Forks != nil {
		w.p.Forks.Stays(machine.GetId())
	}
}

// hadRun says whether the pod's container was seen to run.
func hadRun(pod *corev1.Pod) bool {
	if len(pod.Status.ContainerStatuses) == 0 {
		return false
	}
	container := pod.Status.ContainerStatuses[0]
	return container.State.Running != nil || container.State.Terminated != nil || container.LastTerminationState.Terminated != nil
}

// serves fills in what the probes say now. It is false when there are none yet.
func (w *worker) serves(seen *sight) bool {
	if w.prober == nil {
		return false
	}
	seen.started, seen.ready, _ = w.prober.Result() // why it is not is in the events: it can hold what a command wrote
	return true
}

// serve brings the agent of a machine that runs up to date, and says whether the pod is ready.
func (w *worker) serve(ctx context.Context, pod *corev1.Pod, machine *clusterpb.Placed, seen *sight) (time.Duration, error) {
	soon := func(format string, args ...any) (time.Duration, error) {
		// With probes the agent was there. Whether the pod still works is for them to say.
		if !w.serves(seen) {
			seen.message = fmt.Sprintf(format, args...)
			if w.resume != nil { // as the last controller left it
				seen.started, seen.ready = w.resume.Started, w.resume.Ready
			}
		}
		after := w.poll
		w.poll = min(2*w.poll, lastPoll)
		return after, nil
	}
	config, ok := mapping.AgentConfig(machine)
	if !ok {
		seen.message = "the machine has no agent of vxlet's"
		return idle, nil
	}
	agent := agentv1.NewAgentClient(w.p.Virtax.GuestConn(machine.GetId(), agentv1.ServiceName))
	call, cancel := context.WithTimeout(ctx, agentTime)
	defer cancel()
	status, err := agent.Status(call, &agentv1.StatusRequest{})
	if err == nil {
		w.enters(status.GetTableVersion(), status.GetEntries())
		w.look(pod, status, seen)
		w.quote(call, pod, machine, seen.runs.last)
		w.await(agent, seen.runs.now(), status.GetRunsDigest())
		w.tend(call, agent, config.Token, pod, machine, status, seen)
		w.debugs(call, pod, machine, status, seen)
	}
	seen.unstarted = seen.runs.now() == nil
	w.inPlace = err == nil && restartsInPlace(status, config, machine)
	if handled, after, err := w.insteadOf(ctx, pod, machine, seen.runs, err); handled {
		return after, err
	}
	if handled, after, err := w.ailing(ctx, pod, machine, err); handled {
		w.serves(seen)
		return after, err
	}
	if err != nil {
		return soon("the agent does not answer: %v", err)
	}

	if w.p.Table != nil {
		table := w.p.Table()
		if table == nil {
			return soon("the Services are not known yet")
		}
		if status.GetTableVersion() < table.GetVersion() {
			table = proto.CloneOf(table)
			table.Token = config.Token
			applied, err := agent.ApplyServices(call, table)
			if err != nil {
				return soon("the Services could not be applied: %v", err)
			}
			w.enters(applied.GetVersion(), status.GetEntries())
			chaos.At("table.mid-push")
		}
	}
	if !status.GetReidentified() {
		if err := w.reidentify(call, agent, pod, machine, config); err != nil {
			return soon("the pod has no identity of its own yet: %v", err)
		}
	} else if why := status.GetNotReady(); why != "" {
		if several(pod) {
			if w.allEnded(pod, machine, agent, config.Token, seen) { // an init container has failed for good
				return 0, nil
			}
			if _, err := w.renew(ctx, pod, machine); err != nil { // an init container can take hours
				return 0, err
			}
		}
		return soon("%s", why)
	}
	w.poll = firstPoll

	last := seen.runs.now()
	if several(pod) {
		if w.allEnded(pod, machine, agent, config.Token, seen) {
			return 0, nil // the machine is to be stopped
		}
		if last == nil || last.GetEndedUnixMs() != 0 || last.GetStartedUnixMs() == w.several.killing.Load() {
			return w.renew(ctx, pod, machine)
		}
	}
	if last.GetEndedUnixMs() != 0 {
		if seen.runs.held {
			return 0, nil // the machine is to be stopped
		}
		w.waitsAgain(pod, seen.runs)
		return w.renew(ctx, pod, machine)
	}
	if last != nil && last.GetStartedUnixMs() == w.several.killing.Load() {
		return w.renew(ctx, pod, machine) // it ends, and is neither probed nor has a postStart hook until it runs anew
	}
	if w.prober == nil {
		done, err := w.postStart(pod, machine)
		if err != nil {
			w.event(corev1.EventTypeWarning, eventPostStart, "PostStartHook failed: %v", err)
			return w.killed(ctx, pod, machine, "its postStart hook failed", nil)
		}
		if !done {
			seen.message = "the postStart hook has not ended yet"
			return w.renew(ctx, pod, machine)
		}
		w.startProber(pod, machine)
	}
	w.serves(seen)
	if seen.ready {
		w.offer(pod, machine)
	}
	return w.renew(ctx, pod, machine)
}

// look sees whether the container's command runs anew or has ended, without this controller's doing. What the
// probes said is of the run before then.
func (w *worker) look(pod *corev1.Pod, status *agentv1.PodStatus, seen *sight) {
	seen.runs = runsOf(status)
	last := seen.runs.now()
	booted := w.boot != "" && w.boot != status.GetBootId()
	if last == nil && w.runAt != 0 && !booted {
		return // the pod removed what is known of it, and that says nothing of the command
	}
	again := w.runAt != 0 && last.GetStartedUnixMs() != w.runAt
	first := w.boot == "" || w.unheard
	if w.unheard = first && last == nil && known(pod) != nil; w.unheard && !booted {
		// An earlier controller saw it run, and this one knows of no run yet: the machine may have booted just now, and the
		// command begins in a moment. Whether that is another run is seen then.
		w.boot = status.GetBootId()
		return
	}
	if first && last != nil && len(pod.Status.ContainerStatuses) > 0 { // with no controller there
		before := pod.Status.ContainerStatuses[0]
		booted = !seen.forked && seen.runs.rebooted(before)
		again = before.State.Running != nil && seen.runs.since(before.State.Running.StartedAt, before.RestartCount) > 0
	}
	if booted && len(pod.Status.ContainerStatuses) > 0 && pod.Status.ContainerStatuses[0].State.Running != nil {
		seen.restarts = 1
	}
	if booted || again {
		w.anew, w.resume = time.Now(), nil
	}
	if booted || again || last.GetEndedUnixMs() != 0 {
		w.stopProber()
	}
	if last != nil && last.GetStartedUnixMs() != w.runAt && (booted || again || !first || known(pod) == nil) { // or an earlier controller said it
		w.event(corev1.EventTypeNormal, eventStarted, "Started container %s", pod.Spec.Containers[0].Name)
	}
	w.boot, w.runAt = status.GetBootId(), last.GetStartedUnixMs()
}

// renew makes the pod's tokens anew when it is time, and says when to look again. After a restart of the
// controller nobody knows how old they are, so it is time then. The files with the pod's labels and annotations
// are written when those have changed, and after a restart as well. So are those with trust bundles, and which files
// the volumes have.
func (w *worker) renew(ctx context.Context, pod *corev1.Pod, machine *clusterpb.Placed) (time.Duration, error) {
	if err := w.refile(ctx, pod, machine); err != nil {
		return 0, err
	}
	bundles, err := w.p.trustBundles()
	if err != nil {
		return 0, err
	}
	if values := mapping.Changing(pod, bundles); len(values) > 0 {
		if now := sum(values); now != w.about {
			if err := w.p.setOwn(ctx, pod, values); err != nil {
				return 0, fmt.Errorf("bring the files with the pod's labels, annotations and trust bundles up to date: %w", err)
			}
			w.about = now
		}
	}
	tokens := mapping.Tokens(pod)
	if len(tokens) == 0 {
		return idle, nil
	}
	if now := time.Now(); !now.Before(w.renewAt) {
		if err := w.p.renewTokens(ctx, pod, tokens); err != nil {
			return 0, fmt.Errorf("renew the pod's tokens: %w", err)
		}
		w.renewAt = renewal(tokens, now)
	}
	return min(idle, time.Until(w.renewAt)), nil
}

// reidentify gives a machine that has its source's identity, or none, that of its pod.
func (w *worker) reidentify(ctx context.Context, agent agentv1.AgentClient, pod *corev1.Pod, machine *clusterpb.Placed, config agentv1.Config) error {
	identity := &agentv1.Identity{
		Token: config.Token, Generation: config.Generation,
		Namespace: config.Pod.Namespace, Name: config.Pod.Name, Uid: config.Pod.UID,
		Hostname: config.Pod.Hostname, Subdomain: config.Pod.Subdomain,
		OnFork: config.OnFork, ForkedFrom: machine.GetLabels()[state.LabelForkedFrom], Address: addressOf(machine),
	}
	for _, alias := range pod.Spec.HostAliases {
		identity.HostAliases = append(identity.HostAliases, &agentv1.HostAlias{Ip: alias.IP, Hostnames: alias.Hostnames})
	}
	answer, err := agent.Reidentify(ctx, identity)
	if err == nil && answer.GetOnForkExit() != 0 { // what it wrote may hold a secret
		err = onForkFailed{fmt.Errorf("the on-fork command ended with %d", answer.GetOnForkExit())}
	}
	return err
}

// clear stops the pod's machine, removes it, and then all else that was the pod's.
func (w *worker) clear(ctx context.Context, pod *corev1.Pod, machine *clusterpb.Placed, grace time.Duration) (time.Duration, error) {
	if machine != nil {
		if wait, err := w.mayRun(ctx, machine); wait || err != nil {
			return idle, err
		}
		stopped := modelpb.Phase_PHASE_STOPPED
		if machine.GetPhase() != stopped || machine.GetWanted() != stopped {
			// While it ends it may still serve, and its readiness says so.
			if seen := (sight{machine: machine}); machine.GetPhase() == modelpb.Phase_PHASE_RUNNING && w.serves(&seen) {
				w.prober.Terminating()
				w.serves(&seen)
				w.keep(pod, machine, &seen)
				w.keepUnprimed(&seen)
				w.tell(seen)
			}
			w.lastWords(ctx, machine)
			return w.stop(ctx, pod, machine, grace)
		}
		w.stopProber()
		w.stopBeside()
		_, err := w.p.Virtax.Machine.Remove(ctx, &machinepb.RemoveRequest{Machine: machine.GetId()})
		if err != nil && !client.Is(err, "no-such-machine") {
			return 0, fmt.Errorf("remove the machine: %w", err)
		}
		chaos.At("delete.after-remove")
		w.log.Info("removed the machine", "machine", machine.GetId())
		w.p.freed(pod)
		return 0, nil // look again: with the answer lost there could be another
	}
	if forksPod(pod) || len(pod.Spec.Containers) == 0 { // or it is not known
		if err := w.p.removePoints(ctx, w.uid); err != nil {
			return 0, err
		}
	}
	if err := w.p.leftovers(ctx, w.uid); err != nil {
		return 0, err
	}
	w.p.dropLog(w.uid)
	// Last, since the pod's name can be given out again after it.
	w.tell(sight{machine: w.last, gone: true, removing: true, runs: w.farewell, beside: w.several.farewell})
	return 0, errDone
}
