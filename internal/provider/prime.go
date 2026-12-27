package provider

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/Manuel-dev01/vxlet/internal/forkscale"
	sleeping "github.com/Manuel-dev01/vxlet/internal/idle"
	"github.com/Manuel-dev01/vxlet/internal/metrics"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
)

// This file has forks primed: a command of the pod's, such as one request to its application, runs in each fork before a
// user's request does, and touches the memory that a request needs. It never fails a fork. Whether a pod was primed is
// its condition Primed, which is told together with its being Ready, so a controller that starts anew knows.

const (
	// primesAtOnce is how many forks are primed at a time on one worker. On a nested server the pages of all machines
	// are mapped one after another, so with more of them all would be ready late, and none early.
	primesAtOnce = 2
	// primeTime is how long the command may run.
	primeTime = 30 * time.Second
	// primeWait is how long a pod that is not Ready waits for its turn.
	primeWait = 30 * time.Second
	// primeAnswer is how long the cluster may take to say that it has ended a command whose time was over.
	primeAnswer = time.Second
)

// Primed is the condition of a pod that has a prime command and was forked: True when the command went well, False with a
// reason when it did not, and Unknown until then.
const Primed corev1.PodConditionType = "vxlet.dev/Primed"

// The reasons of events about it. Those of the condition are the outcomes below.
const (
	eventPrimeFailed  = "PrimeFailed"
	eventPrimeSkipped = "PrimeSkipped"
	eventPrimeIgnored = "PrimeIgnored"
	eventPrimeWhen    = "UnknownPrimeWhen"
)

// primeReasons are the reasons of the condition, by outcome.
var primeReasons = map[metrics.PrimeOutcome]string{
	metrics.PrimeFailed: "CommandFailed", metrics.PrimeLate: "CommandTooSlow", metrics.PrimeSkipped: "NoTurnInTime",
}

const (
	primeWaits    = "Waiting"
	primeNoMemory = "StartedAgain"
)

// priming is what the worker knows of its pod's prime. It is for the worker's own goroutine.
type priming struct {
	looked bool            // it was worked out what is wanted
	wanted forkscale.Prime // without a command once that is over, and for a pod that is not to be primed
	run    *primeRun       // the command that waits for its turn or runs
}

// primeRun is one prime from when it asks for its turn.
type primeRun struct {
	cancel func()
	done   chan struct{} // closed once end is there
	end    primeEnd
}

// primeEnd is how it went.
type primeEnd struct {
	asked, began, over time.Time // began is zero when it had no turn
	outcome            metrics.PrimeOutcome
	why                string
}

// primeAsked tells of what a pod asks for about its priming and does not get. It is called when its machine is made.
func (w *worker) primeAsked(pod *corev1.Pod) {
	prime, unknown := forkscale.PrimeOf(pod)
	switch {
	case prime.Command == "":
	case !w.scales(pod) && !forksPod(pod):
		w.event(corev1.EventTypeWarning, eventPrimeIgnored,
			"%s is not run: it is for pods that start from the memory of another, so it needs a Deployment with %s: fork", forkscale.AnnotationPrime, forkscale.AnnotationScale)
	case unknown != nil:
		w.event(corev1.EventTypeWarning, eventPrimeWhen, "%v. It is taken for %s", unknown, forkscale.PrimeBeforeReady)
	}
}

// served says whether a pod was Ready before now, as Kubernetes knows it. One that sleeps was.
func (w *worker) served(pod *corev1.Pod) bool {
	return w.slumber.slept || sleeping.Asleep(pod) || len(pod.Status.ContainerStatuses) > 0 && pod.Status.ContainerStatuses[0].Ready
}

// toPrime is the prime that a pod is still to get. A replica that started from its image has touched its own memory.
func (w *worker) toPrime(pod *corev1.Pod, machine *clusterpb.Placed) forkscale.Prime {
	prime, _ := forkscale.PrimeOf(pod)
	if prime.Command == "" || !forks(machine) {
		return forkscale.Prime{}
	}
	told, served := conditionIn(pod, Primed), w.served(pod)
	if told != nil && told.Status != corev1.ConditionUnknown || told == nil && served {
		return forkscale.Prime{} // it was, or it serves and nobody said that it still is to be
	}
	prime.Behind = prime.Behind || served
	return prime
}

// prime has a fork primed once its probes pass for the first time, and keeps it from being Ready until then unless it is
// to be primed behind that. It is kept for as long as the queue and the command may take, and no longer.
func (w *worker) prime(pod *corev1.Pod, machine *clusterpb.Placed, seen *sight) {
	p := &w.priming
	if !p.looked {
		p.looked, p.wanted = true, w.toPrime(pod, machine)
	}
	if p.wanted.Command == "" {
		return
	}
	if !seen.forked {
		w.unprimed(seen)
		return
	}
	if p.run == nil {
		if !seen.ready {
			return
		}
		p.run = w.startPrime(machine, p.wanted)
	}
	select {
	case <-p.run.done:
		if w.p.ctx.Err() == nil {
			w.primeOver(seen)
			return
		}
		w.keepUnprimed(seen) // it ended because this controller does, and the next one goes on
	default:
		seen.primed = &corev1.PodCondition{Status: corev1.ConditionUnknown, Reason: primeWaits, Message: "its " + forkscale.AnnotationPrime + " command runs, or waits for its turn"}
		w.keepUnprimed(seen)
	}
}

// keepUnprimed has a pod not be Ready that is to be primed first.
func (w *worker) keepUnprimed(seen *sight) {
	if p := w.priming.wanted; p.Command != "" && !p.Behind && seen.ready {
		seen.ready, seen.message = false, "its "+forkscale.AnnotationPrime+" command runs before it serves, or waits for its turn"
	}
}

// unprimed is for a pod that is not primed any more, since its container was started again and has no memory of another.
func (w *worker) unprimed(seen *sight) {
	if w.priming.wanted.Command == "" {
		return
	}
	w.unprime()
	w.priming.wanted = forkscale.Prime{}
	seen.primed = &corev1.PodCondition{Status: corev1.ConditionFalse, Reason: primeNoMemory, Message: "the container was started again before it was primed, and does not have the memory of another any more"}
}

// unprime ends a prime that is under way. What the command has done so far stays.
func (w *worker) unprime() {
	if run := w.priming.run; run != nil {
		run.cancel()
		<-run.done
		w.priming.run = nil
	}
}

// startPrime has the command run once it is its turn.
func (w *worker) startPrime(machine *clusterpb.Placed, prime forkscale.Prime) *primeRun {
	ctx, cancel := context.WithCancel(w.p.ctx)
	run := &primeRun{cancel: cancel, done: make(chan struct{}), end: primeEnd{asked: time.Now()}}
	go func() {
		defer w.wake()
		defer close(run.done)
		defer cancel()
		w.p.runPrime(ctx, machine, prime, &run.end)
		run.end.over = time.Now()
	}()
	return run
}

func (p *Provider) runPrime(ctx context.Context, machine *clusterpb.Placed, prime forkscale.Prime, end *primeEnd) {
	atMost := p.primeWait
	if prime.Behind {
		atMost = 0 // it serves already, and nobody waits for this
	}
	free, turn := p.primes.turn(ctx, machine.GetOn(), atMost)
	if !turn {
		end.outcome = metrics.PrimeSkipped
		end.why = fmt.Sprintf("it had no turn within %v, as %d forks at a time are primed on a server", p.primeWait, primesAtOnce)
		return
	}
	defer free()
	end.began = time.Now()
	why, err := forkscale.Shell(ctx, p.Virtax, machine.GetId(), prime.Command, p.primeTime, primeAnswer)
	if err != nil {
		why = fmt.Sprintf("it is not known how it ended: %v", client.FromError(err))
	}
	switch end.why = why; {
	case why == "":
		end.outcome = metrics.PrimeOK
	case time.Since(end.began) >= p.primeTime:
		end.outcome, end.why = metrics.PrimeLate, fmt.Sprintf("it had not ended after %v", p.primeTime)
	default:
		end.outcome = metrics.PrimeFailed
	}
}

// primeOver takes in how a prime went. However it did, nothing keeps the pod from being Ready any more.
func (w *worker) primeOver(seen *sight) {
	end := w.priming.run.end
	w.priming.run, w.priming.wanted = nil, forkscale.Prime{}
	w.times.Priming, w.times.Primed, w.times.Prime = end.began, end.over, string(end.outcome)
	w.wasPrimed()
	w.p.Metrics.Primed(end.outcome, end.over.Sub(end.asked))
	if end.outcome == metrics.PrimeOK {
		w.log.Info("the fork is primed", "waited", end.began.Sub(end.asked), "took", end.over.Sub(end.began))
		seen.primed = &corev1.PodCondition{Status: corev1.ConditionTrue}
		return
	}
	w.log.Warn("the fork is not primed", "why", end.why)
	seen.primed = &corev1.PodCondition{Status: corev1.ConditionFalse, Reason: primeReasons[end.outcome], Message: end.why}
	reason, what := eventPrimeFailed, "failed"
	if end.outcome == metrics.PrimeSkipped {
		reason, what = eventPrimeSkipped, "was not run"
	}
	w.event(corev1.EventTypeWarning, reason, "The %s command %s: %s. The pod serves all the same, and its first request may be slow", forkscale.AnnotationPrime, what, end.why)
}

// conditionIn is a condition of a pod, or nil.
func conditionIn(pod *corev1.Pod, kind corev1.PodConditionType) *corev1.PodCondition {
	i := slices.IndexFunc(pod.Status.Conditions, func(c corev1.PodCondition) bool { return c.Type == kind })
	if i < 0 {
		return nil
	}
	return &pod.Status.Conditions[i]
}

// tellPrimed puts the condition Primed into a status.
func tellPrimed(status *corev1.PodStatus, is corev1.PodCondition, generation int64, now metav1.Time) {
	is.Type, is.ObservedGeneration, is.LastTransitionTime = Primed, generation, now
	i := slices.IndexFunc(status.Conditions, func(c corev1.PodCondition) bool { return c.Type == Primed })
	if i < 0 {
		status.Conditions = append(status.Conditions, is)
		return
	}
	if old := status.Conditions[i]; old.Status == is.Status {
		is.LastTransitionTime = old.LastTransitionTime
	}
	status.Conditions[i] = is
}

// PrimeOf is how the priming of a pod stands, in a word for a table, and since when. It is empty for a pod that has none.
func PrimeOf(pod *corev1.Pod) (state string, since time.Time) {
	is := conditionIn(pod, Primed)
	if is == nil {
		return "", time.Time{}
	}
	state = "waiting"
	switch is.Status {
	case corev1.ConditionTrue:
		state = string(metrics.PrimeOK)
	case corev1.ConditionFalse:
		state = "no"
		for outcome, reason := range primeReasons {
			if reason == is.Reason {
				state = string(outcome)
			}
		}
	}
	return state, is.LastTransitionTime.Time
}

// primes is the queue for the prime commands of each worker. It is only in memory: after a restart those that still
// want a turn ask again.
type primes struct {
	mu      sync.Mutex
	waiting []*primeTurn
	running map[string]int           // by worker
	forming map[types.UID]formingOne // the forks that have no identity yet, which go first
}

type primeTurn struct {
	on      string
	behind  bool // its pod is Ready already
	granted chan struct{}
	runs    bool
}

type formingOne struct {
	on    string    // its worker, and empty while that is not known: it can be any
	until time.Time // when nobody waits for it any more
}

// turn waits until a command may run on a worker, for at most as long as atMost says; without a limit when that is 0.
// free is to be called when the command has ended.
func (q *primes) turn(ctx context.Context, on string, atMost time.Duration) (free func(), ok bool) {
	one := &primeTurn{on: on, behind: atMost == 0, granted: make(chan struct{})}
	q.mu.Lock()
	q.waiting = append(q.waiting, one)
	q.next()
	q.mu.Unlock()
	var over <-chan time.Time
	if atMost > 0 {
		timer := time.NewTimer(atMost)
		defer timer.Stop()
		over = timer.C
	}
	select {
	case <-one.granted:
	case <-ctx.Done():
	case <-over:
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if !one.runs {
		q.waiting = slices.DeleteFunc(q.waiting, func(other *primeTurn) bool { return other == one })
		return nil, false
	}
	return func() {
		q.mu.Lock()
		defer q.mu.Unlock()
		q.running[on]--
		q.next()
	}, true
}

// next gives turns to those who can have one, first to the pods that are not Ready. With q.mu held.
func (q *primes) next() {
	now := time.Now()
	for _, behind := range []bool{false, true} {
		for _, one := range q.waiting {
			if one.behind != behind || q.running[one.on] >= primesAtOnce || q.busy(one.on, now) {
				continue
			}
			if q.running == nil {
				q.running = map[string]int{}
			}
			q.running[one.on]++
			one.runs = true
			close(one.granted)
		}
		q.waiting = slices.DeleteFunc(q.waiting, func(one *primeTurn) bool { return one.runs })
	}
}

// busy says whether a fork without an identity is on a worker, or may come to be there. With q.mu held.
func (q *primes) busy(on string, now time.Time) bool {
	for _, one := range q.forming {
		if (one.on == on || one.on == "") && now.Before(one.until) {
			return true
		}
	}
	return false
}

// forms says that a pod is a fork without an identity of its own. The primes of its worker wait for it, but not for longer
// than atMost: it may itself wait, as for room.
func (q *primes) forms(pod types.UID, on string, atMost time.Duration) {
	q.mu.Lock()
	defer q.mu.Unlock()
	one, there := q.forming[pod]
	if !there {
		if q.forming == nil {
			q.forming = map[types.UID]formingOne{}
		}
		one.until = time.Now().Add(atMost)
		time.AfterFunc(atMost, q.look)
	}
	moved := there && one.on != on
	one.on = on
	q.forming[pod] = one
	if moved {
		q.next()
	}
}

// formed says that a pod is no such fork, or none any more.
func (q *primes) formed(pod types.UID) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if _, there := q.forming[pod]; there {
		delete(q.forming, pod)
		q.next()
	}
}

func (q *primes) look() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.next()
}
