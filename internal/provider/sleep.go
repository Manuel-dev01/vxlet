package provider

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	sleeping "github.com/Manuel-dev01/vxlet/internal/idle"
	"github.com/Manuel-dev01/vxlet/internal/inside"
	"github.com/Manuel-dev01/vxlet/internal/mapping"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// This file has the machines of pods hibernated and woken. When, is for the package idle to say; here it is called
// sleeping, since this package has an idle of its own. What a pod is at follows from its machine's phase and its
// condition Hibernated, so a controller that starts anew goes on from there.

// wakeFirst and wakeLast bound the wait before a machine is woken again that could not be.
const wakeFirst, wakeLast = 200 * time.Millisecond, 2 * time.Second

// rouseTime is how long kubectl waits for a pod that sleeps.
const rouseTime = 30 * time.Second

// The reasons of events.
const (
	eventNotAsleep = "FailedHibernate"
	eventNotAwake  = "FailedWake"
)

// wish is what the pod is to do next, until it does. Forgotten by a restart, it is made again when it matters.
type wish int

const (
	toStay wish = iota
	toDoze
	toHibernate
	toWake
)

// slumber is what the worker knows of its pod's sleep.
type slumber struct {
	// With the worker's mu held.
	wish  wish
	state sleeping.State
	runs  bool          // the machine runs, and is not about to hibernate
	ready bool          // the pod serves, whatever is told of it
	since bool          // it slept, and was not ready since
	known bool          // since was taken from the pod's condition
	uses  uint64        // how often it was put to use, and
	open  int           // how many of those go on
	news  chan struct{} // closed at the next change of state, runs or ready
	why   error         // why it could not be woken when that was last tried

	// The worker's own.
	asked bool      // the machine is to hibernate, and has not yet
	slept bool      // its probes go on where they were, and need no start at a random time
	tried time.Time // when it was last tried to wake it, and
	pause time.Duration
}

// is notes how the pod is, and tells those that wait for it. With w.mu held.
func (s *slumber) is(state sleeping.State, runs, ready bool) {
	if s.state == state && s.runs == runs && s.ready == ready {
		return
	}
	s.state, s.runs, s.ready = state, runs, ready
	if s.news != nil {
		close(s.news)
		s.news = nil
	}
}

// changed is closed at the next change. With w.mu held.
func (s *slumber) changed() <-chan struct{} {
	if s.news == nil {
		s.news = make(chan struct{})
	}
	return s.news
}

// slumbers sees to a pod that sleeps, is to sleep or to wake. When there is nothing of that to do it is not done, and the
// worker goes on as with any other pod.
func (w *worker) slumbers(ctx context.Context, pod *corev1.Pod, machine *clusterpb.Placed, seen *sight) (done bool, after time.Duration, err error) {
	if !sleeping.Sleeps(pod) {
		return false, 0, nil
	}
	if sleeping.Orphaned(pod) {
		w.toWake()
	}
	const running, paused, hibernated = modelpb.Phase_PHASE_RUNNING, modelpb.Phase_PHASE_PAUSED, modelpb.Phase_PHASE_HIBERNATED
	s := &w.slumber
	phase, wanted := machine.GetPhase(), machine.GetWanted()
	switch {
	case (phase == running || phase == paused) && wanted == hibernated:
		w.asleep(seen)
		return true, idle, nil // an event comes when it is
	case phase == running:
		if s.asked { // and it does not hibernate any more, or did and was woken by somebody else
			s.asked = false
			w.stays(machine)
			if off := machine.GetCalledOff(); off != nil && off.GetDoing() == clusterpb.Doing_DOING_HIBERNATION {
				w.event(corev1.EventTypeWarning, eventNotAsleep, "The machine could not be hibernated: %s", off.GetWhy())
			}
		}
		return w.hibernate(ctx, machine, seen)
	case phase == hibernated && wanted != modelpb.Phase_PHASE_STOPPED:
		s.asked = false
		w.asleep(seen)
		after, err := w.wakes(ctx, machine)
		return true, after, err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	s.is(sleeping.Busy, false, false)
	if phase == modelpb.Phase_PHASE_STOPPED { // and starts from its image, if at all
		s.since, s.known, s.wish = false, true, toStay
	}
	seen.asleep = s.since
	return false, 0, nil
}

// asleep tells that the pod sleeps. Its probes end, and go on from there once it wakes: nothing that the pod does at
// its start is done again.
func (w *worker) asleep(seen *sight) {
	w.stopProber()
	w.restBeside()
	w.unawait()
	w.resume, w.slumber.slept = &inside.Resume{Started: true}, true
	w.poll = firstPoll
	w.mu.Lock()
	s := &w.slumber
	s.since, s.known = true, true
	if s.wish == toWake {
		s.is(sleeping.Busy, false, false)
	} else {
		s.wish = toStay
		s.is(sleeping.Sleeping, false, false)
	}
	w.mu.Unlock()
	seen.started, seen.asleep, seen.message = true, true, "the machine is hibernated, and a connection to the pod's Service wakes it"
	w.tell(*seen)
}

// restBeside is the same for the containers besides the main one.
func (w *worker) restBeside() {
	for _, c := range w.several.companions {
		if c.prober == nil {
			continue // a container that has ended, or it rests already
		}
		started, _, _ := c.prober.Result()
		told := c.told
		c.stop()
		c.resume, c.told = &inside.Resume{Started: started}, told
	}
}

// allReady says whether the whole pod is, and not only its main container.
func allReady(pod *corev1.Pod, seen *sight) bool {
	if !seen.ready {
		return false
	}
	for i, container := range mapping.Besides(pod) {
		if init := i < len(pod.Spec.InitContainers); init && !mapping.IsSidecar(container) {
			continue
		}
		if !seen.beside[container.Name].ready {
			return false
		}
	}
	return true
}

// hibernate has the machine hibernated when the pod is to and is not in use. Otherwise it is not done.
func (w *worker) hibernate(ctx context.Context, machine *clusterpb.Placed, seen *sight) (done bool, after time.Duration, err error) {
	w.mu.Lock()
	s := &w.slumber
	if s.wish != toHibernate {
		w.mu.Unlock()
		return false, 0, nil
	}
	s.wish = toStay
	may := s.open == 0 && !w.removing && w.kill == nil && w.settledDown(machine)
	if may { // whoever puts it to use from now on waits until it has slept and is awake again
		s.since, s.known = true, true
		s.is(sleeping.Sleeping, false, false)
	}
	w.mu.Unlock()
	if !may {
		return false, 0, nil
	}
	if forks := w.p.Forks; forks != nil {
		forks.Leaves(machine.GetId()) // no capture of it begins from now on
		if busy, err := forks.Busy(ctx, machine.GetId()); busy || err != nil {
			w.log.Info("the machine is not hibernated: a point of it is not ready", "machine", machine.GetId(), "error", err)
			w.stays(machine)
			return false, 0, nil
		}
	}
	w.asleep(seen)
	if _, err := w.p.Virtax.Machine.Hibernate(ctx, &machinepb.HibernateRequest{Machine: machine.GetId()}); err != nil {
		w.stays(machine)
		return true, 0, fmt.Errorf("hibernate the machine: %w", err) // the next look tells whether it does all the same
	}
	s.asked = true
	return true, idle, nil
}

// settledDown says that nobody else is at work with the machine. With w.mu held, so that nobody lends it meanwhile.
func (w *worker) settledDown(machine *clusterpb.Placed) bool {
	return w.lent.Load() == 0 && w.mover == nil && machine.Moving == nil && machine.Arriving == nil && !w.sizing.underway() && w.priming.run == nil
}

// stays says that a machine which was to hibernate runs again, and may be captured.
func (w *worker) stays(machine *clusterpb.Placed) {
	if w.p.Forks != nil {
		w.p.Forks.Stays(machine.GetId())
	}
}

// wakes has a hibernated machine woken when somebody waits for the pod.
func (w *worker) wakes(ctx context.Context, machine *clusterpb.Placed) (time.Duration, error) {
	s := &w.slumber
	w.mu.Lock()
	wanted := s.wish == toWake
	w.mu.Unlock()
	if machine.GetWanted() == modelpb.Phase_PHASE_RUNNING { // it is on its way, or waits for room
		if why := machine.GetWaiting(); why != "" {
			w.notAwake(errors.New(why))
		}
		return wakeLast, nil // an event comes when it runs
	}
	if !wanted {
		s.pause = 0
		return idle, nil
	}
	if left := s.pause - time.Since(s.tried); left > 0 {
		return left, nil
	}
	w.stays(machine)
	_, err := w.p.Virtax.Machine.Wake(ctx, &machinepb.WakeRequest{Machine: machine.GetId()})
	if err == nil {
		s.pause = 0
		return wakeFirst, nil
	}
	if client.Is(err, "no-such-machine") {
		return 0, nil
	}
	s.tried, s.pause = time.Now(), min(max(2*s.pause, wakeFirst), wakeLast)
	w.notAwake(client.FromError(err))
	return s.pause, nil
}

// notAwake notes why the machine does not wake, and tells of it once.
func (w *worker) notAwake(why error) {
	w.mu.Lock()
	first := w.slumber.why == nil
	w.slumber.why = why
	w.mu.Unlock()
	if first {
		w.log.Warn("the machine cannot be woken yet", "machine", w.machineID(), "error", why)
		w.event(corev1.EventTypeWarning, eventNotAwake, "The machine cannot be woken yet, and it will be tried again: %v", why)
	}
}

// dozes takes in how a pod is whose machine runs. One that dozes is told to be asleep, though it still serves.
func (w *worker) dozes(pod *corev1.Pod, machine *clusterpb.Placed, seen *sight) {
	if !sleeping.Sleeps(pod) {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	s := &w.slumber
	if !s.known { // since the controller started
		s.since, s.known = sleeping.Asleep(pod), true
	}
	state, ready := sleeping.Busy, allReady(pod, seen)
	settled := w.kill == nil && w.settledDown(machine)
	switch {
	case !ready:
		if s.wish != toWake {
			s.wish = toStay
		}
	case settled && (s.wish == toDoze || s.wish == toHibernate):
		state, s.since = sleeping.Dozing, true
	default:
		s.wish, s.since, s.why = toStay, false, nil
		if settled {
			state = sleeping.Awake
		}
	}
	s.is(state, true, ready)
	if !s.since {
		return
	}
	seen.asleep, seen.ready = true, false
	if state == sleeping.Dozing {
		seen.message = "the pod is not used, and its machine is about to be hibernated"
	}
}

// byUID is the worker of a pod, or nil.
func (p *Provider) byUID(uid types.UID) *worker {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.pods[uid]
}

// Sleepers are the pods that may sleep, and how each is.
func (p *Provider) Sleepers() []sleeping.Pod {
	p.mu.Lock()
	defer p.mu.Unlock()
	var all []sleeping.Pod
	for _, uid := range p.names {
		w := p.pods[uid]
		w.mu.Lock()
		if s := &w.slumber; !w.removing && w.latest.DeletionTimestamp == nil && !ended(w.latest) && sleeping.Sleeps(w.latest) {
			all = append(all, sleeping.Pod{
				Pod: w.latest.DeepCopy(), Machine: w.machine, State: s.state, Uses: s.uses, InUse: s.open > 0, Probes: &w.probes,
			})
		}
		w.mu.Unlock()
	}
	return all
}

// Doze has a pod that is awake told to be asleep.
func (p *Provider) Doze(uid types.UID) { p.wish(uid, sleeping.Awake, toDoze) }

// Hibernate has the machine of a pod that dozes hibernated.
func (p *Provider) Hibernate(uid types.UID) { p.wish(uid, sleeping.Dozing, toHibernate) }

func (p *Provider) wish(uid types.UID, from sleeping.State, to wish) {
	w := p.byUID(uid)
	if w == nil {
		return
	}
	w.mu.Lock()
	if w.slumber.state == from {
		w.slumber.wish = to
	}
	w.mu.Unlock()
	w.wake()
}

// Waken has a pod be ready again that dozes or sleeps.
func (p *Provider) Waken(uid types.UID) {
	if w := p.byUID(uid); w != nil {
		w.toWake()
		w.wake()
	}
}

func (w *worker) toWake() {
	w.mu.Lock()
	defer w.mu.Unlock()
	switch s := &w.slumber; {
	case s.runs: // it does not hibernate then
		s.wish = toStay
	case s.wish != toWake:
		s.wish, s.why = toWake, nil
	}
}

// Rouse wakes a pod and waits until it is ready. It gives the pod's machine.
func (p *Provider) Rouse(ctx context.Context, uid types.UID) (string, error) {
	w := p.byUID(uid)
	if w == nil {
		return "", sleeping.ErrGone
	}
	if !sleeping.Sleeps(w.pod()) { // one that never sleeps, and is a pod of the same Service
		return w.machineID(), nil
	}
	return w.machineID(), w.rouse(ctx, func(s *slumber) bool { return s.ready })
}

// rouse wakes the pod and waits until it is as is says, which is called with w.mu held.
func (w *worker) rouse(ctx context.Context, is func(*slumber) bool) error {
	w.toWake()
	w.wake()
	for {
		w.mu.Lock()
		done, news := is(&w.slumber), w.slumber.changed()
		w.mu.Unlock()
		if done {
			return nil
		}
		select {
		case <-news:
			w.toWake() // it can have begun to hibernate just before it was to wake
		case <-w.unwanted:
			return sleeping.ErrGone
		case <-ctx.Done():
			w.mu.Lock()
			why := w.slumber.why
			w.mu.Unlock()
			if why == nil {
				why = ctx.Err()
			}
			return fmt.Errorf("the pod does not wake: %w", why)
		}
	}
}

// roused gives the machine of a pod that kubectl needs, which is woken when it sleeps. The pod has to be in use, so
// that it does not go to sleep again.
func (w *worker) roused(ctx context.Context, machine *clusterpb.Placed) (*clusterpb.Placed, error) {
	const running, hibernated = modelpb.Phase_PHASE_RUNNING, modelpb.Phase_PHASE_HIBERNATED
	w.mu.Lock()
	asleep := w.slumber.state == sleeping.Sleeping
	w.mu.Unlock()
	if !sleeping.Sleeps(w.pod()) || !asleep && machine.GetPhase() != hibernated && machine.GetWanted() != hibernated {
		return machine, nil
	}
	ctx, cancel := context.WithTimeout(ctx, rouseTime)
	defer cancel()
	if err := w.rouse(ctx, func(s *slumber) bool { return s.runs }); err != nil {
		return nil, err
	}
	return w.p.Virtax.Machine.Get(ctx, &machinepb.GetRequest{Machine: machine.GetId()})
}

// Use keeps a pod awake until end is called.
func (p *Provider) Use(uid types.UID) (end func()) {
	w := p.byUID(uid)
	if w == nil {
		return func() {}
	}
	w.mu.Lock()
	w.slumber.uses++
	w.slumber.open++
	w.mu.Unlock()
	return sync.OnceFunc(func() {
		w.mu.Lock()
		w.slumber.uses++ // so that it counts as used until now
		w.slumber.open--
		w.mu.Unlock()
	})
}

// use is Use by the pod's name.
func (p *Provider) use(namespace, name string) (end func()) {
	if w := p.find(types.NamespacedName{Namespace: namespace, Name: name}); w != nil {
		return p.Use(w.uid)
	}
	return func() {}
}

// inUse is a log that keeps its pod awake until it is closed.
type inUse struct {
	io.ReadCloser
	end func()
}

func (u inUse) Close() error {
	defer u.end()
	return u.ReadCloser.Close()
}
