package provider

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/internal/chaos"
	"github.com/Manuel-dev01/vxlet/internal/forkscale"
	sleeping "github.com/Manuel-dev01/vxlet/internal/idle"
	"github.com/Manuel-dev01/vxlet/internal/mapping"
	"github.com/Manuel-dev01/vxlet/internal/state"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	insidepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/inside"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

const (
	// formTime is how long a fork may run without an identity of its own before it is given up.
	formTime = 30 * time.Second
	// identityTime is how long one try at it may take, with all its calls. The pod's on-fork command has 10 s of it.
	identityTime = 15 * time.Second
	// keptLook is how often a pod that is kept from being Ready is looked at, should nobody say that this is over.
	keptLook = time.Second
)

// ForksChanged has the pods of a ReplicaSet looked at: what they can be started from is another than before.
func (p *Provider) ForksChanged(rs types.UID) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, w := range p.pods {
		w.mu.Lock()
		of := metav1.GetControllerOf(w.latest)
		w.mu.Unlock()
		if of != nil && of.UID == rs {
			w.nudge()
		}
	}
}

// scales says whether the pod is one that scales by fork.
func (w *worker) scales(pod *corev1.Pod) bool { return w.p.Forks != nil && forkscale.Wants(pod) }

// inputs is what a pod that scales by fork gets from outside its template, and nothing for any other.
func (w *worker) inputs(pod *corev1.Pod, objects mapping.Objects, digest string) (forkscale.Now, error) {
	if !w.scales(pod) {
		return forkscale.Now{}, nil
	}
	return forkscale.NowOf(mapping.Input{Pod: pod, Objects: objects, Cluster: w.p.Cluster}, digest, w.p.AgentVersion)
}

// digestNow is the digest that a new pod with this one's image would run, as far as it is known here.
func (w *worker) digestNow(pod *corev1.Pod) string {
	if digest, ok := w.p.digests.Load(pod.Spec.Containers[0].Image); ok {
		return digest.(string)
	}
	if len(pod.Status.ContainerStatuses) > 0 { // an earlier controller fetched it
		_, digest, _ := strings.Cut(pod.Status.ContainerStatuses[0].ImageID, "@")
		return digest
	}
	return ""
}

// offer gives a pod whose probes pass to those who may start others from it. A pod that they do not capture now, or
// not any more, serves from here on.
func (w *worker) offer(pod *corev1.Pod, machine *clusterpb.Placed) {
	var capturing bool
	defer func() { w.serving = w.serving || !capturing }()
	if !w.scales(pod) || machine.GetLabels()[state.LabelInputsHash] == resizedInputs || w.sizing.release != nil { // which it soon has
		return
	}
	objects, err := w.p.objects(pod.Namespace)
	if err == nil {
		var gets forkscale.Now
		if gets, err = w.inputs(pod, objects, w.digestNow(pod)); err == nil {
			capturing = w.p.Forks.Ready(pod, machine, gets)
		}
	}
	if err != nil { // a new pod could not start either, and says so
		w.log.Debug("what a new pod of the ReplicaSet would get is not known", "error", err)
	}
}

// keep has a pod whose probes pass not be Ready while its machine is captured, and says when to look again. No Service
// sends it a request until then, which every fork would go on with. It is not kept for long: the capture goes on after
// that, and so it does of a pod that serves already, when there is none that does not.
func (w *worker) keep(pod *corev1.Pod, machine *clusterpb.Placed, seen *sight) time.Duration {
	if w.serving {
		return idle
	}
	// One that sleeps served before, and so did one that was Ready with an earlier controller.
	served := w.slumber.slept || sleeping.Asleep(pod) || len(pod.Status.ContainerStatuses) > 0 && pod.Status.ContainerStatuses[0].Ready
	if served || !w.scales(pod) || forks(machine) {
		w.serving = true
		return idle
	}
	if !seen.ready {
		return idle
	}
	if w.passed.IsZero() {
		w.passed = time.Now()
	}
	left := w.p.Forks.KeepUnready - time.Since(w.passed)
	if left <= 0 { // counted once, also when the probes fail in between
		w.log.Warn("the pod serves before its capture is over, which may fall into the middle of a request", "machine", machine.GetId())
		w.serving = true
		return idle
	}
	seen.ready, seen.message = false, "its machine is captured before it serves, so that other replicas can start from its memory"
	return min(left, keptLook)
}

// forks says whether a machine was started from a point.
func forks(machine *clusterpb.Placed) bool { return machine.GetLabels()[state.LabelForkedFrom] != "" }

// nascent says whether a machine is a fork that may still have the identity of its source. Until that is
// changed the pod's status does not name the machine, so a controller that starts anew knows as well. The
// machine's configuration is that of its pod before all of it is done, and so it alone would not do.
func nascent(pod *corev1.Pod, machine *clusterpb.Placed) bool {
	config, _ := mapping.AgentConfig(machine)
	return forks(machine) && (!hadMachine(pod) || config.Pod.UID != string(pod.UID))
}

// form makes a fork the pod it is to be. It says so once that is done.
func (w *worker) form(ctx context.Context, pod *corev1.Pod, machine *clusterpb.Placed) (done bool, after time.Duration, err error) {
	waiting := &Waiting{Reason: reasonCreating, Message: "it starts from the memory of another replica"}
	switch phase := machine.GetPhase(); {
	case phase == modelpb.Phase_PHASE_STOPPED && machine.GetWanted() == phase:
		why := "it stopped before it had an identity of its own"
		if off := machine.GetCalledOff(); off != nil {
			why = "its start was called off: " + off.GetWhy()
		}
		return false, 0, w.giveUp(ctx, pod, machine, errors.New(why))
	case phase != modelpb.Phase_PHASE_RUNNING:
		if why := machine.GetWaiting(); why != "" {
			waiting.Message += ": " + why
		}
		w.tell(sight{waiting: waiting})
		return false, idle, nil // an event comes when it runs
	}
	if w.forming.IsZero() {
		w.forming = time.Now()
	}
	w.begun()
	err = w.identify(ctx, pod, machine)
	select {
	case <-w.unwanted:
		return false, 0, nil
	default:
	}
	if err == nil {
		w.log.Info("the fork is the pod now", "machine", machine.GetId(), "took", time.Since(w.forming))
		w.forming, w.poll, w.making = time.Time{}, firstPoll, nil // its stores are filled
		w.mu.Lock()
		w.unformed = false
		w.mu.Unlock()
		w.last = machine
		w.times.Identified = time.Now()
		if !forksPod(pod) {
			w.p.Forks.Forked(pod, machine.GetLabels()[state.LabelPoint], nil)
		}
		return true, 0, nil
	}
	_, refused := errors.AsType[onForkFailed](err)
	if refused || time.Since(w.forming) > w.p.formTime {
		return false, 0, w.giveUp(ctx, pod, machine, err)
	}
	w.log.Debug("the fork has no identity of its own yet", "machine", machine.GetId(), "error", err)
	w.tell(sight{waiting: waiting})
	after, w.poll = w.poll, min(2*w.poll, lastPoll)
	return false, after, nil
}

// doomed is a fork that failed: from which point, and why.
type doomed struct {
	point string
	why   error
}

// giveUp has a fork removed that never became its pod.
func (w *worker) giveUp(ctx context.Context, pod *corev1.Pod, machine *clusterpb.Placed, why error) error {
	w.doomed = &doomed{machine.GetLabels()[state.LabelPoint], why}
	return w.unmake(ctx, pod, machine)
}

// unmake removes the fork that failed, if it is still there, and says why it is gone. The pod is started anew
// after it. Until all of this is done, nothing else is done with the pod but to delete it.
func (w *worker) unmake(ctx context.Context, pod *corev1.Pod, machine *clusterpb.Placed) error {
	if machine != nil {
		if err := w.destroy(ctx, machine.GetId()); err != nil {
			return fmt.Errorf("remove the fork that failed: %w", err)
		}
	}
	w.has("")
	w.drop()
	was := w.doomed
	w.doomed, w.forming, w.poll = nil, time.Time{}, firstPoll
	if _, other := errors.AsType[unfilled](was.why); other {
		was.why = fmt.Errorf("%w: %w", context.Canceled, was.why) // which is held against nobody
	}
	if forksPod(pod) { // nobody else counts its failures, so it is for the worker to wait after each
		err := fmt.Errorf("the fork failed: %w", was.why)
		w.tell(sight{waiting: waitingFor(err)})
		return err
	}
	w.p.Forks.Forked(pod, was.point, was.why)
	return nil
}

// part says once that the pod is deleted or has ended, to those that may wait for it.
func (w *worker) part(pod *corev1.Pod) {
	if !w.parted && w.scales(pod) {
		w.p.Forks.Gone(pod)
	}
	w.parted = true
}

// forkFailed is a failure of the steps in which a fork differs from a cold start. Only these say something of
// the point: the others would have failed as well without it.
type forkFailed struct{ error }

func (f forkFailed) Unwrap() error { return f.error }

// onForkFailed is the failure of a pod's on-fork command. It is not run again in the same machine,
// unless another controller goes on with that.
type onForkFailed struct{ error }

// identify gives a fork the variables, files and configuration of its pod, and then its identity. It can be cut
// off anywhere, since a fork that does not get there is removed.
func (w *worker) identify(ctx context.Context, pod *corev1.Pod, machine *clusterpb.Placed) error {
	ctx, cancel := context.WithTimeout(ctx, identityTime)
	defer cancel()
	ctx, stop := w.whileWanted(ctx, pod)
	defer stop(nil)
	if config, _ := mapping.AgentConfig(machine); config.Pod.UID != string(pod.UID) {
		making := w.making
		if making == nil { // a controller before this one made the machine
			image, err := w.fetch(ctx, pod)
			if err != nil {
				return err
			}
			if digest := machine.GetLabels()[state.LabelImage]; digest != "" { // its name may stand for another by now
				w.image = digest
			}
			objects, err := w.p.objects(pod.Namespace)
			if err != nil {
				return err
			}
			if making, err = w.make(ctx, pod, mapping.Input{Objects: objects, Image: image.GetSays()}); err != nil {
				return err
			}
		}
		stores, err := w.filled(ctx, making)
		if err != nil {
			if ctx.Err() == nil {
				w.drop() // and make them again
			}
			return unfilled{err}
		}
		environment, err := making.plan.Environment(stores)
		if err != nil {
			return err
		}
		services, err := making.plan.ForkServices(machine)
		if err != nil {
			return err
		}
		// The services come last: that they are the pod's says that all of this is done.
		if err := w.setEnvironment(ctx, machine, environment); err != nil {
			w.p.forgetStores(err, stores) // one may be gone
			w.drop()
			return fmt.Errorf("its variables and files: %w", err)
		}
		if _, err := w.p.Virtax.Inside.Services(ctx, &insidepb.ServicesRequest{Machine: machine.GetId(), Services: services}); err != nil {
			return fmt.Errorf("the agent's configuration: %w", err)
		}
		chaos.At("fork.after-services")
		if machine.Inside == nil {
			machine.Inside = &modelpb.Inside{}
		}
		machine.Inside.Environment, machine.Inside.Services = environment, services
	}
	config, ok := mapping.AgentConfig(machine)
	if !ok {
		return errors.New("the machine has no agent of vxlet's")
	}
	agent := agentv1.NewAgentClient(w.p.Virtax.GuestConn(machine.GetId(), agentv1.ServiceName))
	return w.reidentify(ctx, agent, pod, machine, config)
}

// made is what a pod's machine is made with.
type made struct {
	plan *mapping.Plan
	done chan struct{} // closed when the secret stores are filled, or that has failed
	// These are set by then.
	stores  map[string]string // the ids of the stores, by name
	renewAt time.Time
	err     error
}

// fillTime is how long the secret stores of a pod may take to be filled.
const fillTime = time.Minute

// make plans the pod's machine, and begins to fill the secret stores that it needs.
func (w *worker) make(ctx context.Context, pod *corev1.Pod, in mapping.Input) (*made, error) {
	in.Pod, in.Cluster, in.AgentToken = pod, w.p.Cluster, rand.Text()
	in.Largest = w.p.largestWorker(ctx)
	var err error
	if in.ClaimDisks, err = w.p.claimDisks(ctx, pod); err != nil {
		return nil, err
	}
	plan, err := mapping.New(in)
	if err != nil {
		return nil, err
	}
	w.drop()
	making := &made{plan: plan, done: make(chan struct{}), stores: map[string]string{}}
	w.making = making
	go func() {
		defer close(making.done)
		// Not cut off when the pod is deleted: a store could then be made after the look for what is left.
		ctx, cancel := context.WithTimeout(w.p.ctx, fillTime)
		defer cancel()
		making.err = w.p.fillStores(ctx, pod, making)
	}()
	return making, nil
}

func (p *Provider) fillStores(ctx context.Context, pod *corev1.Pod, making *made) (err error) {
	plan := making.plan
	for _, store := range plan.Stores {
		if store.Name != plan.PodStore {
			making.stores[store.Name], err = p.sharedStore(ctx, store)
		} else {
			for _, token := range plan.Tokens {
				if store.Data[token.Entry], err = p.token(ctx, pod, token); err != nil {
					return err
				}
			}
			making.renewAt = renewal(plan.Tokens, time.Now())
			making.stores[store.Name], err = p.fill(ctx, store)
		}
		if err != nil {
			return fmt.Errorf("the secret store %s: %w", store.Name, err)
		}
	}
	return nil
}

// filled waits for the secret stores, and gives their ids by name.
func (w *worker) filled(ctx context.Context, making *made) (map[string]string, error) {
	select {
	case <-making.done:
	case <-w.unwanted:
		return nil, errUnwanted
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if making.err == nil {
		w.renewAt = making.renewAt
	}
	return making.stores, making.err
}

// drop forgets what the pod's machine was to be made with, once nothing is done for it any more.
func (w *worker) drop() {
	if w.making != nil {
		<-w.making.done
		w.making = nil
	}
}

// unfilled is a failure that has nothing to do with the fork that waits for its stores.
type unfilled struct{ error }

func (u unfilled) Unwrap() error { return u.error }

// forgetStores is for a call that failed because a store that it names is not there after all.
func (p *Provider) forgetStores(err error, stores map[string]string) {
	if client.Is(err, "no-such-store") || client.Is(err, "no-such-secret") {
		for name := range stores {
			p.stores.forget(name)
		}
	}
}

// lentLook is how often to look whether a machine that is to stop is still being captured for a pod.
const lentLook = 20 * time.Millisecond

// release lets a capture of a machine that is to stop come to its end, in the background. It gives what is
// closed then, and nil when there is nothing to wait for.
func (w *worker) release(pod *corev1.Pod, machine *clusterpb.Placed) chan struct{} {
	if w.p.Forks == nil {
		return nil
	}
	released := make(chan struct{})
	go func() {
		defer w.wake()
		defer close(released)
		w.p.Forks.Leaves(machine.GetId())
		lent := w.lent.Load() > 0
		for until := time.Now().Add(forkscale.ReleaseTime); w.lent.Load() > 0 && time.Now().Before(until); {
			if !sleep(w.p.ctx, lentLook) {
				return
			}
		}
		if lent {
			w.p.Forks.Captured() // the point may be younger than the last list of them
		}
		_ = w.p.Forks.Release(w.p.ctx, machine.GetId()) // only when this controller ends
	}()
	return released
}
