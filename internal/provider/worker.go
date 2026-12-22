package provider

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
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
	// callTime is how long one step may take. Images can be large.
	callTime = 15 * time.Minute
	// defaultGrace is for a pod that does not say how long it takes to stop.
	defaultGrace = 30 * time.Second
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
	removing bool
	unwanted chan struct{} // closed once removing is true
	grace    time.Duration
	machine  string         // virtax's id, once known
	failed   *inside.Failed // what the prober says of a container that has to be killed

	// The rest is for the worker's own goroutine.
	last    *clusterpb.Placed // the machine as last seen
	image   string            // the pod's image by digest, when this controller fetched it
	renewAt time.Time
	poll    time.Duration

	// The run of the container, as far as this controller knows it.
	boot      string         // the guest's boot, and
	runs      uint32         // how often its command was started again in it, when it was last asked
	anew      time.Time      // when the container was seen to run anew, if it was
	resume    *inside.Resume // what was known of it before there was a prober
	started   chan error     // how its postStart hook ended
	prober    *inside.Prober
	endProber func()

	halt halt
	kill *kill // set while the container is stopped to be started again
	// ended is when it ended, while it waits to be started again.
	ended     time.Time
	crashes   crashes
	crashWait time.Duration
}

func newWorker(p *Provider, pod *corev1.Pod) *worker {
	return &worker{
		p: p, uid: pod.UID, latest: pod.DeepCopy(), woken: make(chan struct{}, 1),
		unwanted: make(chan struct{}), poll: firstPoll, resume: known(pod),
		log: p.Log.With("pod", nameOf(pod), "uid", pod.UID),
	}
}

// wake has the worker take a step soon.
func (w *worker) wake() {
	select {
	case w.woken <- struct{}{}:
	default: // it will look anyway
	}
}

func (w *worker) update(pod *corev1.Pod) {
	w.mu.Lock()
	status := w.latest.Status // the worker knows better
	w.latest = pod.DeepCopy()
	w.latest.Status = status
	w.mu.Unlock()
	w.wake()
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
	w.mu.Lock()
	if len(w.latest.Spec.Containers) == 0 { // all that is known of the pod is its name
		w.mu.Unlock()
		return
	}
	seen.image = w.image
	status := podStatus(w.latest, w.p.Cluster.HostIP, metav1.Now(), seen)
	if w.told && equality.Semantic.DeepEqual(status, w.latest.Status) {
		w.mu.Unlock()
		return
	}
	if status.Phase != w.latest.Status.Phase {
		w.log.Info("phase", "was", w.latest.Status.Phase, "is", status.Phase, "machine", w.machine)
	}
	w.latest.Status = status
	w.told = false
	pod := w.latest.DeepCopy()
	w.mu.Unlock()

	if w.p.tell(pod) {
		w.mu.Lock()
		w.told = true
		w.mu.Unlock()
	}
}

func (w *worker) run(ctx context.Context) {
	defer w.stopProber()
	retry := firstRetry
	for ctx.Err() == nil {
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
		timer := time.NewTimer(after)
		select {
		case <-ctx.Done():
		case <-w.woken:
		case <-timer.C:
		}
		timer.Stop()
	}
}

// step does what is next for the pod, and says when to look again.
func (w *worker) step(ctx context.Context) (time.Duration, error) {
	w.mu.Lock()
	pod, removing, grace := w.latest.DeepCopy(), w.removing, w.grace
	w.mu.Unlock()

	machine, err := w.find(ctx)
	if err != nil {
		return 0, fmt.Errorf("look for the machine: %w", err)
	}
	if machine != nil {
		w.last = machine
	}
	if removing {
		return w.clear(ctx, pod, machine, grace)
	}
	if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
		w.stopProber()
		return idle, nil // it stays as it ended until it is deleted
	}
	if machine == nil {
		if w.last != nil || hadMachine(pod) {
			w.stopProber()
			w.log.Warn("the machine is gone")
			w.tell(sight{gone: true})
			return idle, nil
		}
		w.tell(sight{})
		err := w.create(ctx, pod)
		if errors.Is(err, errUnwanted) {
			return 0, nil
		}
		if err != nil {
			w.tell(sight{waiting: waitingFor(err)})
			return 0, err
		}
		return 0, nil
	}
	return w.watch(ctx, pod, machine)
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

// create makes the pod's machine from its image.
func (w *worker) create(ctx context.Context, pod *corev1.Pod) error {
	if err := mapping.Supported(pod); err != nil {
		return err // before an image is fetched for nothing
	}
	image, err := w.fetch(ctx, pod)
	if err != nil {
		return err
	}
	if digest := image.GetLabels()[state.LabelImageDigest]; digest != "" {
		w.image = image.GetLabels()[state.LabelImage] + "@" + digest
	}
	select {
	case w.p.creating <- struct{}{}:
		defer func() { <-w.p.creating }()
	case <-w.unwanted:
		return errUnwanted
	case <-ctx.Done():
		return ctx.Err()
	}
	objects, err := w.p.objects(pod.Namespace)
	if err != nil {
		return err
	}
	root, err := w.root(ctx, pod, image)
	if err != nil {
		return fmt.Errorf("the root disk: %w", err)
	}
	plan, err := mapping.New(mapping.Input{
		Pod: pod, Objects: objects, Cluster: w.p.Cluster, Image: image.GetSays(), RootDisk: root, AgentToken: rand.Text(),
	})
	if err != nil {
		return err
	}
	stores := map[string]string{}
	for _, store := range plan.Stores {
		if store.Name != plan.PodStore {
			stores[store.Name], err = w.p.sharedStore(ctx, store)
		} else {
			for _, token := range plan.Tokens {
				if store.Data[token.Entry], err = w.p.token(ctx, pod, token); err != nil {
					return err
				}
			}
			w.renewAt = renewal(plan.Tokens, time.Now())
			stores[store.Name], err = w.p.fill(ctx, store)
		}
		if err != nil {
			return fmt.Errorf("the secret store %s: %w", store.Name, err)
		}
	}
	request, err := plan.Request(stores)
	if err != nil {
		return err
	}
	machine, err := w.p.Virtax.Machine.Create(ctx, request)
	if err != nil {
		if client.Is(err, "no-such-store") || client.Is(err, "no-such-secret") {
			for name := range stores {
				w.p.stores.forget(name)
			}
		}
		return fmt.Errorf("the machine: %w", err)
	}
	for _, warning := range plan.Warnings {
		w.log.Warn("not as on another node", "warning", warning)
	}
	w.log.Info("made the machine", "machine", machine.GetId())
	w.event(corev1.EventTypeNormal, eventCreated, "Created machine %s", machine.GetId())
	w.has(machine.GetId())
	return nil
}

// fetch waits for the pod's image, for as long as the pod is wanted. The steps after it are short and are
// not cut off: a change whose answer nobody waits for can still be made, after the look for what is left.
func (w *worker) fetch(ctx context.Context, pod *corev1.Pod) (*modelpb.Disk, error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	go func() {
		select {
		case <-w.unwanted:
			cancel(errUnwanted)
		case <-ctx.Done():
		}
	}()
	image, err := w.p.Image(ctx, pod, &pod.Spec.Containers[0])
	if err != nil && context.Cause(ctx) == errUnwanted {
		return nil, errUnwanted
	}
	return image, err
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
	return objects, nil
}

// root is the pod's own disk, a copy of its image's.
func (w *worker) root(ctx context.Context, pod *corev1.Pod, image *modelpb.Disk) (string, error) {
	name := state.RootName(string(pod.UID))
	want := state.ForPod(w.p.Cluster.Name, state.RolePod, state.Pod{
		UID: string(pod.UID), Namespace: pod.Namespace, Name: pod.Name, Run: pod.Labels[state.LabelRun],
	})
	list, err := w.p.Virtax.Disk.List(ctx, &diskpb.ListRequest{Matching: &modelpb.Matching{Name: &name, Labels: want}})
	if err != nil {
		return "", err
	}
	disks := slices.DeleteFunc(list.GetDisks(), func(d *modelpb.Disk) bool { return d.Failed != nil }) // removed with the pod
	var id string
	if len(disks) > 0 {
		id = disks[0].GetId()
	} else {
		disk, err := w.p.Virtax.Disk.Copy(ctx, &diskpb.CopyRequest{
			Disk: image.GetId(), Described: &modelpb.Described{Name: &name, Labels: &modelpb.Labels{Labels: want}},
		})
		if err != nil {
			return "", err
		}
		id = disk.GetId()
	}
	_, err = w.p.Virtax.DiskReady(ctx, id)
	return id, err
}

// watch sees to a machine that is there.
func (w *worker) watch(ctx context.Context, pod *corev1.Pod, machine *clusterpb.Placed) (time.Duration, error) {
	seen := sight{machine: machine}
	switch machine.GetPhase() {
	case modelpb.Phase_PHASE_RUNNING:
		var after time.Duration
		var err error
		if w.kill != nil {
			after, err = w.stop(ctx, pod, machine, w.kill.grace)
			w.serves(&seen)
		} else {
			after, err = w.serve(ctx, pod, machine, &seen)
		}
		w.tell(seen)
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
		w.boot, w.runs, w.anew, w.resume = "", 0, time.Time{}, nil
		if w.kill != nil {
			seen.why = w.kill.why
		}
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
	seen.started, seen.ready, seen.message = w.prober.Result()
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
	config, ok := agentConfig(machine)
	if !ok {
		seen.message = "the machine has no agent of vxlet's"
		return idle, nil
	}
	agent := agentv1.NewAgentClient(w.p.Virtax.GuestConn(machine.GetId(), agentv1.ServiceName))
	call, cancel := context.WithTimeout(ctx, agentTime)
	defer cancel()
	status, err := agent.Status(call, &agentv1.StatusRequest{})
	if boot, runs := status.GetBootId(), status.GetMainRestarts(); err == nil && (boot != w.boot || runs != w.runs) {
		if w.boot != "" { // the container runs anew, without this controller's doing
			w.anew, w.resume, seen.restarts = time.Now(), nil, 1
			if boot == w.boot && runs > w.runs {
				seen.restarts = int32(runs - w.runs)
			}
		}
		w.stopProber() // and what it said of the run before
		w.boot, w.runs = boot, runs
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
			if _, err := agent.ApplyServices(call, table); err != nil {
				return soon("the Services could not be applied: %v", err)
			}
		}
	}
	if !status.GetReidentified() {
		if err := w.reidentify(call, agent, pod, machine, config); err != nil {
			return soon("the pod has no identity of its own yet: %v", err)
		}
	} else if why := status.GetNotReady(); why != "" {
		return soon("%s", why)
	}
	w.poll = firstPoll

	if w.prober == nil {
		done, err := w.postStart(pod, machine)
		if err != nil {
			w.event(corev1.EventTypeWarning, eventPostStart, "PostStartHook failed: %v", err)
			return w.killed(ctx, pod, machine, "its postStart hook failed", nil)
		}
		if !done {
			seen.message = "the postStart hook has not ended yet"
			return w.renew(ctx, pod)
		}
		w.startProber(pod, machine)
	}
	w.serves(seen)
	return w.renew(ctx, pod)
}

// renew makes the pod's tokens anew when it is time, and says when to look again. After a restart of the
// controller nobody knows how old they are, so it is time then.
func (w *worker) renew(ctx context.Context, pod *corev1.Pod) (time.Duration, error) {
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
	if err == nil && answer.GetOnForkExit() != 0 {
		err = fmt.Errorf("the on-fork command ended with %d: %s", answer.GetOnForkExit(), answer.GetOnForkOutput())
	}
	return err
}

// agentConfig is what the agent of a machine is configured with. Its token is kept nowhere else.
func agentConfig(machine *clusterpb.Placed) (config agentv1.Config, ok bool) {
	for _, service := range machine.GetInside().GetServices() {
		if service.GetService() == agentv1.ServiceName {
			return config, json.Unmarshal([]byte(service.GetConfig()), &config) == nil
		}
	}
	return config, false
}

// clear stops the pod's machine, removes it, and then all else that was the pod's.
func (w *worker) clear(ctx context.Context, pod *corev1.Pod, machine *clusterpb.Placed, grace time.Duration) (time.Duration, error) {
	if machine != nil {
		stopped := modelpb.Phase_PHASE_STOPPED
		if machine.GetPhase() != stopped || machine.GetWanted() != stopped {
			// While it ends it may still serve, and its readiness says so.
			if seen := (sight{machine: machine}); machine.GetPhase() == modelpb.Phase_PHASE_RUNNING && w.serves(&seen) {
				w.prober.Terminating()
				w.serves(&seen)
				w.tell(seen)
			}
			return w.stop(ctx, pod, machine, grace)
		}
		w.stopProber()
		_, err := w.p.Virtax.Machine.Remove(ctx, &machinepb.RemoveRequest{Machine: machine.GetId()})
		if err != nil && !client.Is(err, "no-such-machine") {
			return 0, fmt.Errorf("remove the machine: %w", err)
		}
		w.log.Info("removed the machine", "machine", machine.GetId())
		return 0, nil // look again: with the answer lost there could be another
	}
	if err := w.p.leftovers(ctx, w.uid); err != nil {
		return 0, err
	}
	// Last, since the pod's name can be given out again after it.
	w.tell(sight{machine: w.last, gone: true, removing: true})
	return 0, errDone
}
