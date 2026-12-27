// Package provider runs Kubernetes pods as virtax machines, behind virtual-kubelet's pod controller.
//
// Each pod has a worker, a goroutine that takes one step at a time towards what the pod is to be. A step
// is worked out from what exists, found by label, and never from what the provider remembers having done.
// So a step can be taken twice, and a controller that was killed goes on where the last one stopped.
package provider

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/virtual-kubelet/virtual-kubelet/errdefs"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	certificateslisters "k8s.io/client-go/listers/certificates/v1"
	corev1listers "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/record"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/internal/forkscale"
	"github.com/Manuel-dev01/vxlet/internal/inside"
	"github.com/Manuel-dev01/vxlet/internal/mapping"
	"github.com/Manuel-dev01/vxlet/internal/metrics"
	"github.com/Manuel-dev01/vxlet/internal/node"
	"github.com/Manuel-dev01/vxlet/internal/state"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	clusterapi "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/cluster"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

const (
	// resyncEvery is how often everything is looked at, in case an event was missed, and resyncAgain when
	// that has failed.
	resyncEvery, resyncAgain = 5 * time.Minute, 10 * time.Second
	// workersEvery is how often it is asked how large the workers are.
	workersEvery = time.Minute
	// createsAtOnce bounds the pods that are being made at one time.
	createsAtOnce = 32
)

// Config is what a Provider works with.
type Config struct {
	Virtax  *client.Client
	Kube    kubernetes.Interface
	Cluster mapping.Cluster

	Pods       corev1listers.PodLister
	ConfigMaps corev1listers.ConfigMapLister
	Secrets    corev1listers.SecretLister
	Services   corev1listers.ServiceLister
	// TrustBundles is nil when the API server has none to give. Call TrustBundlesChanged when one is another than before.
	TrustBundles certificateslisters.ClusterTrustBundleLister
	// Claims and Volumes are for pods with PersistentVolumeClaims. Call ClaimChanged when one of the claims is
	// another than before.
	Claims  corev1listers.PersistentVolumeClaimLister
	Volumes corev1listers.PersistentVolumeLister

	// Image gives the ready disk of the image of a pod's container. An error of it that is a *Waiting says
	// what the container waits for.
	Image func(ctx context.Context, pod *corev1.Pod, container *corev1.Container) (*modelpb.Disk, error)
	// Table is the newest Service table, with no token, and nil while there is none. A pod is not ready before
	// it has it. Call ServicesChanged when there is a newer one. Without Table no pod gets one.
	Table func() *agentv1.ServiceTable
	// Forks says how the pods start that scale by fork. Its Changed is ForksChanged, and somebody else has to
	// call its Run. When it is nil, all pods start from their images.
	Forks *forkscale.Scaler
	// AgentVersion is that of the agent that a machine gets. A pod does not start from the memory of one that has
	// another.
	AgentVersion string
	// AllowedSysctls are the settings of the kernel that pods may have besides the safe ones: see mapping.ParseSysctls.
	AllowedSysctls []string
	// LogDir is the directory for the logs of containers that have ended, whose machines are stopped and give none.
	// They are not kept when it is empty.
	LogDir string
	// Events takes what happens to the pods, for kubectl describe. It may be nil.
	Events record.EventRecorder
	// Metrics may be nil.
	Metrics *metrics.Metrics

	Log *slog.Logger
}

// Provider is virtual-kubelet's PodLifecycleHandler and PodNotifier.
type Provider struct {
	Config
	ctx      context.Context // ends the workers
	began    time.Time
	streams  *inside.Streams
	stores   stores
	digests  sync.Map // by image, as pods name it: the digest it was last fetched with
	creating chan struct{}
	look     chan struct{} // has room for one: everything is to be looked at
	// workersChanged has room for one too: it is to be looked at which workers are dead.
	workersChanged chan struct{}
	// The kubelet's own, and shorter in tests.
	crashFirst, crashMost time.Duration
	// The constants, and shorter in tests.
	formTime, arriveTime, pullTime, primeTime, primeWait time.Duration

	workers   sync.WaitGroup // those that run
	largest   largest
	spreading spreading
	primes    primes
	keeping   chan struct{} // has one for each log that is being kept

	mu       sync.Mutex
	pods     map[types.UID]*worker
	names    map[types.NamespacedName]types.UID // the newest pod of each name
	machines map[string]*worker                 // by virtax's id
	notify   func(*corev1.Pod)
	moves    []Move                        // the last that are over
	starts   []Start                       // the last that came to be ready
	draining map[string]context.CancelFunc // by worker: ends the looks at its machines
	dead     map[string]time.Time          // since when, by worker
	stuck    map[types.UID]time.Time       // when a pod last said that it cannot end
	// deadKnown says that the cluster was asked which workers are dead.
	deadKnown bool
}

// New makes a Provider, whose workers end with ctx. It does nothing until Run is called or it gets a pod.
func New(ctx context.Context, config Config) *Provider {
	if config.Log == nil {
		config.Log = slog.New(slog.DiscardHandler)
	}
	return &Provider{
		Config: config, ctx: ctx, began: time.Now(), streams: inside.NewStreams(config.Virtax),
		creating: make(chan struct{}, createsAtOnce), look: make(chan struct{}, 1), crashFirst: crashFirst, crashMost: crashMost, formTime: formTime, arriveTime: arriveTime, pullTime: pullTime,
		primeTime: primeTime, primeWait: primeWait,
		keeping: make(chan struct{}, maxKeeping),
		pods:    map[types.UID]*worker{}, names: map[types.NamespacedName]types.UID{}, machines: map[string]*worker{}, draining: map[string]context.CancelFunc{},
		workersChanged: make(chan struct{}, 1), dead: map[string]time.Time{}, stuck: map[types.UID]time.Time{},
		spreading: spreading{on: map[types.UID]string{}, pending: map[types.UID]string{}},
	}
}

// Run follows the cluster until ctx ends. It returns early only when following cannot go on, as when the
// key is not accepted.
func (p *Provider) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		after := resyncEvery
		for {
			timer := time.NewTimer(after)
			select {
			case <-ctx.Done():
			case <-timer.C:
			case <-p.look:
			}
			timer.Stop()
			if ctx.Err() != nil {
				return
			}
			p.Wake()
			after = resyncEvery
			if err := errors.Join(p.adopt(ctx), p.drained(ctx)); err != nil && ctx.Err() == nil {
				p.Log.Warn("not all that is there could be looked at", "error", err, "again_in", resyncAgain)
				after = resyncAgain
			}
		}
	}()
	go p.tendWorkers(ctx)
	return p.Virtax.Follow(ctx, client.Handler{
		Resync: func(context.Context) { p.Resync() },
		Event:  func(_ context.Context, event *clusterapi.Event) { p.event(event) },
		Broke:  func(err error) { p.Log.Info("the event stream broke", "error", err) },
	})
}

// largest is the largest worker that can take a pod of the node, as it was a while ago.
type largest struct {
	mu     sync.Mutex
	worker mapping.Worker
	at     time.Time
}

// largestWorker is the size of the largest worker that can take a pod of the node, or nothing when that is not known or
// there is none.
func (p *Provider) largestWorker(ctx context.Context) mapping.Worker {
	l := &p.largest
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.at.IsZero() && time.Since(l.at) < workersEvery {
		return l.worker
	}
	nodes, err := p.Virtax.Cluster.Nodes(ctx, &clusterapi.NodesRequest{})
	if err != nil {
		p.Log.Warn("the size of the workers is not known", "error", err)
		return l.worker
	}
	l.worker, l.at = mapping.Worker{}, time.Now()
	for _, member := range nodes.GetMembers() {
		if node.Takes(member, p.Cluster.NodeName) {
			l.worker.CPUs = max(l.worker.CPUs, member.GetCpus())
			l.worker.Memory = max(l.worker.Memory, member.GetMemoryTotal())
		}
	}
	return l.worker
}

// Resync has everything looked at soon that vxlet has in the cluster.
func (p *Provider) Resync() {
	select {
	case p.look <- struct{}{}:
	default:
	}
	p.lookAtWorkers()
}

// event wakes the worker of the machine that an event is about.
func (p *Provider) event(event *clusterapi.Event) {
	var machine string
	switch what := event.GetWhat().(type) {
	case *clusterapi.Event_MachinePhase:
		machine = what.MachinePhase.GetMachine()
	case *clusterapi.Event_MachineRemoved:
		machine = what.MachineRemoved.GetMachine()
	case *clusterapi.Event_MachineMoved:
		machine = what.MachineMoved.GetMachine()
	case *clusterapi.Event_MachineCalledOff:
		machine = what.MachineCalledOff.GetMachine()
	case *clusterapi.Event_NodeMembership:
		p.drains(what.NodeMembership.GetNode(), what.NodeMembership.GetTo() == clusterapi.NodeMembership_TO_DRAINING)
		return
	case *clusterapi.Event_NodeHealth:
		p.health(event)
		return
	default:
		return
	}
	p.mu.Lock()
	w := p.machines[machine]
	p.mu.Unlock()
	if w != nil {
		w.wake()
	}
}

// ServicesChanged has every pod given the new Service table.
func (p *Provider) ServicesChanged() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, w := range p.pods {
		w.nudge()
	}
}

// Seen is to be called for each change of a pod in Kubernetes. virtual-kubelet does not hand over those of its
// status, which others write to as well.
func (p *Provider) Seen(pod *corev1.Pod) {
	p.mu.Lock()
	w := p.pods[pod.UID]
	p.mu.Unlock()
	if w != nil {
		w.seen(pod)
	}
}

// MayGo says whether a deleted pod may leave the Kubernetes API: nothing of it runs any more. Until then its
// name must not be given out again, as two pods of a StatefulSet could run under it. A pod for which it says
// no is on its way out from then on.
func (p *Provider) MayGo(uid types.UID) bool {
	p.mu.Lock()
	w := p.pods[uid]
	p.mu.Unlock()
	if w == nil {
		return true
	}
	pod := w.pod()
	if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
		return true
	}
	w.remove(pod.DeletionGracePeriodSeconds)
	return false
}

// Wake has every pod looked at.
func (p *Provider) Wake() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, w := range p.pods {
		w.wake()
	}
}

func nameOf(pod metav1.Object) types.NamespacedName {
	return types.NamespacedName{Namespace: pod.GetNamespace(), Name: pod.GetName()}
}

// take gives a pod to its worker, which it starts when there is none. With remove the pod is on its way
// out.
func (p *Provider) take(pod *corev1.Pod, remove bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.takeLocked(pod, remove)
}

func (p *Provider) takeLocked(pod *corev1.Pod, remove bool) {
	w := p.pods[pod.UID]
	start := w == nil
	if start {
		w = newWorker(p, pod)
		p.pods[pod.UID] = w
	} else {
		w.update(pod)
	}
	if remove {
		w.remove(pod.DeletionGracePeriodSeconds)
	}
	if start { // now that it cannot take a pod that is to go for a new one
		p.workers.Go(func() { w.run(p.ctx) })
	}
	// The pod of this name before it is gone from Kubernetes, and its machine may not be yet. Nobody will ask
	// for that again, since virtual-kubelet knows pods by name.
	if before := p.pods[p.names[nameOf(pod)]]; before != nil && before != w {
		before.remove(nil)
	}
	p.names[nameOf(pod)] = pod.UID
}

// forget is for a worker that has nothing left to do.
func (p *Provider) forget(w *worker) {
	p.mu.Lock()
	defer p.mu.Unlock()
	pod := w.pod()
	delete(p.pods, pod.UID)
	if len(pod.Spec.Containers) == 0 { // all that was known of it is its name, so it came from discard
		p.Metrics.Removed(metrics.KindPod)
	}
	if p.names[nameOf(pod)] == pod.UID {
		delete(p.names, nameOf(pod))
	}
	for id, of := range p.machines {
		if of == w {
			delete(p.machines, id)
		}
	}
}

// find is the worker of the newest pod of a name, if it is the one that Kubernetes has now. A pod can be
// replaced by another of its name, as a StatefulSet does, and virtual-kubelet would then take the old one
// for it and never create the new one.
func (p *Provider) find(name types.NamespacedName) *worker {
	p.mu.Lock()
	w := p.pods[p.names[name]]
	p.mu.Unlock()
	if w == nil {
		return nil
	}
	if now, err := p.Pods.Pods(name.Namespace).Get(name.Name); err == nil && now.UID != w.uid {
		return nil
	}
	return w
}

// CreatePod gives the pod to a worker and returns at once. What goes wrong shows in the pod's status: an
// error here would make virtual-kubelet call a pod that is never restarted Failed for good.
func (p *Provider) CreatePod(_ context.Context, pod *corev1.Pod) error {
	p.take(pod, false)
	return nil
}

// UpdatePod takes what changed in the pod. It also gets pods that the provider took up by itself.
func (p *Provider) UpdatePod(_ context.Context, pod *corev1.Pod) error {
	p.take(pod, false)
	return nil
}

// DeletePod has the pod's worker stop and remove its machine.
func (p *Provider) DeletePod(_ context.Context, pod *corev1.Pod) error {
	p.take(pod, true)
	p.mu.Lock()
	dead := len(p.dead) > 0
	p.mu.Unlock()
	if dead { // it may be on such a worker, and cannot end then
		p.lookAtWorkers()
	}
	return nil
}

func (p *Provider) GetPod(_ context.Context, namespace, name string) (*corev1.Pod, error) {
	w := p.find(types.NamespacedName{Namespace: namespace, Name: name})
	if w == nil {
		return nil, errdefs.NotFoundf("pod %s/%s is not here", namespace, name)
	}
	return w.pod(), nil
}

func (p *Provider) GetPodStatus(ctx context.Context, namespace, name string) (*corev1.PodStatus, error) {
	pod, err := p.GetPod(ctx, namespace, name)
	if err != nil {
		return nil, err
	}
	return &pod.Status, nil
}

func (p *Provider) GetPods(context.Context) ([]*corev1.Pod, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	pods := make([]*corev1.Pod, 0, len(p.names))
	for _, uid := range p.names {
		pods = append(pods, p.pods[uid].pod())
	}
	return pods, nil
}

// NotifyPods says where changes of a pod's status go.
func (p *Provider) NotifyPods(_ context.Context, notify func(*corev1.Pod)) {
	p.mu.Lock()
	p.notify = notify
	p.mu.Unlock()
	p.Wake() // those that had something to say before
}

// Machine is the id of the machine that a pod runs in.
func (p *Provider) Machine(namespace, name string) (string, error) {
	w := p.find(types.NamespacedName{Namespace: namespace, Name: name})
	if w == nil {
		return "", errdefs.NotFoundf("pod %s/%s is not here", namespace, name)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.machine != "" && !w.unformed { // or else what is reached there is another pod
		return w.machine, nil
	}
	return "", errdefs.NotFoundf("pod %s/%s has no machine yet", namespace, name)
}

// Running is a pod whose container runs.
type Running struct {
	Pod     *corev1.Pod
	Machine string
	// Forked says that what runs came out of the memory of another pod's machine.
	Forked bool
}

// Running lists the pods of which a container runs.
func (p *Provider) Running() []Running {
	p.mu.Lock()
	defer p.mu.Unlock()
	var running []Running
	for _, uid := range p.names {
		w := p.pods[uid]
		w.mu.Lock()
		if w.machine != "" && slices.ContainsFunc(slices.Concat(w.latest.Status.ContainerStatuses, w.latest.Status.InitContainerStatuses),
			func(of corev1.ContainerStatus) bool { return of.State.Running != nil }) {
			running = append(running, Running{Pod: w.latest.DeepCopy(), Machine: w.machine, Forked: w.forked})
		}
		w.mu.Unlock()
	}
	return running
}

// tell passes a pod's status on. It says whether someone took it.
func (p *Provider) tell(pod *corev1.Pod) bool {
	p.mu.Lock()
	notify, newest := p.notify, p.names[nameOf(pod)]
	p.mu.Unlock()
	if notify == nil {
		return false
	}
	if newest == pod.UID { // virtual-kubelet would take it for the status of the pod that has the name now
		notify(pod)
	}
	return true
}

// adopt takes up the pods that have something in the cluster and no worker: all of them after a restart.
// virtual-kubelet does not hand over a pod that has ended, and one can be deleted while no controller runs.
// A pod that Kubernetes does not have any more is removed. The stores that pods share are brought up to date.
func (p *Provider) adopt(ctx context.Context) error {
	owners, shared, err := p.owners(ctx)
	if err != nil {
		return err
	}
	var failed []error
	for _, one := range shared {
		if err := p.takeUp(ctx, one); err != nil {
			failed = append(failed, fmt.Errorf("the secret store %s: %w", one.GetName(), err))
		}
	}
	if err := p.missed(ctx); err != nil {
		failed = append(failed, err)
	}
	for uid, of := range owners {
		p.mu.Lock()
		known := p.pods[uid] != nil
		p.mu.Unlock()
		if known {
			continue
		}
		pod, err := p.owner(ctx, uid, of)
		switch {
		case err != nil:
			failed = append(failed, err)
		case pod == nil:
			p.Log.Info("removing what is left of a pod", "pod", of, "uid", uid)
			p.discard(uid, of)
		case pod.Spec.NodeName != "" && pod.Spec.NodeName != p.Cluster.NodeName:
			// It is for the vxlet of the other architecture.
		default:
			p.mu.Lock()
			// Another pod that came to have the name meanwhile is the newer one. This one is gone by the next look.
			if p.names[of] == "" {
				p.Log.Info("took up a pod", "pod", of, "uid", uid)
				p.takeLocked(pod, pod.DeletionTimestamp != nil)
			}
			p.mu.Unlock()
		}
	}
	if len(failed) == 0 {
		p.dropLogs()
	}
	return errors.Join(failed...)
}

// owner gives a pod that something in the cluster belongs to, and nil when Kubernetes does not have it any more. It
// asks the API server itself: a cache that lags must not cost a pod its machine.
func (p *Provider) owner(ctx context.Context, uid types.UID, of types.NamespacedName) (*corev1.Pod, error) {
	pod, err := p.Kube.CoreV1().Pods(of.Namespace).Get(ctx, of.Name, metav1.GetOptions{})
	switch {
	case err == nil && pod.UID == uid:
		return pod, nil
	case err == nil, apierrors.IsNotFound(err):
		return nil, nil
	}
	return nil, err
}

// missed has the pods removed that are gone from Kubernetes without anybody saying so. virtual-kubelet drops a
// deletion that it learns of from a list and not from a watch, as after a restart of the API server.
func (p *Provider) missed(ctx context.Context) error {
	p.mu.Lock()
	workers := slices.Collect(maps.Values(p.pods))
	p.mu.Unlock()
	var failed []error
	for _, w := range workers {
		w.mu.Lock()
		removing := w.removing
		w.mu.Unlock()
		if removing || w.inKubernetes() != nil {
			continue
		}
		of := nameOf(w.pod())
		pod, err := p.Kube.CoreV1().Pods(of.Namespace).Get(ctx, of.Name, metav1.GetOptions{})
		switch {
		case err == nil && pod.UID != w.uid, apierrors.IsNotFound(err):
			w.log.Info("the pod is gone from Kubernetes")
			w.remove(nil)
		case err != nil:
			failed = append(failed, err)
		}
	}
	return errors.Join(failed...)
}

// discard removes what is left of a pod that is gone. Its name may be another pod's by now, so it is not
// put under it.
func (p *Provider) discard(uid types.UID, of types.NamespacedName) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.pods[uid] != nil {
		return
	}
	w := newWorker(p, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: of.Namespace, Name: of.Name, UID: uid}})
	now := int64(0)
	w.remove(&now)
	p.pods[uid] = w
	p.workers.Go(func() { w.run(p.ctx) })
}

// labels marks what belongs to one pod.
func (p *Provider) labels(uid types.UID) map[string]string {
	return map[string]string{state.LabelCluster: p.Cluster.Name, state.LabelPodUID: string(uid)}
}
