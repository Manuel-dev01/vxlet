package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"

	"github.com/Manuel-dev01/vxlet/bench/figures"
	"github.com/Manuel-dev01/vxlet/internal/forkscale"
	"github.com/Manuel-dev01/vxlet/internal/state"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	clusterapi "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/cluster"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	pointpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/point"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// The figures of a scale run.
const (
	figureAllReady = "scale.all_ready"      // from the call that scales until the last new replica is seen Ready
	figurePodReady = "scale.pod_ready"      // the same for each new replica
	figureForked   = "scale.forked"         // the new replicas that came out of the memory of another
	figureHostIdle = "scale.mem_host_idle"  // the server's memory for each new replica, some time after all are ready
	figureHostWork = "scale.mem_host_work"  // the same after each has worked
	figureUsedIdle = "scale.mem_total_idle" // the same as the first, as virtax counts it
	figureUsedWork = "scale.mem_total_work"
	figureFirst    = "scale.first_request" // the first request to each new replica, when all have been ready for some time
	figureLater    = "scale.later_request" // the median of its requests after that
)

const (
	modeFork, modeCold = "fork", "cold"
	mib                = 1 << 20
	look               = 200 * time.Millisecond // between two looks at what is not timed
	lookOften          = 20 * time.Millisecond  // and at what is
)

type bench struct {
	kube   kubernetes.Interface
	virtax *client.Client
	log    *slog.Logger
	// exec runs a command in a pod and gives what it wrote.
	exec func(ctx context.Context, pod *corev1.Pod, command ...string) ([]byte, error)
	// hostMemory is the memory that the server could still give, in bytes.
	hostMemory func() (uint64, error)

	namespace, deployment, cluster string
	from, to, runs, work           int
	out                            string
	limit                          time.Duration
	quiet, settle                  time.Duration // before the memory is read, and after a change
	timeline                       string        // where vxlet says how its pods came to be ready; nobody is asked when empty

	// These are for the scenarios with load, and for the snapshots.
	stream    func(ctx context.Context, pod *corev1.Pod, stdin io.Reader, stdout io.Writer, command ...string) error
	loadgen   func() ([]byte, error) // the load generator, for the pods' system
	objects   dynamic.Interface
	toolbox   string        // the image of the pod that sends requests; it has a shell and sleep
	url, body string        // where the requests go, and what they post
	rate      float64       // requests a second
	around    time.Duration // for how long there are requests before a move and after it
	pod       string        // whose volume is copied
	check     string        // what has to say the same in a pod with the copy
	image     string        // what virtax's own steps are measured with
}

// seen is when the watch of the pods brought each step of one. The conditions of a pod say it to the second only.
type seen struct{ added, ready time.Time }

// watched follows the pods of the Deployment.
type watched struct {
	mu   sync.Mutex
	pods map[types.UID]*corev1.Pod
	seen map[types.UID]*seen
	news chan struct{}
}

func (w *watched) note(pod *corev1.Pod, gone bool) {
	now := time.Now()
	w.mu.Lock()
	defer w.mu.Unlock()
	if gone {
		delete(w.pods, pod.UID)
	} else {
		w.pods[pod.UID] = pod
		at := w.seen[pod.UID]
		if at == nil {
			at = &seen{added: now}
			w.seen[pod.UID] = at
		}
		if at.ready.IsZero() && isReady(pod) {
			at.ready = now
		}
	}
	select {
	case w.news <- struct{}{}:
	default:
	}
}

func (w *watched) list() []*corev1.Pod {
	w.mu.Lock()
	defer w.mu.Unlock()
	var pods []*corev1.Pod
	for _, pod := range w.pods {
		pods = append(pods, pod)
	}
	slices.SortFunc(pods, func(a, b *corev1.Pod) int { return a.CreationTimestamp.Compare(b.CreationTimestamp.Time) })
	return pods
}

func isReady(pod *corev1.Pod) bool {
	return pod.DeletionTimestamp == nil && slices.ContainsFunc(pod.Status.Conditions, func(c corev1.PodCondition) bool {
		return c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue
	})
}

func (b *bench) watch(ctx context.Context, of *appsv1.Deployment) (*watched, error) {
	selector, err := metav1.LabelSelectorAsSelector(of.Spec.Selector)
	if err != nil {
		return nil, err
	}
	w := &watched{pods: map[types.UID]*corev1.Pod{}, seen: map[types.UID]*seen{}, news: make(chan struct{}, 1)}
	factory := informers.NewSharedInformerFactoryWithOptions(b.kube, 0, informers.WithNamespace(b.namespace),
		informers.WithTweakListOptions(func(o *metav1.ListOptions) { o.LabelSelector = selector.String() }))
	informer := factory.Core().V1().Pods().Informer()
	handler, err := informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    func(pod any) { w.note(pod.(*corev1.Pod), false) },
		UpdateFunc: func(_, pod any) { w.note(pod.(*corev1.Pod), false) },
		DeleteFunc: func(gone any) {
			if last, ok := gone.(cache.DeletedFinalStateUnknown); ok {
				gone = last.Obj
			}
			w.note(gone.(*corev1.Pod), true)
		},
	})
	if err != nil {
		return nil, err
	}
	factory.Start(ctx.Done())
	if !cache.WaitForCacheSync(ctx.Done(), handler.HasSynced) {
		return nil, fmt.Errorf("the pods could not be listed: %w", ctx.Err())
	}
	return w, nil
}

func modeOf(of *appsv1.Deployment) string {
	if of.Spec.Template.Annotations[forkscale.AnnotationScale] == "fork" {
		return modeFork
	}
	return modeCold
}

// scale measures the Deployment's way from some replicas to more, and back, as often as asked.
func (b *bench) scale(ctx context.Context) error {
	of, err := b.kube.AppsV1().Deployments(b.namespace).Get(ctx, b.deployment, metav1.GetOptions{})
	if err != nil {
		return err
	}
	mode := modeOf(of)
	if b.timeline != "" { // rather now than after the first run
		if _, err := b.starts(ctx); err != nil {
			return fmt.Errorf("%w (without it: --timeline '')", err)
		}
	}
	out, err := openResults(b.out)
	if err != nil {
		return err
	}
	defer out.close()
	pods, err := b.watch(ctx, of)
	if err != nil {
		return err
	}
	if err := out.describe(ctx, b, of.Spec.Template.Spec.Containers[0], map[string]any{
		"scenario": "scale", "deployment": b.deployment, "mode": mode, "from": b.from, "to": b.to, "runs": b.runs, "work": b.work, "quiet": b.quiet.String(), "settle": b.settle.String(),
	}); err != nil {
		return err
	}
	// The Deployment is left as it was found, also when the measurement is broken off.
	defer func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		if err := b.replicas(ctx, b.from); err != nil {
			b.log.Error("the Deployment could not be scaled back", "error", err)
		}
	}()
	for i := range b.runs {
		if err := b.once(ctx, out, pods, mode, i); err != nil {
			return fmt.Errorf("run %d: %w", i, err)
		}
	}
	return nil
}

func (b *bench) once(ctx context.Context, out *results, pods *watched, mode string, run int) error {
	log := b.log.With("deployment", b.deployment, "mode", mode, "run", run)
	if err := b.replicas(ctx, b.from); err != nil {
		return err
	}
	err := b.until(ctx, "the replicas before are ready, and nothing else is there", func() (bool, error) {
		there := pods.list()
		machines, err := b.machines(ctx, there)
		return err == nil && len(there) == b.from && len(machines) == b.from && !slices.ContainsFunc(there, func(p *corev1.Pod) bool { return !isReady(p) }), err
	})
	if err != nil {
		return err
	}
	before := pods.list()
	if mode == modeFork {
		if err := b.until(ctx, "there is a point of the replica, and it is pinned", func() (bool, error) { return b.hasPoint(ctx, before[0]) }); err != nil {
			return err
		}
	}
	if err := wait(ctx, b.quiet); err != nil {
		return err
	}
	hostBefore, usedBefore, err := b.memory(ctx)
	if err != nil {
		return err
	}

	n := b.to - b.from
	log.Info("scaling", "from", b.from, "to", b.to)
	began := time.Now()
	if err := b.replicas(ctx, b.to); err != nil {
		return err
	}
	fresh, times, err := b.ready(ctx, pods, before, n, began)
	if err != nil {
		return err
	}
	last := slices.Max(times)
	log.Info("all are ready", "after", last)

	sample := func(figure string, of int, value float64, unit, pod string) error {
		return out.sample(sample{Figure: figure, Mode: mode, From: b.from, N: b.to, Run: run, Sample: of, Value: value, Unit: unit, Pod: pod, T: time.Now().UTC()})
	}
	failed := []error{sample(figureAllReady, 0, last.Seconds(), "s", "")}
	for i, pod := range fresh {
		failed = append(failed, sample(figurePodReady, i, times[i].Seconds(), "s", pod.Name))
	}
	if b.timeline != "" {
		events, err := b.stagesOf(ctx, mode, run, began, fresh, times)
		if err != nil {
			return err
		}
		for i, event := range events {
			failed = append(failed, out.event(event))
			for _, s := range stages {
				if !s.has(event) {
					continue
				}
				failed = append(failed, sample(s.figure, i, s.to(event).Sub(s.from(event)).Seconds(), "s", event.Pod))
			}
		}
	}
	machines, err := b.machines(ctx, fresh)
	if err != nil {
		return err
	}
	forked := 0
	for _, machine := range machines {
		if machine.GetLabels()[state.LabelForkedFrom] != "" {
			forked++
		}
	}
	failed = append(failed, sample(figureForked, 0, float64(forked), "replicas", ""))

	perReplica := func(host, used string) error {
		if err := wait(ctx, b.settle); err != nil {
			return err
		}
		hostNow, usedNow, err := b.memory(ctx)
		if err != nil {
			return err
		}
		return errors.Join(
			sample(host, 0, (float64(hostBefore)-float64(hostNow))/float64(n)/mib, "MiB", ""),
			sample(used, 0, (float64(usedNow)-float64(usedBefore))/float64(n)/mib, "MiB", ""),
		)
	}
	failed = append(failed, perReplica(figureHostIdle, figureUsedIdle))
	if b.work > 0 {
		took, err := b.haveWork(ctx, fresh)
		if err != nil {
			return err
		}
		for i, pod := range fresh {
			failed = append(failed, sample(figureFirst, i, took[i][0], "s", pod.Name))
			if later, err := figures.Summarize(took[i][1:]); err == nil {
				failed = append(failed, sample(figureLater, i, later.Median, "s", pod.Name))
			}
		}
		failed = append(failed, perReplica(figureHostWork, figureUsedWork))
	}
	marks, err := b.markers(ctx, before[0], fresh)
	if err != nil {
		return err
	}
	for i := range marks {
		marks[i].Mode, marks[i].Run = mode, run
		failed = append(failed, out.marker(marks[i]))
	}
	if err := errors.Join(failed...); err != nil {
		return fmt.Errorf("the samples: %w", err)
	}
	if err := verdict(marks, mode == modeFork); err != nil {
		return err
	}

	if err := b.replicas(ctx, b.from); err != nil {
		return err
	}
	// Kubernetes chooses which stay, and that may be some of the new ones.
	all := slices.Concat(before, fresh)
	err = b.until(ctx, "there are as many replicas as before", func() (bool, error) {
		machines, err := b.machines(ctx, all)
		return len(machines) == b.from && len(pods.list()) == b.from, err
	})
	if err != nil {
		return err
	}
	return wait(ctx, b.settle)
}

// ready waits until n pods more than before are ready, and gives them with how long each took.
func (b *bench) ready(ctx context.Context, pods *watched, before []*corev1.Pod, n int, began time.Time) (fresh []*corev1.Pod, times []time.Duration, err error) {
	limit := time.NewTimer(b.limit)
	defer limit.Stop()
	for {
		fresh, times = nil, nil
		for _, pod := range pods.list() {
			if slices.ContainsFunc(before, func(old *corev1.Pod) bool { return old.UID == pod.UID }) {
				continue
			}
			pods.mu.Lock()
			at := *pods.seen[pod.UID]
			pods.mu.Unlock()
			if !at.ready.IsZero() {
				fresh, times = append(fresh, pod), append(times, at.ready.Sub(began))
			}
		}
		if len(fresh) >= n {
			return fresh, times, nil
		}
		select {
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		case <-limit.C:
			return nil, nil, fmt.Errorf("only %d of %d new replicas were ready after %s", len(fresh), n, b.limit)
		case <-pods.news:
		}
	}
}

func (b *bench) replicas(ctx context.Context, n int) error {
	deployments := b.kube.AppsV1().Deployments(b.namespace)
	scale, err := deployments.GetScale(ctx, b.deployment, metav1.GetOptions{})
	if err != nil {
		return err
	}
	scale.Spec.Replicas = int32(n)
	scale.ResourceVersion = "" // whoever else changes it
	_, err = deployments.UpdateScale(ctx, b.deployment, scale, metav1.UpdateOptions{})
	return err
}

// machines are those of some pods.
func (b *bench) machines(ctx context.Context, pods []*corev1.Pod) ([]*clusterpb.Placed, error) {
	list, err := b.virtax.Machine.List(ctx, &machinepb.ListRequest{Matching: &modelpb.Matching{Labels: state.ForCluster(b.cluster, state.RolePod)}})
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(list.GetMachines(), func(m *clusterpb.Placed) bool {
		return !slices.ContainsFunc(pods, func(p *corev1.Pod) bool { return m.GetLabels()[state.LabelPodUID] == string(p.UID) })
	}), nil
}

// hasPoint says whether replicas can be started from the memory of the pod's ReplicaSet, on every worker at
// its full speed.
func (b *bench) hasPoint(ctx context.Context, pod *corev1.Pod) (bool, error) {
	owner := metav1.GetControllerOf(pod)
	if owner == nil {
		return false, fmt.Errorf("the pod %s has no ReplicaSet", pod.Name)
	}
	want := state.ForCluster(b.cluster, state.RoleReadyPoint).With(state.LabelRSUID, string(owner.UID))
	list, err := b.virtax.Point.List(ctx, &pointpb.ListRequest{Matching: &modelpb.Matching{Labels: want}})
	return slices.ContainsFunc(list.GetPoints(), func(p *modelpb.Point) bool {
		return p.GetReady() && p.GetPinned().GetWorkers() > 0 && len(p.GetPinned().GetOn()) >= int(p.GetPinned().GetWorkers())
	}), err
}

func (b *bench) memory(ctx context.Context) (available, used uint64, err error) {
	if available, err = b.hostMemory(); err != nil {
		return 0, 0, fmt.Errorf("the server's memory: %w", err)
	}
	totals, err := b.virtax.Cluster.Totals(ctx, &clusterapi.TotalsRequest{})
	return available, totals.GetMemoryUsed(), err
}

// haveWork has each pod answer some requests, one after another and from inside it, and gives how many seconds
// each took.
func (b *bench) haveWork(ctx context.Context, pods []*corev1.Pod) ([][]float64, error) {
	const request = `curl -sf -o /dev/null -w '%{time_total}\n' -X POST -H 'Content-Type: application/json' -d '{"input":"What is a ready-point?"}' http://127.0.0.1:8080/embed`
	command := fmt.Sprintf("i=0; while [ $i -lt %d ]; do %s || exit 1; i=$((i+1)); done", b.work, request)
	took := make([][]float64, len(pods))
	return took, each(pods, func(i int, pod *corev1.Pod) error {
		said, err := b.exec(ctx, pod, "sh", "-c", command)
		if err != nil {
			return err
		}
		for _, one := range strings.Fields(string(said)) {
			seconds, err := strconv.ParseFloat(one, 64)
			if err != nil {
				return fmt.Errorf("the time of a request: %w", err)
			}
			took[i] = append(took[i], seconds)
		}
		if len(took[i]) != b.work {
			return fmt.Errorf("%d of %d requests gave their time", len(took[i]), b.work)
		}
		return nil
	})
}

// each does something for some pods, for a few at once.
func each(pods []*corev1.Pod, do func(int, *corev1.Pod) error) error {
	failed := make([]error, len(pods))
	room := make(chan struct{}, 8)
	var all sync.WaitGroup
	for i, pod := range pods {
		all.Go(func() {
			room <- struct{}{}
			defer func() { <-room }()
			if err := do(i, pod); err != nil {
				failed[i] = fmt.Errorf("%s: %w", pod.Name, err)
			}
		})
	}
	all.Wait()
	return errors.Join(failed...)
}

func (b *bench) until(ctx context.Context, what string, is func() (bool, error)) error {
	return b.polls(ctx, what, look, is)
}

// often is until for what is timed.
func (b *bench) often(ctx context.Context, what string, is func() (bool, error)) error {
	return b.polls(ctx, what, lookOften, is)
}

func (b *bench) polls(ctx context.Context, what string, every time.Duration, is func() (bool, error)) error {
	ctx, cancel := context.WithTimeoutCause(ctx, b.limit, fmt.Errorf("never: %s", what))
	defer cancel()
	for {
		yes, err := is()
		if err == nil && yes {
			return nil
		}
		if wait(ctx, every) != nil {
			return errors.Join(context.Cause(ctx), err)
		}
	}
}

func wait(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
