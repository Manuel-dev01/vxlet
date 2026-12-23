package provider

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/internal/chaos"
	"github.com/Manuel-dev01/vxlet/internal/forkscale"
	"github.com/Manuel-dev01/vxlet/internal/mapping"
	"github.com/Manuel-dev01/vxlet/internal/state"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	pointpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/point"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// A pod with the annotation vxlet.dev/fork-of starts from the memory of another as it is at that moment, for
// somebody to look into. The point it starts from is its own, and is removed once it runs.

// mostDepth is how many forks may lie between a pod and one that started cold. Each adds a layer to the memory, and
// virtax has a limit of 64 to those.
const mostDepth = 8

// forksPod says whether the pod is to start from the memory of another that it names, and has yet to.
func forksPod(pod *corev1.Pod) bool { return pod.Annotations[state.AnnotationForkOf] != "" }

// depth is how many forks lie between a machine and one that started cold.
func depth(machine *clusterpb.Placed) int {
	if !forks(machine) {
		return 0
	}
	n, _ := strconv.Atoi(machine.GetLabels()[state.LabelDepth])
	return max(n, 1) // without the label it is of a ReplicaSet's ready-point, whose source started cold
}

// createFork makes the pod's machine from the memory of the pod that it names.
func (w *worker) createFork(ctx context.Context, pod *corev1.Pod) error {
	of := types.NamespacedName{Namespace: pod.Namespace, Name: pod.Annotations[state.AnnotationForkOf]}
	w.waits = &Waiting{Reason: reasonCreating, Message: "it waits for the memory of the pod " + of.Name}
	w.tell(sight{waiting: w.waits})
	point, err := w.memoryOf(ctx, pod, of)
	if err != nil {
		return err
	}
	image, err := w.fetch(ctx, pod)
	if err != nil {
		return err
	}
	if digest := point.GetLabels()[state.LabelImage]; digest != "" { // its name may stand for another by now
		w.image = digest
	}
	objects, err := w.p.objects(pod.Namespace)
	if err != nil {
		return err
	}
	w.waits = nil
	if err = w.start(ctx, pod, image, objects, point, ""); err != nil {
		w.drop()
	}
	return err
}

// memoryOf gives the pod's own point of another pod, and makes it when there is none.
func (w *worker) memoryOf(ctx context.Context, pod *corev1.Pod, of types.NamespacedName) (*modelpb.Point, error) {
	ctx, cancel := w.whileWanted(ctx, pod)
	defer cancel(nil)
	points, err := w.p.ownPoints(ctx, w.uid)
	if err != nil {
		return nil, err
	}
	var point *modelpb.Point
	for _, one := range points {
		if one.Failed == nil {
			point = one
		} else if err := w.p.removePoint(ctx, one); err != nil {
			return nil, err
		}
	}
	if point == nil {
		point, err = w.captureOf(ctx, pod, of)
		if err != nil && context.Cause(ctx) == errUnwanted {
			return nil, errUnwanted
		}
		if err != nil {
			return nil, err
		}
	}
	if !point.GetReady() {
		// The source stays until its memory is in the pool, or the point would fail. A controller before this one may
		// have begun it.
		if source := w.p.find(of); source != nil && source != w && source.machineID() == point.GetOf() && source.lend() {
			defer source.lent.Add(-1)
		}
		point, err = w.p.Virtax.PointReady(ctx, point.GetId())
	}
	if err != nil && context.Cause(ctx) == errUnwanted {
		return nil, errUnwanted
	}
	return point, err
}

// captureOf captures the machine of a pod that runs.
func (w *worker) captureOf(ctx context.Context, pod *corev1.Pod, of types.NamespacedName) (*modelpb.Point, error) {
	refuse := func(format string, args ...any) (*modelpb.Point, error) {
		return nil, &Waiting{Reason: reasonCreateFailed, Message: fmt.Sprintf(format, args...)}
	}
	source := w.p.find(of)
	if source == nil || source == w {
		return refuse("the pod %s, which it is to start from, is not on this node", of.Name)
	}
	if !source.lend() {
		return refuse("the pod %s, which it is to start from, does not run", of.Name)
	}
	defer source.lent.Add(-1)
	machine, err := w.p.Virtax.Machine.Get(ctx, &machinepb.GetRequest{Machine: source.machineID()})
	if err != nil {
		return nil, err
	}
	if machine.GetPhase() != modelpb.Phase_PHASE_RUNNING || machine.GetWanted() != machine.GetPhase() {
		return refuse("the pod %s, which it is to start from, does not run", of.Name)
	}
	for _, device := range machine.GetShape().GetDevices() {
		if name := device.GetBlock().GetName(); name != "" && name != mapping.BootBlock {
			return refuse("the pod %s has a disk of its own, %s, which cannot be in two machines", of.Name, name)
		}
	}
	deep := depth(machine)
	if deep >= mostDepth {
		return refuse("the pod %s is a fork of a fork, %d times over, and that is as far as it goes", of.Name, deep)
	}
	labels := state.ForCluster(w.p.Cluster.Name, state.RoleReadyPoint).
		With(state.LabelNamespace, pod.Namespace).With(state.LabelPod, of.Name).
		With(state.LabelPodFork, pod.Name).With(state.LabelPodUID, string(w.uid)).
		With(state.LabelSourceUID, string(source.uid)).With(state.LabelDepth, strconv.Itoa(deep+1))
	if from := source.pod().Status.ContainerStatuses; len(from) > 0 && from[0].ImageID != "" {
		labels = labels.With(state.LabelImage, from[0].ImageID)
	}
	if run := pod.Labels[state.LabelRun]; run != "" {
		labels = labels.With(state.LabelRun, run)
	}
	if err := labels.Validate(); err != nil {
		return nil, err
	}
	if err := w.readyFork(ctx, source, machine); err != nil {
		return nil, err
	}
	if err := forkscale.CountCapture(ctx, w.p.Virtax, machine); errors.Is(err, forkscale.ErrSpent) {
		return refuse("the pod %s was captured as often as a machine can be: %v", of.Name, err)
	} else if err != nil {
		return nil, err
	}
	// This is not cut off when the fork is deleted: the point could come after the look for what is left of it.
	asking, cancel := context.WithTimeout(context.WithoutCancel(ctx), captureTime)
	defer cancel()
	point, err := w.p.Virtax.Machine.Capture(asking, &machinepb.CaptureRequest{Machine: machine.GetId(), Described: &modelpb.Described{
		Name: proto.String(state.PodPointName(string(w.uid))), Labels: &modelpb.Labels{Labels: labels},
	}})
	if err != nil {
		return nil, fmt.Errorf("capture the pod %s: %w", of.Name, err)
	}
	chaos.At("podfork.after-capture")
	w.log.Info("captured the pod it starts from", "source", of.Name, "point", point.GetId())
	// The source stays until the point is ready, or it would fail.
	return w.p.Virtax.PointReady(ctx, point.GetId())
}

// captureTime is how long the cluster may take to begin a capture.
const captureTime = time.Minute

// readyFork has the source's agent write what it holds to disk and leave nothing half done, for the fork to start from.
func (w *worker) readyFork(ctx context.Context, source *worker, machine *clusterpb.Placed) error {
	config, ok := mapping.AgentConfig(machine)
	if !ok || config.Pod.UID != string(source.uid) {
		return errors.New("the agent of the pod it is to start from does not have that pod's configuration")
	}
	ctx, cancel := context.WithTimeout(ctx, 2*agentTime)
	defer cancel()
	agent := agentv1.NewAgentClient(w.p.Virtax.GuestConn(machine.GetId(), agentv1.ServiceName))
	if _, err := agent.PrepareFork(ctx, &agentv1.PrepareForkRequest{Token: config.Token}); err != nil {
		return fmt.Errorf("ready the pod it is to start from for its capture: %w", err)
	}
	return nil
}

func (w *worker) isRemoved() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.removing
}

// lend has the worker keep its machine until lent is counted down again, if there is one to lend.
func (w *worker) lend() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.machine == "" || w.unformed || w.removing {
		return false
	}
	w.lent.Add(1)
	return true
}

// settled is for a fork that is its pod: it says so on the pod, and removes the point that it came from. Nothing is
// done twice when it was said before.
func (w *worker) settled(ctx context.Context, pod *corev1.Pod, machine *clusterpb.Placed) error {
	if !forksPod(pod) || w.marked || !forks(machine) {
		return nil
	}
	if pod.Annotations[state.AnnotationForkedFrom] == "" {
		if err := w.p.removePoints(ctx, w.uid); err != nil {
			return err
		}
		patch, err := json.Marshal(map[string]any{"metadata": map[string]any{
			"uid": w.uid, "annotations": map[string]string{state.AnnotationForkedFrom: machine.GetLabels()[state.LabelForkedFrom]},
		}})
		if err != nil {
			return err
		}
		_, err = w.p.Kube.CoreV1().Pods(pod.Namespace).Patch(ctx, pod.Name, types.MergePatchType, patch, metav1.PatchOptions{})
		if err != nil {
			return fmt.Errorf("note which pod it was forked from: %w", err)
		}
	}
	w.marked = true
	return nil
}

// ownPoints are the points that were made for one pod to start from.
func (p *Provider) ownPoints(ctx context.Context, uid types.UID) ([]*modelpb.Point, error) {
	want := p.labels(uid)
	want[state.LabelRole] = string(state.RoleReadyPoint)
	return p.podPoints(ctx, want)
}

// podPoints are those of the points with some labels that were made for a single pod, and not for a ReplicaSet.
func (p *Provider) podPoints(ctx context.Context, want map[string]string) ([]*modelpb.Point, error) {
	list, err := p.Virtax.Point.List(ctx, &pointpb.ListRequest{Matching: &modelpb.Matching{Labels: want}})
	if err != nil {
		return nil, err
	}
	var points []*modelpb.Point
	for _, point := range list.GetPoints() {
		if point.GetLabels()[state.LabelPodFork] != "" {
			points = append(points, point)
		}
	}
	return points, nil
}

func (p *Provider) removePoints(ctx context.Context, uid types.UID) error {
	points, err := p.ownPoints(ctx, uid)
	if err != nil {
		return err
	}
	for _, point := range points {
		if err := p.removePoint(ctx, point); err != nil {
			return err
		}
	}
	return nil
}

func (p *Provider) removePoint(ctx context.Context, point *modelpb.Point) error {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	_, err := p.Virtax.Point.Remove(ctx, &pointpb.RemoveRequest{Point: point.GetId()})
	if err != nil && !client.IsClass(err, client.Missing) {
		return fmt.Errorf("remove the point %s: %w", point.GetName(), err)
	}
	if p.Forks != nil {
		p.Forks.Captured()
	}
	// The secret store of its source stayed for it, and nobody else thinks of that when the source is gone.
	source := types.UID(point.GetLabels()[state.LabelSourceUID])
	p.mu.Lock()
	w := p.pods[source]
	p.mu.Unlock()
	if source != "" && (w == nil || w.isRemoved()) {
		p.Resync()
	}
	return nil
}
