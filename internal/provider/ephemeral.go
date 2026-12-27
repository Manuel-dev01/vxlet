package provider

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/internal/mapping"
	"github.com/Manuel-dev01/vxlet/internal/state"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	insidepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/inside"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// Ephemeral containers come to a pod that is there, for kubectl debug. Each gets a disk made from its image, which is
// plugged into the running machine, and then the agent's configuration has it. That it is in there says that all of
// this is done, so a controller that starts anew goes on from what virtax has.

const (
	eventNoEphemeral = "FailedEphemeralContainer"
	// ephemeralFirst and ephemeralLast bound the wait before one is tried again that could not be started.
	ephemeralFirst, ephemeralLast = 500 * time.Millisecond, 30 * time.Second
)

// ephemerals is what a worker keeps of them.
type ephemerals struct {
	mu       sync.Mutex
	bringing chan struct{} // closed once the one at work has ended; nil when none is
	problems map[string]*Waiting
	images   map[string]string // by digest, when this controller fetched them
	next     time.Time
	pause    time.Duration
}

// ephemeralSight is what the worker itself knows of them.
type ephemeralSight struct {
	problems map[string]*Waiting
	images   map[string]string
}

// debugs sees to the pod's ephemeral containers, and says how they do.
func (w *worker) debugs(ctx context.Context, pod *corev1.Pod, machine *clusterpb.Placed, status *agentv1.PodStatus, seen *sight) {
	all := mapping.Ephemerals(pod)
	if len(all) == 0 {
		return
	}
	seen.ephemeral = map[string]besideSight{}
	config, _ := mapping.AgentConfig(machine)
	var missing []string
	for _, container := range all {
		if slices.ContainsFunc(config.Ephemeral, func(one agentv1.ConfigContainer) bool { return one.Name == container.Name }) {
			seen.ephemeral[container.Name] = w.heard(ctx, container, machine, status)
		} else {
			missing = append(missing, container.Name)
		}
	}
	e := &w.ephemerals
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(missing) == 0 || e.bringing != nil || !status.GetReidentified() {
		return
	}
	if !status.GetEphemeral() {
		// Its configuration would leave them out without a word.
		for _, name := range missing {
			w.cannot(name, &mapping.Error{Reason: mapping.ReasonUnsupported, Message: "the agent in the pod's machine is from before ephemeral containers: start the pod anew"})
		}
		return
	}
	if time.Now().Before(e.next) {
		return
	}
	done := make(chan struct{})
	e.bringing = done
	go func() {
		ctx, cancel := context.WithTimeout(w.p.ctx, callTime)
		defer cancel()
		err := w.bring(ctx, pod, machine.GetId(), missing)
		e.mu.Lock()
		e.bringing, e.pause = nil, min(max(2*e.pause, ephemeralFirst), ephemeralLast)
		if err == nil {
			e.pause = 0
		}
		e.next = time.Now().Add(e.pause)
		time.AfterFunc(e.pause, w.wake)
		e.mu.Unlock()
		close(done)
		w.wake()
	}()
}

// cannot notes why an ephemeral container does not start, and has an event tell it once. With the lock held.
func (w *worker) cannot(name string, err error) {
	e := &w.ephemerals
	why := waitingFor(err)
	if was := e.problems[name]; was != nil && *was == *why {
		return
	}
	if e.problems == nil {
		e.problems = map[string]*Waiting{}
	}
	e.problems[name] = why
	w.log.Warn("an ephemeral container cannot be started", "container", name, "error", err)
	w.eventOf("spec.ephemeralContainers{"+name+"}", corev1.EventTypeWarning, eventNoEphemeral, "%s", why.Message)
}

// settles waits until no ephemeral container is on its way, so that none of its disks comes after the look for what is
// left of the pod.
func (w *worker) settles() {
	w.ephemerals.mu.Lock()
	bringing := w.ephemerals.bringing
	w.ephemerals.mu.Unlock()
	if bringing != nil {
		<-bringing
	}
}

// bring starts ephemeral containers. One that cannot be does not hold up the next.
func (w *worker) bring(ctx context.Context, pod *corev1.Pod, machine string, missing []string) error {
	var failed []error
	for nth, container := range mapping.Ephemerals(pod) {
		if !slices.Contains(missing, container.Name) {
			continue
		}
		err := w.bringOne(ctx, pod, machine, nth, container)
		if errors.Is(err, errUnwanted) {
			return nil
		}
		w.ephemerals.mu.Lock()
		if err != nil {
			w.cannot(container.Name, err)
			failed = append(failed, err)
		} else {
			delete(w.ephemerals.problems, container.Name)
		}
		w.ephemerals.mu.Unlock()
	}
	return errors.Join(failed...)
}

func (w *worker) bringOne(ctx context.Context, pod *corev1.Pod, id string, nth int, container *corev1.Container) error {
	wanted, cancel := w.whileWanted(ctx, pod)
	defer cancel(nil)
	image, err := w.imageOf(wanted, pod, container)
	if err == nil {
		err = wanted.Err()
	}
	if err != nil {
		if context.Cause(wanted) == errUnwanted {
			return errUnwanted
		}
		return err
	}
	if labels := image.GetLabels(); labels[state.LabelImageDigest] != "" {
		w.ephemerals.mu.Lock()
		if w.ephemerals.images == nil {
			w.ephemerals.images = map[string]string{}
		}
		w.ephemerals.images[container.Name] = labels[state.LabelImage] + "@" + labels[state.LabelImageDigest]
		w.ephemerals.mu.Unlock()
	}
	objects, err := w.p.objects(pod.Namespace)
	if err != nil {
		return err
	}
	machine, err := w.p.Virtax.Machine.Get(ctx, &machinepb.GetRequest{Machine: id})
	if err != nil {
		return err
	}
	config, warnings, err := mapping.Ephemeral(mapping.Input{
		Pod: pod, Objects: objects, Cluster: w.p.Cluster, Largest: w.p.largestWorker(ctx),
		Beside: map[string]mapping.Beside{container.Name: {Image: image.GetSays(), Disk: container.Name}},
	}, container, machine)
	if err != nil {
		return err
	}
	for _, warning := range warnings {
		w.log.Warn("not as on another node", "container", container.Name, "warning", warning)
	}

	block := fmt.Sprint(mapping.EphemeralBlock, nth)
	if !slices.ContainsFunc(machine.GetShape().GetDevices(), func(one *modelpb.Device) bool { return one.GetBlock().GetName() == block }) {
		disk, err := w.diskOf(ctx, pod, fmt.Sprintf("%s-%s%d", state.RootName(string(pod.UID)), mapping.EphemeralBlock, nth), image)
		if err != nil {
			return fmt.Errorf("its disk: %w", err)
		}
		machine, err = w.p.Virtax.Machine.Plug(ctx, &machinepb.PlugRequest{Machine: id, Device: &modelpb.Device{Kind: &modelpb.Device_Block{Block: &modelpb.BlockDevice{
			Name: block, Disk: disk, MountAt: proto.String(agentv1.ContainerRoot(container.Name)),
		}}}})
		if err != nil {
			return fmt.Errorf("its disk could not be given to the running machine: %w", err)
		}
	}

	services := proto.CloneOf(machine.GetInside()).GetServices()
	has, ok := mapping.AgentConfig(machine)
	if !ok {
		return errors.New("the machine has no agent of vxlet's")
	}
	if slices.ContainsFunc(has.Ephemeral, func(one agentv1.ConfigContainer) bool { return one.Name == container.Name }) {
		return nil
	}
	has.Ephemeral = append(has.Ephemeral, config)
	text, err := json.Marshal(has)
	if err != nil {
		return err
	}
	for _, service := range services {
		if service.GetService() == agentv1.ServiceName {
			service.Config = proto.String(string(text))
		}
	}
	if _, err := w.p.Virtax.Inside.Services(ctx, &insidepb.ServicesRequest{Machine: id, Services: services}); err != nil {
		return fmt.Errorf("the agent's configuration: %w", err)
	}
	w.log.Info("an ephemeral container came to the pod", "container", container.Name, "machine", id)
	return nil
}

// ephemeralStatuses are the statuses of the pod's ephemeral containers. They say nothing of the pod's own.
func ephemeralStatuses(pod *corev1.Pod, now metav1.Time, up bool, seen sight) (all []corev1.ContainerStatus) {
	for _, container := range mapping.Ephemerals(pod) {
		var was corev1.ContainerStatus
		if i := slices.IndexFunc(pod.Status.EphemeralContainerStatuses, func(one corev1.ContainerStatus) bool { return one.Name == container.Name }); i >= 0 {
			was = pod.Status.EphemeralContainerStatuses[i]
		}
		all = append(all, ephemeralStatus(container, was, now, up, seen))
	}
	return all
}

func ephemeralStatus(container *corev1.Container, was corev1.ContainerStatus, now metav1.Time, up bool, seen sight) corev1.ContainerStatus {
	is := corev1.ContainerStatus{
		Name: container.Name, Image: container.Image, ImageID: cmp.Or(seen.ephemerals.images[container.Name], was.ImageID), ContainerID: was.ContainerID,
	}
	if was.State.Terminated != nil { // it never runs again
		is.State = was.State
		return is
	}
	one := seen.ephemeral[container.Name]
	last := one.runs.now()
	if last != nil && seen.machine != nil {
		is.ContainerID = containerScheme + seen.machine.GetId() + "/" + container.Name
	}
	stopped := func(since metav1.Time) *corev1.ContainerStateTerminated {
		return &corev1.ContainerStateTerminated{ExitCode: 137, Reason: reasonStopped, Message: "the machine was stopped", StartedAt: since, FinishedAt: now, ContainerID: is.ContainerID}
	}
	switch {
	case last != nil && last.EndedUnixMs != 0:
		is.State.Terminated = terminated(last, is.ContainerID)
	case last != nil && up:
		is.State.Running = &corev1.ContainerStateRunning{StartedAt: second(last.StartedUnixMs)}
	case last != nil:
		is.State.Terminated = stopped(second(last.StartedUnixMs))
	case one.runs.held: // it ran in another boot
		is.State.Terminated = stopped(now)
		if was.State.Running != nil {
			is.State.Terminated.StartedAt = was.State.Running.StartedAt
		}
	case was.State.Running != nil && up:
		is.State = was.State // nobody said anything new
	case was.State.Running != nil:
		is.State.Terminated = stopped(was.State.Running.StartedAt)
	default:
		waiting := &corev1.ContainerStateWaiting{Reason: reasonCreating}
		if why := seen.ephemerals.problems[container.Name]; why != nil {
			waiting.Reason, waiting.Message = why.Reason, why.Message
		} else if one.problem != "" {
			waiting.Reason, waiting.Message = reasonCreateFailed, one.problem
		}
		is.State.Waiting = waiting
	}
	return is
}

// sight gives it for a status.
func (e *ephemerals) sight() (seen ephemeralSight) {
	e.mu.Lock()
	defer e.mu.Unlock()
	seen.problems, seen.images = map[string]*Waiting{}, map[string]string{}
	for name, why := range e.problems {
		seen.problems[name] = why
	}
	for name, image := range e.images {
		seen.images[name] = image
	}
	return seen
}

// diskOf makes a disk for a container of a pod whose machine is there, or finds the one that was made before.
func (w *worker) diskOf(ctx context.Context, pod *corev1.Pod, name string, image *modelpb.Disk) (string, error) {
	labels := state.ForPod(w.p.Cluster.Name, state.RolePod, state.Pod{
		UID: string(pod.UID), Namespace: pod.Namespace, Name: pod.Name, Run: pod.Labels[state.LabelRun],
	})
	list, err := w.p.Virtax.Disk.List(ctx, &diskpb.ListRequest{Matching: &modelpb.Matching{Name: &name, Labels: labels}, Frozen: proto.Bool(false)})
	if err != nil {
		return "", err
	}
	id := ""
	for _, disk := range list.GetDisks() {
		if disk.Failed == nil {
			id = disk.GetId()
		}
	}
	if id == "" {
		select {
		case <-w.unwanted:
			return "", errUnwanted
		default:
		}
		disk, err := w.p.Virtax.Disk.Copy(ctx, &diskpb.CopyRequest{
			Disk: image.GetId(), Described: &modelpb.Described{Name: &name, Labels: &modelpb.Labels{Labels: labels}},
		})
		if err != nil {
			return "", err
		}
		id = disk.GetId()
	}
	_, err = w.p.Virtax.DiskReady(ctx, id)
	return id, err
}
