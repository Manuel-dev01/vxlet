package provider

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/internal/inside"
	"github.com/Manuel-dev01/vxlet/internal/mapping"
	"github.com/Manuel-dev01/vxlet/internal/state"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// A pod's first container is the machine's own command. This file is about pods that have more, or init containers:
// the agent runs those, each from a disk of its own, and says how they do.

const (
	reasonInitializing = "PodInitializing"
	reasonOOM          = "OOMKilled"
)

// several says whether the pod has containers besides the main one.
func several(pod *corev1.Pod) bool {
	return len(pod.Spec.InitContainers) > 0 || len(pod.Spec.Containers) > 1
}

// others is what a worker keeps of the containers besides the main one.
type others struct {
	disks      map[string]*modelpb.Disk // of their images, and of those of image volumes, by the names of withDisks
	images     map[string]string        // by digest, when this controller fetched them
	companions map[string]*companion
	// farewell is what the agent said last of them while the pod is being stopped.
	farewell map[string]besideSight
	// killing is when the main container's run began that is being killed.
	killing atomic.Int64
	// instead is set when that did not end the run for good, and its machine is to be started again: restart.go.
	instead atomic.Pointer[instead]
	// ended is closed once the sidecars have ended after all others; nil before they are told to.
	ended chan struct{}
	// parted says that their preStop hooks have run for that, or do.
	parted bool
}

// besideSight is what there is to say of one of them.
type besideSight struct {
	runs           runs
	problem        string
	started, ready bool
}

// ofContainer is an error about one container of the pod.
type ofContainer struct {
	name string
	error
}

func (o ofContainer) Unwrap() error { return o.error }

func containerOf(err error) string {
	if of, ok := errors.AsType[ofContainer](err); ok {
		return of.name
	}
	return ""
}

// containerNamed finds a container of the pod by its name.
func containerNamed(pod *corev1.Pod, name string) *corev1.Container {
	for _, container := range slices.Concat(mapping.Besides(pod), mapping.Ephemerals(pod)) {
		if container.Name == name {
			return container
		}
	}
	if len(pod.Spec.Containers) > 0 && pod.Spec.Containers[0].Name == name {
		return &pod.Spec.Containers[0]
	}
	return nil
}

// besideName is the name of a container that the agent runs, and empty for the main one.
func (p *Provider) besideName(namespace, pod, container string) string {
	w := p.find(types.NamespacedName{Namespace: namespace, Name: pod})
	if w == nil || container == "" {
		return ""
	}
	if spec := w.pod().Spec.Containers; len(spec) > 0 && spec[0].Name == container {
		return ""
	}
	return container
}

// withDisks are what has a disk besides the pod's root disk, made from an image: the containers besides the main one,
// and the image volumes. The disks have their places in this list in their names, so it always is the same for a pod.
func withDisks(pod *corev1.Pod) []*corev1.Container {
	return append(mapping.Besides(pod), mapping.ImageVolumes(pod)...)
}

// fetchBeside waits for the images of the containers besides the main one, and of the image volumes.
func (w *worker) fetchBeside(ctx context.Context, pod *corev1.Pod) (map[string]*modelpb.Disk, error) {
	all := withDisks(pod)
	if len(all) == 0 {
		return nil, nil
	}
	ctx, cancel := w.whileWanted(ctx, pod)
	defer cancel(nil)
	disks, failed := make([]*modelpb.Disk, len(all)), make([]error, len(all))
	var wait sync.WaitGroup
	for i, container := range all {
		wait.Go(func() { disks[i], failed[i] = w.imageOf(ctx, pod, container) })
	}
	wait.Wait()
	found := map[string]*modelpb.Disk{}
	w.several.images = map[string]string{}
	for i, container := range all {
		if err := failed[i]; err != nil {
			if context.Cause(ctx) == errUnwanted {
				return nil, errUnwanted
			}
			return nil, ofContainer{mapping.UserOf(pod, container.Name), err}
		}
		found[container.Name] = disks[i]
		if labels := disks[i].GetLabels(); labels[state.LabelImageDigest] != "" {
			w.several.images[container.Name] = labels[state.LabelImage] + "@" + labels[state.LabelImageDigest]
		}
	}
	return found, nil
}

// besideInput is what the mapping needs of them. The disks are made while the secrets are stored, so for now each has
// its container's name, or its volume's.
func besideInput(images map[string]*modelpb.Disk) map[string]mapping.Beside {
	beside := map[string]mapping.Beside{}
	for name, image := range images {
		beside[name] = mapping.Beside{Image: image.GetSays(), Disk: name}
	}
	return beside
}

// besideDisks makes a disk from the image of each container besides the main one and of each image volume, or finds the
// one that was made before, and gives their ids by the names of withDisks. They go with the pod's root disk.
func (w *worker) besideDisks(ctx context.Context, pod *corev1.Pod) (map[string]string, error) {
	if len(w.several.disks) == 0 {
		return nil, nil
	}
	labels := state.ForPod(w.p.Cluster.Name, state.RolePod, state.Pod{
		UID: string(pod.UID), Namespace: pod.Namespace, Name: pod.Name, Run: pod.Labels[state.LabelRun],
	})
	list, err := w.p.Virtax.Disk.List(ctx, &diskpb.ListRequest{Matching: &modelpb.Matching{Labels: labels}, Frozen: proto.Bool(false)})
	if err != nil {
		return nil, err
	}
	w.tried = true
	all := withDisks(pod)
	ids, failed := make([]string, len(all)), make([]error, len(all))
	var wait sync.WaitGroup
	for i, container := range all {
		name := fmt.Sprintf("%s-%d", state.RootName(string(pod.UID)), i)
		for _, disk := range list.GetDisks() {
			if disk.GetName() == name && disk.Failed == nil {
				ids[i] = disk.GetId()
			}
		}
		wait.Go(func() {
			if ids[i] == "" {
				disk, err := w.p.Virtax.Disk.Copy(ctx, &diskpb.CopyRequest{
					Disk: w.several.disks[container.Name].GetId(), Described: &modelpb.Described{Name: &name, Labels: &modelpb.Labels{Labels: labels}},
				})
				if ids[i], failed[i] = disk.GetId(), err; err != nil {
					return
				}
			}
			ctx, cancel := w.whileWanted(ctx, pod)
			defer cancel(nil)
			if _, failed[i] = w.p.Virtax.DiskReady(ctx, ids[i]); failed[i] != nil && context.Cause(ctx) == errUnwanted {
				failed[i] = errUnwanted
			}
		})
	}
	wait.Wait()
	if slices.Contains(failed, errUnwanted) {
		return nil, errUnwanted
	}
	found := map[string]string{}
	for i, container := range all {
		if failed[i] != nil {
			return nil, ofContainer{mapping.UserOf(pod, container.Name), fmt.Errorf("the disk of the image %s: %w", container.Image, failed[i])}
		}
		found[container.Name] = ids[i]
	}
	return found, nil
}

// companion is a container besides the main one, as far as this controller knows its run.
type companion struct {
	container *corev1.Container
	path      string // of it in the pod, for events
	sidecar   bool
	init      bool // it runs to its end before the others start

	seen      bool  // one of its runs was seen by this controller
	run       int64 // when that began
	resume    *inside.Resume
	hook      chan error // how its postStart hook ended
	prober    *inside.Prober
	endProber func()
	killing   atomic.Int64     // when the run began that is being killed
	told      bool             // the agent knows that this run has started
	quoted    map[int64]string // as in worker

	mu     sync.Mutex
	failed *inside.Failed
}

// stop ends what is known of the run.
func (c *companion) stop() {
	if c.prober != nil {
		c.endProber()
	}
	c.prober, c.endProber, c.hook, c.told = nil, nil, nil, false
	c.mu.Lock()
	c.failed = nil
	c.mu.Unlock()
}

func (w *worker) stopBeside() {
	for _, c := range w.several.companions {
		c.stop()
		c.seen, c.run, c.resume = false, 0, nil
	}
}

func (w *worker) companion(pod *corev1.Pod, container *corev1.Container) *companion {
	if c := w.several.companions[container.Name]; c != nil {
		return c
	}
	c := &companion{container: container, path: "spec.containers{" + container.Name + "}"}
	if slices.ContainsFunc(pod.Spec.InitContainers, func(one corev1.Container) bool { return one.Name == container.Name }) {
		c.path = "spec.initContainers{" + container.Name + "}"
		c.sidecar = mapping.IsSidecar(container)
		c.init = !c.sidecar
	}
	if w.several.companions == nil {
		w.several.companions = map[string]*companion{}
	}
	w.several.companions[container.Name] = c
	return c
}

// heard is what the agent says of a container.
func (w *worker) heard(ctx context.Context, container *corev1.Container, machine *clusterpb.Placed, status *agentv1.PodStatus) besideSight {
	for _, one := range status.GetContainers() {
		if one.GetName() != container.Name {
			continue
		}
		last := one.GetRuns()
		if c := w.several.companions[container.Name]; c != nil {
			c.quoted = w.quoteOf(ctx, container, w.p.streams.Of(container.Name), machine, last, c.quoted)
		}
		return besideSight{
			runs:    runs{last: last, before: max(0, int(one.GetRestarts())+1-len(last)), held: one.GetHeld()},
			problem: one.GetProblem(),
		}
	}
	return besideSight{}
}

// tend sees to the containers besides the main one: their postStart hooks and probes, and the end of one whose probe
// has failed.
func (w *worker) tend(
	ctx context.Context, agent agentv1.AgentClient, token string, pod *corev1.Pod, machine *clusterpb.Placed, status *agentv1.PodStatus, seen *sight,
) {
	if !several(pod) {
		return
	}
	seen.beside = map[string]besideSight{}
	for _, container := range mapping.Besides(pod) {
		c := w.companion(pod, container)
		one := w.heard(ctx, container, machine, status)
		w.attend(ctx, c, agent, token, pod, machine, &one)
		seen.beside[container.Name] = one
	}
}

func (w *worker) attend(
	ctx context.Context, c *companion, agent agentv1.AgentClient, token string, pod *corev1.Pod, machine *clusterpb.Placed, one *besideSight,
) {
	last := one.runs.now()
	if last.GetStartedUnixMs() != c.run {
		c.stop()
		c.resume = nil
		told := last == nil
		if before := statusOf(&pod.Status, c.container.Name); !c.seen && last != nil && before != nil {
			// An earlier controller may have known it.
			at := second(last.GetStartedUnixMs())
			if running := before.State.Running; running != nil && running.StartedAt.Equal(&at) {
				told = true
				if before.Started != nil {
					c.resume = &inside.Resume{Started: *before.Started, Ready: before.Ready}
				}
			}
			told = told || before.State.Terminated != nil && before.State.Terminated.StartedAt.Equal(&at)
		}
		if !told {
			w.eventOf(c.path, corev1.EventTypeNormal, eventStarted, "Started container %s", c.container.Name)
		}
		c.seen, c.run = true, last.GetStartedUnixMs()
	}
	if last == nil || last.GetEndedUnixMs() != 0 {
		c.stop()
		return
	}
	if c.init {
		one.started = true
		return
	}
	if c.killing.Load() == c.run {
		return
	}
	if c.prober == nil {
		if after := c.container.Lifecycle; after != nil && after.PostStart != nil && (c.resume == nil || !c.resume.Started) {
			if c.hook == nil {
				ended := make(chan error, 1)
				c.hook = ended
				w.hookOf(machine, c.container, after.PostStart, callTime, inside.In(c.container.Name), func(err error) { ended <- err })
			}
			select {
			case err := <-c.hook:
				c.hook <- err // for the next look
				if err != nil {
					w.eventOf(c.path, corev1.EventTypeWarning, eventPostStart, "PostStartHook failed: %v", err)
					w.killOne(c, agent, token, pod, machine, "its postStart hook failed", nil)
					return
				}
			default:
				return
			}
		}
		c.probe(w, machine, time.UnixMilli(last.GetStartedUnixMs()))
	}
	one.started, one.ready, _ = c.prober.Result()
	if c.sidecar && one.started && !c.told {
		if _, err := agent.Started(ctx, &agentv1.ContainerRequest{Token: token, Name: c.container.Name}); err != nil {
			w.log.Warn("the agent could not be told that a sidecar has started", "container", c.container.Name, "error", err)
		} else {
			c.told = true
		}
	}
	c.mu.Lock()
	failed := c.failed
	c.mu.Unlock()
	switch {
	case failed == nil:
	case failed.Err != nil:
		// Nobody answered in time, and the agent does now. It is probed anew.
		resume := &inside.Resume{Started: one.started, Ready: one.ready}
		told := c.told
		c.stop()
		c.resume, c.told = resume, told
		w.wake()
	default:
		w.killOne(c, agent, token, pod, machine, failed.Message, failed.GracePeriodSeconds)
		one.ready = false
	}
}

// probe begins to probe the run that goes on.
func (c *companion) probe(w *worker, machine *clusterpb.Placed, since time.Time) {
	config := inside.ProberConfig{
		Client: w.p.Virtax, Machine: machine.GetId(), Container: c.container, Exec: inside.In(c.container.Name),
		Resume: c.resume, StartedAt: since,
		Probes:   &w.probes, // sleep.go
		OnChange: func(bool, bool, string) { w.wake() },
		OnSilent: w.wake,
		OnUnhealthy: func(_ inside.ProbeKind, message string) {
			w.eventOf(c.path, corev1.EventTypeWarning, eventUnhealthy, "%s", message)
		},
		OnFailed: func(failed inside.Failed) {
			c.mu.Lock()
			c.failed = &failed
			c.mu.Unlock()
			w.wake()
		},
	}
	if c.resume != nil && !w.slumber.slept { // sleep.go
		config.ControllerStarted = w.p.began
	}
	c.resume = nil
	prober := inside.NewProber(config)
	ctx, cancel := context.WithCancel(w.p.ctx)
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		prober.Run(ctx)
	}()
	c.prober, c.endProber = prober, func() { cancel(); <-ended }
}

// killTime is what the way to the agent may take besides the grace.
const killTime = 5 * time.Second

// killAgain is how long after a call that failed the agent is told again. It then says how the same end went.
const killAgain = time.Second

// killOne ends the run of a container. The agent starts it again when its policy says so.
func (w *worker) killOne(
	c *companion, agent agentv1.AgentClient, token string, pod *corev1.Pod, machine *clusterpb.Placed, why string, grace *int64,
) {
	c.stop()
	c.killing.Store(c.run)
	w.kills(agent, token, c.container.Name, c.run, c.container, c.path, pod, machine, why, grace, inside.In(c.container.Name), func(_ string, err error) {
		if err != nil {
			c.killing.Store(0) // it is probed again, and fails again
		}
	})
}

// killMain is killOne for the main container. In a pod that has others these are not to end with it, and in one without
// it is for a container that can be started again in its machine: see restart.go.
func (w *worker) killMain(pod *corev1.Pod, machine *clusterpb.Placed, why string, grace *int64) (time.Duration, error) {
	config, ok := mapping.AgentConfig(machine)
	if !ok {
		return 0, errors.New("the machine has no agent of vxlet's")
	}
	w.stopProber()
	run := w.runAt
	w.several.killing.Store(run)
	container := &pod.Spec.Containers[0]
	agent := agentv1.NewAgentClient(w.p.Virtax.GuestConn(machine.GetId(), agentv1.ServiceName))
	w.kills(agent, config.Token, "", run, container, "spec.containers{"+container.Name+"}", pod, machine, why, grace, execOptions(machine), func(left string, err error) {
		switch {
		case !several(pod) && (err != nil || left != ""):
			if err != nil {
				left = err.Error()
			}
			w.several.instead.Store(&instead{run: run, why: why, left: left, until: time.Now().Add(leastGrace)})
		case err != nil:
			w.several.killing.Store(0)
		case left != "":
			w.log.Warn("the container is not over for good", "container", container.Name, "left", left)
		}
	})
	return idle, nil
}

// kills ends one run of a container, and not the one that may have followed it by then.
func (w *worker) kills(
	agent agentv1.AgentClient, token, name string, run int64, container *corev1.Container, path string, pod *corev1.Pod, machine *clusterpb.Placed,
	why string, given *int64, options inside.ExecOptions, ended func(left string, err error),
) {
	alone := !several(pod)
	if alone {
		w.eventOf(path, corev1.EventTypeNormal, eventKilling, "Container %s will be restarted: %s", container.Name, why)
	} else {
		w.eventOf(path, corev1.EventTypeNormal, eventKilling, "Container %s failed: %s", container.Name, why)
	}
	w.log.Info("the container is stopped", "container", container.Name, "why", why)
	grace := graceOf(cmp.Or(given, pod.Spec.TerminationGracePeriodSeconds))
	go func() {
		defer w.wake()
		until := time.Now().Add(grace)
		if alone {
			defer w.released(machine, grace/2)()
		}
		if before := container.Lifecycle; before != nil && before.PreStop != nil && grace > 0 {
			ctx, cancel := context.WithDeadline(w.p.ctx, until)
			if err := inside.Hook(ctx, w.p.Virtax, machine.GetId(), container, before.PreStop, options); err != nil {
				w.eventOf(path, corev1.EventTypeWarning, eventPreStop, "PreStopHook failed: %v", err)
			}
			cancel()
			until = later(until, time.Now().Add(leastGrace))
		}
		left := max(0, time.Until(until))
		ctx, cancel := context.WithTimeout(w.p.ctx, left+2*killTime) // what is left of the run may take a while to end too
		defer cancel()
		request := &agentv1.KillRequest{Token: token, Name: name, GraceMs: uint32(left.Milliseconds()), StartedUnixMs: run, Again: pod.Spec.RestartPolicy != corev1.RestartPolicyNever}
		answer, err := agent.Kill(ctx, request)
		for err != nil && sleep(ctx, killAgain) { // the way to the agent can be cut for a moment, as by a move
			request.GraceMs = uint32(max(0, time.Until(until)).Milliseconds())
			answer, err = agent.Kill(ctx, request)
		}
		if err != nil {
			w.log.Warn("a container could not be ended", "container", container.Name, "error", err)
		}
		ended(answer.GetLeft(), err)
	}()
}

func later(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

// preStops runs the preStop hooks of all containers at the same time, and gives what is closed when they have ended
// and what ends them early.
func (w *worker) preStops(pod *corev1.Pod, machine *clusterpb.Placed, grace time.Duration) (chan struct{}, func()) {
	var wait sync.WaitGroup
	var cancels []func()
	add := func(container *corev1.Container, path string, options inside.ExecOptions) {
		if container.Lifecycle == nil || container.Lifecycle.PreStop == nil {
			return
		}
		wait.Add(1)
		cancels = append(cancels, w.hookOf(machine, container, container.Lifecycle.PreStop, grace, options, func(err error) {
			defer wait.Done()
			if err != nil {
				w.unhooked.Store(true)
				w.eventOf(path, corev1.EventTypeWarning, eventPreStop, "PreStopHook failed: %v", err)
			}
		}))
	}
	// runs goes by what was told last when the agent says nothing: the hooks can do without it.
	runs := func(name string, known runs) bool {
		if last := known.now(); last != nil {
			return last.EndedUnixMs == 0
		}
		was := statusOf(&pod.Status, name)
		return was != nil && was.State.Running != nil
	}
	if runs(pod.Spec.Containers[0].Name, w.farewell) {
		add(&pod.Spec.Containers[0], "spec.containers{"+pod.Spec.Containers[0].Name+"}", execOptions(machine))
	}
	for _, container := range mapping.Besides(pod) {
		c := w.companion(pod, container)
		if c.init || c.sidecar && w.several.parted || !runs(container.Name, w.several.farewell[container.Name].runs) {
			continue
		}
		add(container, c.path, inside.In(container.Name))
	}
	if ended := w.several.ended; ended != nil { // the sidecars end already, with their hooks
		wait.Add(1)
		cancels = append(cancels, func() {})
		go func() {
			defer wait.Done()
			<-ended
		}()
	}
	if len(cancels) == 0 {
		return nil, nil
	}
	ended := make(chan struct{})
	go func() {
		wait.Wait()
		close(ended)
		w.wake()
	}()
	return ended, func() {
		for _, cancel := range cancels {
			cancel()
		}
	}
}

// endAgain is the wait before an agent is asked again to end the containers that did not answer.
const endAgain = 200 * time.Millisecond

// end has the agent end all containers in their order, and gives what is closed when it has. The agent can be away for
// a moment, as when it is started again. Once it was for too long, the machine is to stop without it.
func (w *worker) end(machine *clusterpb.Placed, grace time.Duration) chan struct{} {
	ended := make(chan struct{})
	config, _ := mapping.AgentConfig(machine)
	agent := agentv1.NewAgentClient(w.p.Virtax.GuestConn(machine.GetId(), agentv1.ServiceName))
	go func() {
		defer w.wake()
		defer close(ended)
		began := time.Now()
		ctx, cancel := context.WithTimeout(w.p.ctx, grace+killTime)
		defer cancel()
		for {
			left := max(0, grace-time.Since(began))
			answer, err := agent.End(ctx, &agentv1.EndRequest{Token: config.Token, GraceMs: uint32(left.Milliseconds())})
			if err == nil {
				if killed := answer.GetKilled(); len(killed) > 0 {
					w.log.Info("containers did not end in time, and were killed", "containers", killed)
				}
				return
			}
			away := time.Since(began)+endAgain < max(grace/2, grace-partingGrace)
			if !away || client.IsClass(err, client.Missing) || client.Is(err, client.CodeNotInAPI) || !sleep(ctx, endAgain) {
				w.log.Warn("the pod's containers could not be ended in their order", "error", err)
				return
			}
		}
	}()
	return ended
}

// partSidecars runs the preStop hooks of the sidecars that go on, at the same time, and says whether there were any.
func (w *worker) partSidecars(ctx context.Context, pod *corev1.Pod, machine *clusterpb.Placed, beside map[string]besideSight) (func(), bool) {
	var hooks []func()
	for i := range pod.Spec.InitContainers {
		container := &pod.Spec.InitContainers[i]
		last := beside[container.Name].runs.now()
		if !mapping.IsSidecar(container) || container.Lifecycle == nil || container.Lifecycle.PreStop == nil || last == nil || last.EndedUnixMs != 0 {
			continue
		}
		hooks = append(hooks, func() {
			if err := inside.Hook(ctx, w.p.Virtax, machine.GetId(), container, container.Lifecycle.PreStop, inside.In(container.Name)); err != nil {
				w.eventOf("spec.initContainers{"+container.Name+"}", corev1.EventTypeWarning, eventPreStop, "PreStopHook failed: %v", err)
			}
		})
	}
	return func() {
		var wait sync.WaitGroup
		for _, hook := range hooks {
			wait.Go(hook)
		}
		wait.Wait()
	}, len(hooks) > 0
}

// allEnded says whether the pod's containers have all ended for good. Once the main ones have, the sidecars are told
// to end too.
func (w *worker) allEnded(pod *corev1.Pod, machine *clusterpb.Placed, agent agentv1.AgentClient, token string, seen *sight) bool {
	switch done, sidecars := finished(pod, seen.runs, seen.beside); {
	case !done:
		return false
	case !sidecars:
		return true
	}
	if w.several.ended == nil {
		ended := make(chan struct{})
		w.several.ended = ended
		grace := graceOf(pod.Spec.TerminationGracePeriodSeconds)
		until := time.Now().Add(grace)
		hookCtx, cancelHooks := context.WithDeadline(w.p.ctx, until)
		hooks, any := w.partSidecars(hookCtx, pod, machine, seen.beside)
		any = any && grace > 0 && !w.several.parted
		w.several.parted = true
		go func() {
			defer w.wake()
			defer close(ended)
			defer cancelHooks()
			if any {
				hooks()
				until = later(until, time.Now().Add(leastGrace))
			}
			left := max(0, time.Until(until))
			ctx, cancel := context.WithTimeout(w.p.ctx, left+killTime)
			defer cancel()
			if _, err := agent.End(ctx, &agentv1.EndRequest{Token: token, GraceMs: uint32(left.Milliseconds())}); err != nil {
				w.log.Warn("the sidecars could not be ended", "error", err)
			}
		}()
	}
	select {
	case <-w.several.ended:
		w.several.ended = nil // it is asked again when one goes on
	default:
	}
	return false
}

// finished says whether the containers that a pod is there for have all ended for good, or an init container has
// failed for good, and whether sidecars go on.
func finished(pod *corev1.Pod, main runs, beside map[string]besideSight) (done, sidecars bool) {
	done = main.now() != nil && main.held
	failed := false
	for i, container := range mapping.Besides(pod) {
		one := beside[container.Name]
		last := one.runs.now()
		switch {
		case i >= len(pod.Spec.InitContainers):
			done = done && last != nil && one.runs.held
		case mapping.IsSidecar(container):
			sidecars = sidecars || last != nil && last.EndedUnixMs == 0
		default:
			failed = failed || last != nil && one.runs.held && last.ExitCode != 0
		}
	}
	return done || failed, sidecars
}

func statusOf(status *corev1.PodStatus, name string) *corev1.ContainerStatus {
	for _, all := range [][]corev1.ContainerStatus{status.InitContainerStatuses, status.ContainerStatuses} {
		for i := range all {
			if all[i].Name == name {
				return &all[i]
			}
		}
	}
	return nil
}

// severalStatus completes the status of a pod with several containers, in which the main one's is there already. It
// gives the containers that are not ready, and the init containers that are not through.
func severalStatus(
	pod *corev1.Pod, status *corev1.PodStatus, mainBefore corev1.ContainerStatus, now metav1.Time, up bool, seen sight,
) (unready, uninitialized []string) {
	before := pod.Status
	main := &status.ContainerStatuses[0]
	waits := reasonCreating
	if len(pod.Spec.InitContainers) > 0 {
		waits = reasonInitializing // for all of them, as the kubelet has it
	}
	// Without a word of the agent, the main container has begun only when that was told already.
	begun := seen.beside == nil && (mainBefore.State.Running != nil || main.State.Running == nil)
	if up && seen.runs.now() == nil && !seen.again && !begun {
		// The machine is up, and the main container has not begun.
		main.State = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: waits}}
		main.Ready, main.Started = false, new(bool)
		main.RestartCount, main.LastTerminationState = mainBefore.RestartCount, mainBefore.LastTerminationState
	}
	var inits, apps []corev1.ContainerStatus
	for i, container := range mapping.Besides(pod) {
		init := i < len(pod.Spec.InitContainers)
		was := statusOf(&before, container.Name)
		if was == nil {
			was = &corev1.ContainerStatus{}
		}
		is := besideStatus(container, *was, *status.StartTime, now, up, seen)
		through := is.State.Terminated != nil && is.State.Terminated.ExitCode == 0
		if mapping.IsSidecar(container) {
			through = is.Started != nil && *is.Started
		}
		if init {
			if !mapping.IsSidecar(container) {
				is.Ready = through
			}
			if !through && main.State.Running == nil && main.State.Terminated == nil {
				uninitialized = append(uninitialized, container.Name)
			}
			inits = append(inits, is)
		} else {
			apps = append(apps, is)
		}
		if !is.Ready && (!init || mapping.IsSidecar(container)) {
			unready = append(unready, container.Name)
		}
	}
	for _, list := range [][]corev1.ContainerStatus{inits, apps, status.ContainerStatuses} {
		for i := range list {
			waiting := list[i].State.Waiting
			if waiting == nil {
				continue
			}
			if seen.waiting != nil && seen.waitingOf != "" && seen.waitingOf != list[i].Name && *waiting == (corev1.ContainerStateWaiting{Reason: seen.waiting.Reason, Message: seen.waiting.Message}) {
				*waiting = corev1.ContainerStateWaiting{Reason: reasonCreating}
			}
			if waiting.Reason == reasonCreating {
				waiting.Reason = waits
			}
		}
	}
	if !main.Ready {
		unready = append([]string{main.Name}, unready...)
	}
	status.InitContainerStatuses = inits
	status.ContainerStatuses = append(status.ContainerStatuses, apps...)

	was := status.Phase
	status.Phase = severalPhase(pod, status, up, seen)
	if status.Phase != corev1.PodFailed || was != corev1.PodFailed {
		status.Reason, status.Message = "", ""
	}
	if status.Phase == corev1.PodSucceeded {
		uninitialized = nil
	}
	return unready, uninitialized
}

// severalPhase is the pod's phase by the states of its containers.
func severalPhase(pod *corev1.Pod, status *corev1.PodStatus, up bool, seen sight) corev1.PodPhase {
	code := func() corev1.PodPhase {
		for _, one := range status.ContainerStatuses {
			if done := one.State.Terminated; done == nil || done.ExitCode != 0 {
				return corev1.PodFailed
			}
		}
		return corev1.PodSucceeded
	}
	switch {
	case !up && status.ContainerStatuses[0].State.Terminated != nil: // there is no machine any more that could go on
		return code()
	case !up:
		return cmp.Or(status.Phase, corev1.PodPending)
	case seen.beside == nil:
		return cmp.Or(pod.Status.Phase, corev1.PodPending) // nobody said how they do
	}
	if done, sidecars := finished(pod, seen.runs, seen.beside); done && !sidecars {
		return code()
	}
	for _, one := range status.ContainerStatuses {
		if one.State.Waiting != nil && one.LastTerminationState.Terminated == nil {
			return corev1.PodPending
		}
	}
	return corev1.PodRunning
}

// besideStatus is the status of a container besides the main one. was is as it was told last.
func besideStatus(container *corev1.Container, was corev1.ContainerStatus, podStarted, now metav1.Time, up bool, seen sight) corev1.ContainerStatus {
	is := corev1.ContainerStatus{
		Name: container.Name, Image: container.Image, ImageID: cmp.Or(seen.images[container.Name], was.ImageID), ContainerID: was.ContainerID,
		RestartCount: was.RestartCount, LastTerminationState: was.LastTerminationState, Started: new(bool),
	}
	one, known := seen.beside[container.Name]
	last := one.runs.now()
	if last != nil && seen.machine != nil {
		is.ContainerID = containerScheme + seen.machine.GetId() + "/" + container.Name
	}
	gone := !up && (seen.gone || seen.ended() != nil && !seen.again)
	switch {
	case last == nil && gone:
		if is.State = was.State; was.State.Terminated == nil {
			end := seen.ended()
			if end == nil {
				end = &corev1.ContainerStateTerminated{ExitCode: 137, Reason: reasonStopped, Message: "the machine was stopped"}
			}
			end.ContainerID, end.FinishedAt = is.ContainerID, now
			if was.State.Running != nil {
				end.StartedAt = was.State.Running.StartedAt
			} else {
				end.StartedAt = podStarted
			}
			if end.ExitCode == 0 { // that is how the main container ended
				end.ExitCode, end.Reason = 137, reasonStopped
			}
			is.State = corev1.ContainerState{Terminated: end}
		}
		return is
	case last == nil && up && !known && (was.State.Running != nil || was.State.Terminated != nil):
		is.State, is.Started, is.Ready = was.State, was.Started, was.Ready // nobody said anything new
		return is
	case last == nil:
		waiting := &corev1.ContainerStateWaiting{Reason: reasonCreating}
		if seen.waiting != nil && (seen.waitingOf == "" || seen.waitingOf == container.Name) {
			waiting.Reason, waiting.Message = seen.waiting.Reason, seen.waiting.Message
		} else if one.problem != "" {
			waiting.Reason, waiting.Message = reasonCreateFailed, one.problem
		}
		is.State.Waiting = waiting
		// It ran, so the machine was stopped, and starts again. That run is the one before the next.
		switch {
		case was.State.Terminated != nil:
			is.LastTerminationState.Terminated = was.State.Terminated
		case was.State.Running != nil:
			is.LastTerminationState.Terminated = &corev1.ContainerStateTerminated{ExitCode: 137, Reason: reasonStopped, Message: "the machine was stopped",
				StartedAt: was.State.Running.StartedAt, FinishedAt: now, ContainerID: was.ContainerID}
		}
		return is
	}

	is.RestartCount += one.runs.newer(was)
	if len(one.runs.last) > 1 {
		if end := one.runs.last[len(one.runs.last)-2]; end.EndedUnixMs != 0 {
			is.LastTerminationState.Terminated = terminated(end, is.ContainerID)
		}
	} else if done := cmp.Or(was.State.Terminated, was.LastTerminationState.Terminated); done != nil && done.StartedAt.Time.Before(second(last.StartedUnixMs).Time) {
		is.LastTerminationState.Terminated = done // of the boot before
	}
	switch {
	case last.EndedUnixMs == 0 && !gone:
		is.State.Running = &corev1.ContainerStateRunning{StartedAt: second(last.StartedUnixMs)}
		is.Started, is.Ready = &one.started, one.ready
	case last.EndedUnixMs == 0:
		is.State.Terminated = &corev1.ContainerStateTerminated{ExitCode: 137, Reason: reasonStopped, Message: "the machine was stopped",
			StartedAt: second(last.StartedUnixMs), FinishedAt: now, ContainerID: is.ContainerID}
	case one.runs.held || gone:
		is.State.Terminated = terminated(last, is.ContainerID)
	default:
		is.State.Waiting = &corev1.ContainerStateWaiting{Reason: reasonCrashLoop, Message: "the command has ended, and is started again after a wait"}
		is.LastTerminationState.Terminated = terminated(last, is.ContainerID)
	}
	return is
}

// newer is how many of the runs began after the one that a status tells of, or how many restarts there were when it
// tells of none.
func (r runs) newer(was corev1.ContainerStatus) (count int32) {
	total := int32(r.before + len(r.last) - 1)
	var since metav1.Time
	switch {
	case was.State.Running != nil:
		since = was.State.Running.StartedAt
	case was.State.Terminated != nil:
		since = was.State.Terminated.StartedAt
	case was.LastTerminationState.Terminated != nil:
		since = was.LastTerminationState.Terminated.StartedAt
	default:
		return total
	}
	for _, run := range r.last {
		if at := second(run.StartedUnixMs); since.Before(&at) {
			count++
		}
	}
	// Two can begin in the same second, and older ones are not told of.
	return max(count, total-was.RestartCount)
}
