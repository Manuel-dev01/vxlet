package forkscale

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/internal/chaos"
	"github.com/Manuel-dev01/vxlet/internal/mapping"
	"github.com/Manuel-dev01/vxlet/internal/state"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	pointpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/point"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

const (
	// capturesAtOnce is how many captures may be under way in the whole cluster, since each has a worker
	// write a machine's memory to the pool.
	capturesAtOnce = 4
	// mostCaptures is how often one machine is captured.
	mostCaptures = 8
	// warmupTime is how long the warmup may run.
	warmupTime = 120 * time.Second
	// captureTime is how long a point may take to be ready before it is given up.
	captureTime = 10 * time.Minute
	// readyLook is how long one wait for a point lasts, in case its answer never comes.
	readyLook = 30 * time.Second
	// tryFor is how long the failing steps of a capture are tried again, and tryAfter how long the machine
	// is left alone then.
	tryFor, tryAfter = 2 * time.Minute, time.Minute
	// settleTime is given to a change whose answer was lost, to be made or not, before a look at it.
	settleTime = time.Second
)

// Labels that a machine gets when it is captured, so that a controller that starts anew knows of it.
const (
	// LabelCaptures is how often the cluster was asked to capture the machine.
	LabelCaptures = "vxlet.dev/captures"
	// LabelWarmup is how the machine's warmup ended: "done" or "failed".
	LabelWarmup = "vxlet.dev/warmup"

	warmupDone, warmupFailed = "done", "failed"
)

// spent says whether no point can come of a machine any more.
func spent(machine *clusterpb.Placed) bool {
	return machine.GetLabels()[LabelWarmup] == warmupFailed || captures(machine) >= mostCaptures
}

func captures(machine *clusterpb.Placed) int {
	n, _ := strconv.Atoi(machine.GetLabels()[LabelCaptures])
	return n
}

// candidate is a ready replica that started cold and can become the point.
type candidate struct {
	pod     *corev1.Pod
	machine string
	hash    string // the inputs it was started with
	began   time.Time
	warmed  bool
	counted bool // the label counts the capture that is asked for next
	unsure  bool // the answer to a capture was lost
}

// attempt is one try at a capture.
type attempt struct {
	cancel context.CancelFunc
	asked  bool          // the cluster may be capturing by now, so it is waited for and not cancelled
	over   chan struct{} // closed when the machine is needed no more
}

// hopeless is the failure of a capture that is not to be tried again with this machine.
type hopeless struct{ error }

func (h hopeless) Unwrap() error { return h.error }

// Ready says that a pod's machine is ready. When its ReplicaSet has no point, and the machine started cold
// with the inputs that the pod would start with now, it is captured in the background. Call it whenever a
// ready pod is looked at, and not only the first time: that costs little, and a point that was lost is made
// again.
func (s *Scaler) Ready(pod *corev1.Pod, machine *clusterpb.Placed, inputsHash string) {
	rs, ok := ownerOf(pod)
	if !ok || !Wants(pod) || inputsHash == "" || s.refused(rs, pod) {
		return
	}
	_, fork := machine.GetLabels()[state.LabelForkedFrom]
	points := s.points.peek()

	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	set := s.set(rs)
	set.has(inputsHash, now)
	if fork || machine.GetLabels()[state.LabelInputsHash] != inputsHash || spent(machine) {
		return
	}
	if is, _, _ := DeriveState(s.current(points), s.view(rs), inputsHash); is.Forks() {
		return
	}
	if _, leaves := s.leaving[machine.GetId()]; leaves || now.Before(set.notBefore[machine.GetId()]) {
		return
	}
	if set.source != nil && set.source.machine == machine.GetId() {
		return
	}
	for _, one := range set.queue {
		if one.machine == machine.GetId() {
			return
		}
	}
	set.queue = append(set.queue, &candidate{pod: pod, machine: machine.GetId(), hash: inputsHash})
	s.start(set)
}

// start has a goroutine see to a ReplicaSet's point, unless one does. With s.mu held.
func (s *Scaler) start(set *set) {
	if !set.working {
		set.working = true
		go s.work(set)
	}
}

// work sees to a ReplicaSet's point until there is nothing more to do. There is one for each ReplicaSet, so
// it is never captured twice at once.
func (s *Scaler) work(set *set) {
	for {
		s.mu.Lock()
		c := set.next()
		if c == nil && !set.unsettled || s.ctx.Err() != nil {
			set.working, set.source = false, nil
			s.mu.Unlock()
			return
		}
		set.source, set.unsettled = c, false
		hash := set.hash
		if c != nil {
			c.began = time.Now()
		}
		s.mu.Unlock()

		err := s.settle(set, hash, c)
		if s.ctx.Err() != nil {
			continue
		}

		var lost bool
		s.mu.Lock()
		switch {
		case c == nil:
		case err == nil:
			set.queue = nil // there is a point now
		default:
			set.notBefore[c.machine] = time.Now().Add(tryAfter)
			if _, never := errors.AsType[hopeless](err); never {
				set.notBefore[c.machine] = time.Now().Add(24 * time.Hour) // in case the label is not there
				if first := set.cold[c.hash]; first != nil && first.pod == c.pod.UID {
					first.hopeless, lost = true, true
				}
			}
		}
		s.mu.Unlock()
		if err != nil {
			s.Log.Warn("the ReplicaSet has no ready-point yet", "replicaSet", set.rs.namespace+"/"+set.rs.name, "error", err)
		}
		if lost {
			s.tell(set.rs.uid) // nobody has to wait for it any longer
		}
	}
}

// next takes the next candidate that has the inputs of now. With s.mu held.
func (set *set) next() *candidate {
	for len(set.queue) > 0 {
		c := set.queue[0]
		set.queue = set.queue[1:]
		if c.hash == set.hash {
			return c
		}
	}
	return nil
}

// settle brings a ReplicaSet's point to be ready and pinned. When there is no point it captures c, which is
// nil when there is no candidate. Steps that fail are tried again for a while.
func (s *Scaler) settle(set *set, hash string, c *candidate) error {
	until := time.Now().Add(tryFor)
	for wait := firstRetry; ; wait = min(2*wait, lastRetry) {
		err := s.step(set, hash, c)
		if err == nil {
			return nil
		}
		if _, never := errors.AsType[hopeless](err); never || client.IsClass(err, client.Missing) || client.IsClass(err, client.Invalid) ||
			client.IsClass(err, client.Forbidden) || errors.Is(err, errDropped) || time.Now().After(until) {
			return err
		}
		if client.MayHaveHappened(err) {
			wait = max(wait, settleTime)
		}
		s.Log.Info("a step towards the ready-point failed, and is tried again", "replicaSet", set.rs.namespace+"/"+set.rs.name, "error", err)
		sleep(s.ctx, wait)
		if s.ctx.Err() != nil {
			return s.ctx.Err()
		}
	}
}

// errDropped is for a candidate that is one no more.
var errDropped = errors.New("the replica cannot be captured")

// step looks at what points there are and takes it from there, so that a point which was made without an
// answer is found and not made again.
func (s *Scaler) step(set *set, hash string, c *candidate) error {
	s.points.forget()
	points, err := s.points.get(s.ctx)
	if err != nil {
		return fmt.Errorf("look for the ready-point: %w", err)
	}
	s.mu.Lock()
	points = s.current(points)
	s.mu.Unlock()
	is, point, _ := DeriveState(points, s.view(set.rs), hash)
	unsure := c != nil && c.unsure
	if unsure {
		c.unsure = false
		if point != nil && point.GetOf() == c.machine {
			s.captured(set, c)
		}
	}
	switch {
	case is == StateCapturing:
		if point, err = s.follow(point); err == nil {
			s.usable(set.rs, point)
		}
	case is.Forks():
		if unsure {
			s.usable(set.rs, point) // it was made after all
		}
	case c == nil:
		return nil
	default:
		if point, err = s.capture(set, c); err == nil {
			s.usable(set.rs, point)
		}
	}
	if err != nil {
		return err
	}
	return s.pin(point)
}

// usable says that a point became ready. The pods need not wait for the pin.
func (s *Scaler) usable(rs owner, point *modelpb.Point) {
	s.points.forget()
	s.event(rs, corev1.EventTypeNormal, EventCaptured, fmt.Sprintf("the pod %s was captured, and new pods are forked from it", point.GetLabels()[state.LabelPod]))
	s.tell(rs.uid)
}

// pin has every worker keep the point, so that forks start at full speed everywhere.
func (s *Scaler) pin(point *modelpb.Point) error {
	if point.GetPinned() != nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(s.ctx, callTime)
	defer cancel()
	chaos.At("capture.before-pin")
	if _, err := s.Virtax.Point.Pin(ctx, &pointpb.PinRequest{Point: point.GetId()}); err != nil {
		return fmt.Errorf("pin the ready-point: %w", err)
	}
	s.points.forget()
	return nil
}

// follow waits until a point is ready.
func (s *Scaler) follow(point *modelpb.Point) (*modelpb.Point, error) {
	select {
	case s.slots <- struct{}{}:
		defer func() { <-s.slots }()
	case <-s.ctx.Done():
		return nil, s.ctx.Err()
	}
	return s.untilReady(point)
}

func (s *Scaler) untilReady(point *modelpb.Point) (*modelpb.Point, error) {
	until := point.GetMade().AsTime().Add(captureTime)
	if soon := time.Now().Add(time.Minute); until.Before(soon) {
		until = soon // it is old, and may have become ready while nobody looked
	}
	for wait := firstRetry; ; wait = min(2*wait, lastRetry) {
		ctx, cancel := context.WithTimeout(s.ctx, readyLook)
		now, err := s.Virtax.PointReady(ctx, point.GetId())
		cancel()
		switch {
		case err == nil:
			return now, nil
		case s.ctx.Err() != nil:
			return nil, s.ctx.Err()
		case client.Is(err, client.CodePointFailed):
			return nil, fmt.Errorf("the capture failed: %s", now.GetFailed())
		case client.IsClass(err, client.Missing):
			return nil, errors.New("the point was removed before it was ready")
		case time.Now().After(until):
			why := fmt.Sprintf("it was not ready after %v", captureTime)
			s.mu.Lock()
			s.giveUp(point.GetId(), why)
			s.mu.Unlock()
			return nil, errors.New("the point is given up: " + why)
		}
		if !client.Is(err, client.CodeTimedOut) {
			s.Log.Info("the wait for a point broke, and goes on", "point", point.GetId(), "error", err)
		}
		sleep(s.ctx, wait)
	}
}

// capture makes a point of a replica and waits until it is ready.
func (s *Scaler) capture(set *set, c *candidate) (*modelpb.Point, error) {
	ctx, cancel := context.WithCancel(s.ctx)
	try := &attempt{cancel: cancel, over: make(chan struct{})}
	s.mu.Lock()
	_, leaves := s.leaving[c.machine]
	if !leaves {
		s.sources[c.machine] = try
	}
	s.mu.Unlock()
	if leaves {
		cancel()
		return nil, fmt.Errorf("%w: it is about to stop", errDropped)
	}
	defer func() {
		s.mu.Lock()
		delete(s.sources, c.machine)
		s.mu.Unlock()
		cancel()
		close(try.over)
	}()

	machine, err := s.fit(ctx, set, c)
	if err != nil {
		return nil, err
	}
	// Outside the slots, since it can take long and costs the cluster nothing.
	if err := s.warmUp(ctx, set.rs, c, machine); err != nil {
		return nil, err
	}
	select {
	case s.slots <- struct{}{}:
		defer func() { <-s.slots }()
	case <-ctx.Done():
		return nil, fmt.Errorf("%w: it is about to stop", errDropped)
	}
	// It may have waited long for its turn.
	if machine, err = s.fit(ctx, set, c); err != nil {
		return nil, err
	}
	config, ok := mapping.AgentConfig(machine)
	if !ok || config.Pod.UID != string(c.pod.UID) {
		return nil, fmt.Errorf("%w: its agent does not have the pod's configuration", errDropped)
	}
	if err := s.prepare(ctx, c, machine, config.Token); err != nil {
		return nil, err
	}

	labels := state.ForReadyPoint(s.Cluster, set.rs.namespace, string(set.rs.uid), set.rs.template, c.hash).
		With(state.LabelPod, c.pod.Name). // which a fork says it is from
		With(state.LabelPodUID, string(c.pod.UID))
	if s.Node != "" {
		labels = labels.With(state.LabelNode, s.Node)
	}
	if run := c.pod.Labels[state.LabelRun]; run != "" {
		labels = labels.With(state.LabelRun, run)
	}
	if err := labels.Validate(); err != nil {
		return nil, hopeless{fmt.Errorf("the point's labels: %w", err)}
	}
	s.mu.Lock()
	_, leaves = s.leaving[c.machine]
	try.asked = !leaves
	s.mu.Unlock()
	if leaves {
		return nil, fmt.Errorf("%w: it is about to stop", errDropped)
	}
	asked := time.Now()
	asking, done := context.WithTimeout(ctx, callTime)
	defer done()
	point, err := s.Virtax.Machine.Capture(asking, &machinepb.CaptureRequest{Machine: c.machine, Described: &modelpb.Described{
		Name: proto.String(state.ReadyPointName(string(set.rs.uid), set.rs.template)), Labels: &modelpb.Labels{Labels: labels},
	}})
	s.points.forget()
	if err != nil {
		c.unsure = client.MayHaveHappened(err)
		c.counted = !c.unsure
		return nil, fmt.Errorf("capture the replica %s: %w", c.pod.Name, err)
	}
	chaos.At("capture.after-capture")
	c.counted = false
	s.captured(set, c)
	if point, err = s.untilReady(point); err == nil {
		s.Metrics.Captured(time.Since(asked))
	}
	return point, err
}

// captured measures how long it took from the cold start until here, which is what the next pods wait for.
func (s *Scaler) captured(set *set, c *candidate) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if first := set.cold[c.hash]; first != nil && first.pod == c.pod.UID && first.timed {
		first.timed = false
		set.measured = min(time.Since(first.since), mostColdStart)
	}
}

// fit gives the candidate's machine as it is now, and an error when it cannot be captured.
func (s *Scaler) fit(ctx context.Context, set *set, c *candidate) (*clusterpb.Placed, error) {
	s.mu.Lock()
	current := set.hash == c.hash
	s.mu.Unlock()
	if !current {
		return nil, fmt.Errorf("%w: what it started with has changed since", errDropped)
	}
	ctx, cancel := context.WithTimeout(ctx, callTime)
	defer cancel()
	machine, err := s.Virtax.Machine.Get(ctx, &machinepb.GetRequest{Machine: c.machine})
	if err != nil {
		return nil, fmt.Errorf("look at the replica %s: %w", c.pod.Name, err)
	}
	has := machine.GetLabels()
	_, fork := has[state.LabelForkedFrom]
	switch {
	case fork, has[state.LabelInputsHash] != c.hash:
		return nil, fmt.Errorf("%w: its labels are of another start", errDropped)
	case !c.counted && spent(machine):
		return nil, hopeless{fmt.Errorf("no point can come of the replica %s: its warmup failed, or it was captured %d times", c.pod.Name, mostCaptures)}
	case machine.GetWanted() != modelpb.Phase_PHASE_RUNNING:
		return nil, fmt.Errorf("%w: it is not to run", errDropped)
	}
	return machine, nil
}

// prepare readies the replica, and counts the capture before it is asked for: one more than there were does
// no harm, and one less could.
func (s *Scaler) prepare(ctx context.Context, c *candidate, machine *clusterpb.Placed, token string) error {
	asking, cancel := context.WithTimeout(ctx, callTime)
	defer cancel()
	agent := agentv1.NewAgentClient(s.Virtax.GuestConn(c.machine, agentv1.ServiceName))
	if _, err := agent.PrepareFork(asking, &agentv1.PrepareForkRequest{Token: token}); err != nil {
		return fmt.Errorf("ready the replica %s for its capture: %w", c.pod.Name, err)
	}
	if c.counted {
		return nil // the last one was refused, as while another worker still holds the disk
	}
	with := counted(machine)
	if c.warmed {
		with[LabelWarmup] = warmupDone
	}
	if err := s.labelMachine(ctx, machine, with); err != nil {
		return fmt.Errorf("count the captures of the replica %s: %w", c.pod.Name, err)
	}
	c.counted = true
	return nil
}

// ErrSpent is for a machine that was captured as often as it may be.
var ErrSpent = fmt.Errorf("each capture adds a layer to its memory, and there were %d", mostCaptures)

// CountCapture is to be called before somebody else captures a machine.
func CountCapture(ctx context.Context, virtax *client.Client, machine *clusterpb.Placed) error {
	if captures(machine) >= mostCaptures {
		return ErrSpent
	}
	if err := labelMachine(ctx, virtax, machine, counted(machine)); err != nil {
		return fmt.Errorf("count the captures of the machine %s: %w", machine.GetId(), err)
	}
	return nil
}

func counted(machine *clusterpb.Placed) map[string]string {
	return map[string]string{LabelCaptures: strconv.Itoa(captures(machine) + 1)}
}

func (s *Scaler) labelMachine(ctx context.Context, machine *clusterpb.Placed, with map[string]string) error {
	return labelMachine(ctx, s.Virtax, machine, with)
}

// labelMachine adds to a machine's labels. virtax takes only the whole set.
func labelMachine(ctx context.Context, virtax *client.Client, machine *clusterpb.Placed, with map[string]string) error {
	ctx, cancel := context.WithTimeout(ctx, callTime)
	defer cancel()
	labels := state.Labels(machine.GetLabels())
	for key, value := range with {
		labels = labels.With(key, value)
	}
	_, err := virtax.Machine.Update(ctx, &machinepb.UpdateRequest{Machine: machine.GetId(), Described: &modelpb.Described{Labels: &modelpb.Labels{Labels: labels}}})
	return err
}

// warmUp runs the pod's warmup command. One whose end is not known is run again.
func (s *Scaler) warmUp(ctx context.Context, rs owner, c *candidate, machine *clusterpb.Placed) error {
	command := c.pod.Annotations[AnnotationWarmup]
	if command == "" || c.warmed || machine.GetLabels()[LabelWarmup] == warmupDone {
		return nil
	}
	// The cluster ends the command in time. This is for when its answer does not come.
	running, cancel := context.WithTimeout(ctx, warmupTime+callTime)
	defer cancel()
	// What it writes is not looked at: it can hold secrets.
	result, err := s.Virtax.Exec(running, c.machine, []string{"sh", "-c", command}, client.ExecOptions{Timeout: warmupTime, MaxOutput: 1})
	var why string
	switch {
	case ctx.Err() != nil:
		return fmt.Errorf("%w: it is about to stop", errDropped)
	case running.Err() != nil:
		why = fmt.Sprintf("it had not ended after %v", warmupTime)
	case err != nil:
		return fmt.Errorf("the warmup of the replica %s: %w", c.pod.Name, err)
	case result.Signal != "":
		why = fmt.Sprintf("it was ended by the signal %s, which also happens after %v", result.Signal, warmupTime)
	case result.Code != 0:
		why = fmt.Sprintf("it exited with code %d", result.Code)
	default:
		c.warmed = true
		return nil
	}
	s.event(rs, corev1.EventTypeWarning, EventWarmupFailed, fmt.Sprintf("the warmup in the pod %s failed, so it is not captured: %s", c.pod.Name, why))
	for wait := firstRetry; ctx.Err() == nil && wait < lastRetry; wait *= 2 {
		err := s.labelMachine(ctx, machine, map[string]string{LabelWarmup: warmupFailed})
		if err == nil || client.IsClass(err, client.Missing) {
			break
		}
		s.Log.Warn("the failed warmup could not be noted on the machine", "machine", c.machine, "error", err)
		sleep(ctx, wait)
	}
	return hopeless{fmt.Errorf("the warmup of the replica %s failed: %s", c.pod.Name, why)}
}
