package forkscale

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	appsv1listers "k8s.io/client-go/listers/apps/v1"
	corev1listers "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/record"

	"github.com/Manuel-dev01/vxlet/internal/metrics"
	"github.com/Manuel-dev01/vxlet/internal/state"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	clusterapi "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/cluster"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	pointpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/point"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

const (
	// callTime is how long one call of the API may take.
	callTime = 10 * time.Second
	// firstRetry and lastRetry bound the wait after a step that failed, which doubles each time.
	firstRetry, lastRetry = 200 * time.Millisecond, 5 * time.Second
	// forkTries is how often a pod is started by fork before it goes cold.
	forkTries = 2
	// pointTries is how many forks in a row may fail before their point is given up.
	pointTries = 3
	// leaseTime is how long a point stays for a pod that was given it and says nothing more.
	leaseTime = 2 * time.Minute
	// ReleaseTime is how long a machine that is to stop waits for its point.
	ReleaseTime = 30 * time.Second
	// turnTime is how long a pod lets an older one go first that has not asked yet.
	turnTime = 2 * time.Second
	// lagTime is how far behind the API server a lister may be.
	lagTime = 5 * time.Second
	// mostColdStart bounds what is taken for a cold start's time, and with it the hold.
	mostColdStart = 2 * time.Minute
	// keepUnready is the usual Config.KeepUnready. A machine that is to stop waits as long for its point, and the
	// other pods wait at least twice as long for this one. After it the memory has most likely been taken, and what
	// goes on is the writing of it.
	keepUnready = ReleaseTime
)

// The reasons of the events on a ReplicaSet.
const (
	EventUnsafe       = "ForkUnsafe"
	EventWarmupFailed = "WarmupFailed"
	EventCaptured     = "ReadyPointCaptured"
	EventForkFailed   = "ForkFailed"
	EventPaused       = "ForkPaused"
)

const waitsForFirst = "waiting for the first replica to be ready"

// Config is what a Scaler works with.
type Config struct {
	Virtax  *client.Client
	Cluster string // the vxlet cluster's name
	// Node is the Kubernetes node whose pods this is for. Of several nodes, one for each kind of processor, each
	// has points of its own: another knows neither their pods nor who forks from them.
	Node string

	Pods        corev1listers.PodLister
	ReplicaSets appsv1listers.ReplicaSetLister

	// Events takes the events, which are about ReplicaSets. It may be nil.
	Events record.EventRecorder
	// Changed is called when the pods of a ReplicaSet should be looked at again: those that wait ask Next,
	// and those that are ready call Ready. It is called from several goroutines, must not block, and can come
	// while a call of Next is still under way.
	Changed func(rs types.UID)
	// KeepUnready is how long a replica whose probes pass may be kept from being Ready so that it is captured
	// before anybody uses it. Zero stands for 30 seconds.
	KeepUnready time.Duration
	// Metrics may be nil.
	Metrics *metrics.Metrics
	Log     *slog.Logger
}

// Scaler owns the ready-points of a vxlet cluster. It says how each new pod starts, captures the first
// replica that is ready, and removes the points that are of no more use.
//
// What must outlast the controller is in the labels of points and machines. What a Scaler remembers only
// spares calls and keeps pods that ask together apart, and one that starts anew does without it.
type Scaler struct {
	Config
	ctx      context.Context // ends what goes on in the background
	began    time.Time
	points   listing[*modelpb.Point]
	machines listing[*clusterpb.Placed]
	slots    chan struct{} // one for each capture under way
	look     chan struct{} // has the points looked at soon

	// mu guards what follows. It is not held during a call of the API or of a function of the Config.
	mu       sync.Mutex
	sets     map[types.UID]*set
	leases   map[string]map[types.UID]time.Time // by point and pod: until when
	failures map[string]int                     // by point: the forks in a row that failed
	givenUp  map[string]string                  // by point: why, until its label says so
	removing map[string]time.Time               // points that are being removed: since when
	leaving  map[string]time.Time               // machines that are to stop: since when
	sources  map[string]*attempt                // the captures under way, by machine
	measured map[types.UID]measure              // by Deployment: the last of its ReplicaSets' cold starts
}

// measure is how long a cold start took, and when that was known.
type measure struct {
	took time.Duration
	at   time.Time
}

// set is what is remembered of a ReplicaSet.
type set struct {
	rs     owner
	now    Now                      // what its pods get
	since  time.Time                // when that became something else
	why    []string                 // what of it did, as far as is known
	paused string                   // the point of which an event said that it is not used any more for that
	cold   map[types.UID]*coldStart // the replicas that may become the point, by pod
	pods   map[types.UID]*asker
	warned bool // of a template that cannot be forked
	// measured is how long it last took from a cold start to the capture.
	measured   time.Duration
	deployment types.UID // whose ReplicaSet it is, once known

	queue     []*candidate
	source    *candidate // the one being worked on
	working   bool       // a goroutine sees to the ReplicaSet's point
	unsettled bool       // there is a point to see to, whether or not there is a candidate
	// notBefore has the machines that could not be captured, and when to try them again.
	notBefore map[string]time.Time

	seen           string // what there was to fork from when Changed was last called
	missing, empty time.Time
}

// coldStart is a replica that started cold.
type coldStart struct {
	pod   types.UID
	label string // of what it got
	since time.Time
	// timed says that how long it takes is measured: not for one that a controller before this one sent, nor
	// for one that was captured already.
	timed bool
	// hopeless says that no point will come of it.
	hopeless bool
}

// asker is a pod that asked how to start.
type asker struct {
	last   time.Time
	waits  time.Time // since when it waits for a first replica
	failed int       // forks
}

// New makes a Scaler, whose work in the background ends with ctx. Call Run as well.
func New(ctx context.Context, config Config) *Scaler {
	if config.Log == nil {
		config.Log = slog.New(slog.DiscardHandler)
	}
	config.KeepUnready = cmp.Or(config.KeepUnready, keepUnready)
	s := &Scaler{
		Config: config, ctx: ctx, began: time.Now(),
		slots: make(chan struct{}, capturesAtOnce), look: make(chan struct{}, 1),
		sets: map[types.UID]*set{}, leases: map[string]map[types.UID]time.Time{}, failures: map[string]int{},
		givenUp: map[string]string{}, removing: map[string]time.Time{}, leaving: map[string]time.Time{}, sources: map[string]*attempt{},
		measured: map[types.UID]measure{},
	}
	s.points.ctx, s.machines.ctx = ctx, ctx
	s.points.call = func(ctx context.Context) ([]*modelpb.Point, error) {
		list, err := s.Virtax.Point.List(ctx, &pointpb.ListRequest{Matching: &modelpb.Matching{Labels: state.ForCluster(s.Cluster, state.RoleReadyPoint)}})
		return list.GetPoints(), err
	}
	s.machines.call = func(ctx context.Context) ([]*clusterpb.Placed, error) {
		list, err := s.Virtax.Machine.List(ctx, &machinepb.ListRequest{Matching: &modelpb.Matching{Labels: state.ForCluster(s.Cluster, state.RolePod)}})
		return list.GetMachines(), err
	}
	return s
}

// Run follows the points until ctx ends: it goes on with the captures of a controller before this one, says
// what changed, and removes what is of no more use. It returns early only when following cannot go on, as
// when the key is not accepted.
func (s *Scaler) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go s.sweeps(ctx)
	return s.Virtax.Follow(ctx, client.Handler{
		Resync: func(context.Context) { s.news() },
		Event: func(_ context.Context, event *clusterapi.Event) {
			switch event.GetWhat().(type) {
			case *clusterapi.Event_PointCaptured, *clusterapi.Event_PointReady, *clusterapi.Event_PointFailed, *clusterapi.Event_PointRemoved:
				s.news()
			}
		},
		Broke: func(err error) { s.Log.Info("the event stream broke", "error", err) },
	})
}

// news is for when the points are no longer as they were listed.
func (s *Scaler) news() {
	s.points.forget()
	s.sweepSoon()
}

func (s *Scaler) sweepSoon() {
	select {
	case s.look <- struct{}{}:
	default: // it will look anyway
	}
}

// Next says what a pod that has no machine does now. gets is what the pod would start with. With ActionFork the
// point comes with it, and is kept until Forked is called for the pod or two minutes have passed.
func (s *Scaler) Next(ctx context.Context, pod *corev1.Pod, gets Now) (Decision, *modelpb.Point, error) {
	rs, ok := ownerOf(pod)
	if !ok || !Wants(pod) || gets.Label == "" || s.refused(rs, pod) {
		return Decision{Action: ActionCold}, nil, nil
	}
	points, err := s.points.get(ctx)
	if err != nil {
		return Decision{}, nil, fmt.Errorf("look for the ready-point: %w", err)
	}
	pods, err := s.replicas(rs, pod)
	if err != nil {
		return Decision{}, nil, err
	}
	if found, err := s.ReplicaSets.ReplicaSets(rs.namespace).Get(rs.name); err == nil && found.UID == rs.uid {
		s.mu.Lock()
		s.set(rs).deployment = deploymentOf(found)
		s.mu.Unlock()
	} // Else the lister does not have it yet, and nothing is known of the ReplicaSets before it.
	decision, point, known := s.decide(rs, pod, gets, points, pods, nil)
	if !known {
		// Nobody of whom this controller knows starts cold. The machines say whether one did before it.
		machines, err := s.machines.get(ctx)
		if err != nil {
			return Decision{}, nil, fmt.Errorf("look for a replica that started cold: %w", err)
		}
		decision, point, _ = s.decide(rs, pod, gets, points, pods, &machines)
	}
	return decision, point, nil
}

// refused says whether a pod cannot be forked, and says why on its ReplicaSet the first time.
func (s *Scaler) refused(rs owner, pod *corev1.Pod) bool {
	found := whyUnsafe(rs, pod)
	if len(found) == 0 {
		return false
	}
	s.mu.Lock()
	set := s.set(rs)
	warned := set.warned
	set.warned = true
	s.mu.Unlock()
	if !warned {
		why := make([]string, len(found))
		for i, one := range found {
			why[i] = string(one.Reason) + ": " + one.Message
		}
		s.event(rs, corev1.EventTypeWarning, EventUnsafe, "its pods start cold, since they cannot be forked. "+strings.Join(why, "; "))
	}
	return true
}

// replicas are the ReplicaSet's pods that are to run, and the one that asks, which the lister may not have
// yet.
func (s *Scaler) replicas(rs owner, asks *corev1.Pod) (map[types.UID]*corev1.Pod, error) {
	list, err := s.Pods.Pods(rs.namespace).List(labels.SelectorFromSet(labels.Set{appsv1.DefaultDeploymentUniqueLabelKey: rs.template}))
	if err != nil {
		return nil, fmt.Errorf("list the ReplicaSet's pods: %w", err)
	}
	pods := map[types.UID]*corev1.Pod{asks.UID: asks}
	for _, pod := range list {
		if of, ok := ownerOf(pod); ok && of.uid == rs.uid && pod.DeletionTimestamp == nil &&
			pod.Status.Phase != corev1.PodSucceeded && pod.Status.Phase != corev1.PodFailed {
			pods[pod.UID] = pod
		}
	}
	return pods, nil
}

// decide works out what a pod does from what was read. It gives false when it has to know the machines for
// that, which are nil when they were not read.
func (s *Scaler) decide(rs owner, pod *corev1.Pod, gets Now, points []*modelpb.Point, pods map[types.UID]*corev1.Pod, machines *[]*clusterpb.Placed) (Decision, *modelpb.Point, bool) {
	cold := Decision{Action: ActionCold}
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	set := s.set(rs)
	s.has(set, gets, now)
	set.empty = time.Time{}
	one := set.pods[pod.UID]
	if one == nil {
		one = &asker{}
		set.pods[pod.UID] = one
	}
	one.last = now
	if one.failed >= forkTries {
		return cold, nil, true
	}

	is, point, _ := DeriveState(s.current(points), s.view(rs), gets)
	if is.Forks() {
		if s.leases[point.GetId()] == nil {
			s.leases[point.GetId()] = map[types.UID]time.Time{}
		}
		s.leases[point.GetId()][pod.UID] = now.Add(leaseTime)
		return Decision{Action: ActionFork}, proto.CloneOf(point), true
	}
	if is == StateInvalid {
		// It is as good as none, and is removed in time. Taken as it is, it would send every pod that asks
		// meanwhile to start cold.
		is = StateNone
		s.sweepSoon()
	}

	var replica ColdReplica
	if is == StateNone {
		for uid, one := range set.cold {
			if pods[uid] == nil && now.Sub(one.since) > lagTime {
				delete(set.cold, uid) // it was deleted, or its machine failed
			}
		}
		first := set.first(gets)
		if first == nil && machines == nil {
			return Decision{}, nil, false
		}
		if first == nil {
			if first = startedCold(*machines, pods, gets); first != nil {
				set.cold[first.pod] = first
			}
		}
		switch {
		case first == nil:
			// The oldest goes first, so that another controller would pick the same. One that has not asked
			// yet is given a moment to.
			if (one.waits.IsZero() || now.Before(one.waits.Add(turnTime))) && set.oldest(pods, *machines, pod) != pod.UID {
				if one.waits.IsZero() {
					one.waits = now
				}
				return Decision{Action: ActionWait, Until: one.waits.Add(turnTime), Message: waitsForFirst}, nil, true
			}
			set.cold[pod.UID] = &coldStart{pod: pod.UID, label: gets.Label, since: now, timed: true}
			return cold, nil, true
		case first.pod == pod.UID, first.hopeless:
			return cold, nil, true
		}
		replica = ColdReplica{Running: true, Since: first.since}
		if at := set.source; at != nil && gets.Same(at.label) && at.began.After(replica.Since) {
			replica.Since = at.began // a replica that ran before is being captured now
		}
		if !one.waits.IsZero() && one.waits.Before(replica.Since) {
			replica.Since = one.waits // no pod waits its time again for a replica that came after another
		}
	}
	decision := Hold(is, replica, s.coldStart(set), now)
	if is == StateNone && decision.Action == ActionWait && one.waits.IsZero() {
		one.waits = now
	}
	return decision, nil, true
}

// coldStart is how long a cold start of a ReplicaSet's pods can be expected to take, and 0 when nothing is known. A
// new one goes by the last of its Deployment, or each rollout of an application that starts slowly would have all its
// pods give up waiting and start cold together. The new template may take longer than the last did, so that can only
// make them wait longer than they would without it. With s.mu held.
func (s *Scaler) coldStart(set *set) time.Duration {
	if set.measured > 0 {
		return set.measured
	}
	if last, there := s.measured[set.deployment]; there {
		return max(last.took, defaultHold/2)
	}
	return 0
}

// first is the replica that started cold first, of those that got what a pod would get now.
func (set *set) first(gets Now) (first *coldStart) {
	for _, one := range set.cold {
		if gets.Same(one.label) && (first == nil || cmp.Or(one.since.Compare(first.since), cmp.Compare(one.pod, first.pod)) < 0) {
			first = one
		}
	}
	return first
}

// startedCold finds the replica that started cold first with these inputs, by the machines' labels.
func startedCold(machines []*clusterpb.Placed, pods map[types.UID]*corev1.Pod, gets Now) *coldStart {
	var first *coldStart
	for _, machine := range machines {
		has := machine.GetLabels()
		pod := types.UID(has[state.LabelPodUID])
		if _, fork := has[state.LabelForkedFrom]; fork || !gets.Same(has[state.LabelInputsHash]) || pods[pod] == nil || stopped(machine) {
			continue
		}
		if made := machine.GetMade().AsTime(); first == nil || made.Before(first.since) {
			first = &coldStart{pod: pod, label: has[state.LabelInputsHash], since: made, hopeless: spent(machine)}
		}
	}
	return first
}

// stopped says whether a machine has ended and is not to run again.
func stopped(machine *clusterpb.Placed) bool {
	return machine.GetPhase() == modelpb.Phase_PHASE_STOPPED && machine.GetWanted() == modelpb.Phase_PHASE_STOPPED
}

// oldest is the pod that starts cold when none has: the oldest of those on the same node that have no
// machine and were not told to wait.
func (set *set) oldest(pods map[types.UID]*corev1.Pod, machines []*clusterpb.Placed, asks *corev1.Pod) types.UID {
	has := map[types.UID]bool{}
	for _, machine := range machines {
		has[types.UID(machine.GetLabels()[state.LabelPodUID])] = true
	}
	first := asks
	for uid, pod := range pods {
		one := set.pods[uid]
		if has[uid] || pod.Spec.NodeName != asks.Spec.NodeName || one != nil && !one.waits.IsZero() && uid != asks.UID {
			continue
		}
		if cmp.Or(pod.CreationTimestamp.Compare(first.CreationTimestamp.Time), cmp.Compare(uid, first.UID)) < 0 {
			first = pod
		}
	}
	return first.UID
}

// set is what is remembered of a ReplicaSet. With s.mu held, as for the methods below.
func (s *Scaler) set(rs owner) *set {
	one := s.sets[rs.uid]
	if one == nil {
		one = &set{rs: rs, cold: map[types.UID]*coldStart{}, pods: map[types.UID]*asker{}, notBefore: map[string]time.Time{}}
		s.sets[rs.uid] = one
	}
	return one
}

// has notes what a pod of the ReplicaSet gets now. When that is something else than before, the next sweep says so.
// With s.mu held.
func (s *Scaler) has(set *set, gets Now, now time.Time) {
	if !gets.Same(set.now.Label) {
		set.since, set.why = now, gets.changedSince(set.now)
		if set.now.Label != "" {
			s.sweepSoon()
		}
	}
	set.now = gets
}

func (s *Scaler) view(rs owner) ReplicaSetView {
	return ReplicaSetView{Cluster: s.Cluster, UID: string(rs.uid), TemplateHash: rs.template}
}

// current is the points as they are now, with what was decided since they were listed.
func (s *Scaler) current(points []*modelpb.Point) []*modelpb.Point {
	now := make([]*modelpb.Point, 0, len(points))
	for _, point := range points {
		if _, there := s.removing[point.GetId()]; there || !s.owns(point) {
			continue
		}
		if why, there := s.givenUp[point.GetId()]; there {
			point = proto.CloneOf(point)
			point.Labels = state.Labels(point.Labels).With(LabelInvalid, why)
		}
		now = append(now, point)
	}
	return now
}

// owns says whether a point is for the pods of this node.
func (s *Scaler) owns(point *modelpb.Point) bool {
	node := point.GetLabels()[state.LabelNode]
	return node == "" || node == s.Node
}

// Forked says how the start of a pod from a point went: with a nil error, that the pod has an identity of
// its own. Call it for each try, after what is left of one that failed was removed. The error is not
// repeated in an event unless the cluster gave it, since a pod's own command may have written a secret.
func (s *Scaler) Forked(pod *corev1.Pod, point string, err error) {
	rs, ok := ownerOf(pod)
	if !ok {
		return
	}
	var failed, changed bool
	outcome := metrics.ForkFailed
	s.mu.Lock()
	delete(s.leases[point], pod.UID)
	set := s.set(rs)
	_, before := s.givenUp[point]
	switch {
	case err == nil:
		outcome = metrics.ForkOK
		delete(s.failures, point)
		delete(set.pods, pod.UID)
	case client.Is(err, "no-such-point"), client.Is(err, client.CodePointFailed):
		outcome = metrics.ForkNoPoint
		changed = true // the pod is not to blame, and no other may be sent the same way
	case !tells(err):
		outcome = metrics.ForkUnavailable
	default:
		if one := set.pods[pod.UID]; one != nil {
			one.failed++
		} else {
			set.pods[pod.UID] = &asker{last: time.Now(), failed: 1}
		}
		s.failures[point]++
		if s.failures[point] >= pointTries && !before {
			s.giveUp(point, fmt.Sprintf("%d forks in a row failed", pointTries))
			failed, changed = true, true
		}
	}
	s.mu.Unlock()
	s.Metrics.Forked(outcome)

	if err != nil {
		s.Log.Warn("a fork failed", "pod", pod.Namespace+"/"+pod.Name, "point", point, "error", said(err))
	}
	if failed {
		s.event(rs, corev1.EventTypeWarning, EventForkFailed,
			fmt.Sprintf("%d forks in a row failed, so their ready-point is given up and another is captured from a replica that starts cold. The last: %s", pointTries, said(err)))
	}
	if changed {
		s.news()
		s.tell(rs.uid)
	}
}

// tells says whether the failure of a fork says something of its point. It does not when the cluster could
// not be asked, or has no room: a cold start would have met the same.
func tells(err error) bool {
	if client.IsClass(err, client.Exhausted) || client.IsClass(err, client.Forbidden) || errors.Is(err, context.Canceled) {
		return false
	}
	for _, code := range []string{client.CodeNoLeader, client.CodeAPIUnreachable, client.CodeConnectionLost, client.CodeOutcomeUnknown, client.CodeCancelled, client.CodeClosed} {
		if client.Is(err, code) {
			return false
		}
	}
	return true
}

// said is an error for a person. One that the cluster did not give may hold what a command wrote, and with
// it a secret.
func said(err error) string {
	if failure, ok := errors.AsType[*client.Failure](client.FromError(err)); ok {
		return failure.Error()
	}
	return "the pod could not take up its identity, and its status says why"
}

// giveUp has a point used no more, at once here and by its label for the controllers after this one. With
// s.mu held.
func (s *Scaler) giveUp(point, why string) {
	if _, there := s.givenUp[point]; there {
		return
	}
	s.givenUp[point] = why
	delete(s.failures, point)
	go s.markInvalid(point)
}

func (s *Scaler) markInvalid(id string) {
	for wait := firstRetry; s.ctx.Err() == nil; wait = min(2*wait, time.Minute) {
		err := s.label(id)
		if err == nil || client.IsClass(err, client.Missing) {
			s.news()
			return
		}
		s.Log.Warn("a point that was given up could not be labelled, and it will be tried again", "point", id, "error", err)
		sleep(s.ctx, wait)
	}
}

func (s *Scaler) label(id string) error {
	ctx, cancel := context.WithTimeout(s.ctx, callTime)
	defer cancel()
	s.mu.Lock()
	why, there := s.givenUp[id]
	s.mu.Unlock()
	if !there {
		return nil // it is gone
	}
	point, err := s.Virtax.Point.Get(ctx, &pointpb.GetRequest{Point: id})
	if err != nil {
		return err
	}
	_, err = s.Virtax.Point.Update(ctx, &pointpb.UpdateRequest{Point: id, Described: &modelpb.Described{
		Labels: &modelpb.Labels{Labels: state.Labels(point.GetLabels()).With(LabelInvalid, why)},
	}})
	return err
}

// Leaves says that a machine is about to be released, so that no capture of it begins from now on.
func (s *Scaler) Leaves(machine string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, there := s.leaving[machine]; !there {
		s.leaving[machine] = time.Now()
	}
}

// Captured is to be called when somebody else has captured a machine.
func (s *Scaler) Captured() { s.points.forget() }

// Release is to be called before a machine is stopped, hibernated or removed. It returns once no capture
// needs the machine any more, and at the latest 30 seconds after it was first called for it; the capture is
// then lost. An error is ctx's: without one the machine may go.
func (s *Scaler) Release(ctx context.Context, machine string) error {
	s.mu.Lock()
	first, again := s.leaving[machine]
	if !again {
		first = time.Now()
		s.leaving[machine] = first // no capture of it begins from now on
	}
	under := s.sources[machine]
	if under != nil && !under.asked {
		under.cancel()
	}
	s.mu.Unlock()
	bounded, cancel := context.WithDeadline(ctx, first.Add(ReleaseTime))
	defer cancel()
	if under != nil {
		select {
		case <-under.over:
		case <-bounded.Done():
		}
	}
	// A point of it that is not ready can also be of a controller before this one.
	over := map[string]bool{}
	for wait := firstRetry; bounded.Err() == nil; {
		points, err := s.points.get(bounded)
		if err == nil {
			var needs string
			for _, point := range points {
				if point.GetOf() == machine && !point.GetReady() && point.Failed == nil && !over[point.GetId()] {
					needs = point.GetId()
				}
			}
			if needs == "" {
				return nil
			}
			_, err = s.Virtax.PointReady(bounded, needs)
			if err == nil || client.Is(err, client.CodePointFailed) || client.IsClass(err, client.Missing) {
				over[needs] = true
				continue
			}
		}
		sleep(bounded, wait)
		wait = min(2*wait, lastRetry)
	}
	if ctx.Err() == nil {
		s.Log.Warn("a machine is stopped before its point is ready", "machine", machine)
	}
	return ctx.Err()
}

// Stays says that a machine that Release was called for runs again and may be captured.
func (s *Scaler) Stays(machine string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.leaving, machine)
}

// Gone is to be called when a pod is deleted or has ended. When it was the first replica, for whose memory
// others wait, another takes its place at once.
func (s *Scaler) Gone(pod *corev1.Pod) {
	rs, ok := ownerOf(pod)
	if !ok || !Wants(pod) {
		return
	}
	s.mu.Lock()
	set, first := s.sets[rs.uid], false
	if set != nil {
		delete(set.pods, pod.UID)
		_, first = set.cold[pod.UID]
		delete(set.cold, pod.UID)
	}
	s.mu.Unlock()
	if first {
		s.tell(rs.uid)
	}
}

// Resized is to be called when a pod that runs is no longer like the others of its ReplicaSet, once its machine's label
// says so and after Release. When others wait for its memory, another takes its place at once.
func (s *Scaler) Resized(pod *corev1.Pod, machine string) {
	s.machines.forget() // the last list has it as it was
	s.Stays(machine)
	s.Gone(pod)
}

// Holds says whether a point still refers to what a pod had to itself. A point names the secret stores of
// the machine it was captured from, the pod's own among them, and a fork starts with them. So that store has
// to stay for as long as this says so, also when the pod is gone.
func (s *Scaler) Holds(ctx context.Context, pod types.UID) (bool, error) {
	points, err := s.points.get(ctx)
	if err != nil {
		return false, fmt.Errorf("look for the points of a pod: %w", err)
	}
	for _, point := range points {
		// A point that one pod starts from has the UID of that pod, and refers to what its source had.
		has := point.GetLabels()
		if has[state.LabelSourceUID] == string(pod) || has[state.LabelPodUID] == string(pod) && has[state.LabelPodFork] == "" {
			return true, nil
		}
	}
	return false, nil
}

func (s *Scaler) tell(rs types.UID) {
	if s.Changed != nil {
		s.Changed(rs)
	}
}

// mostMessage is how long an event's message may be.
const mostMessage = 1024

func (s *Scaler) event(rs owner, kind, reason, message string) {
	if s.Events == nil || rs.name == "" {
		return
	}
	if len(message) > mostMessage {
		message = strings.ToValidUTF8(message[:mostMessage-3], "") + "..."
	}
	s.Events.Event(&corev1.ObjectReference{
		Kind: string(OwnerReplicaSet), APIVersion: appsv1.SchemeGroupVersion.String(), Namespace: rs.namespace, Name: rs.name, UID: rs.uid,
	}, kind, reason, message)
}

func sleep(ctx context.Context, d time.Duration) {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}
