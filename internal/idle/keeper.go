package idle

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
)

const (
	// looksInWindow is how often the pods are looked at while they have to be unused, and lookMost the longest time
	// between two looks. The use of the processor is taken over that time, so that one short task does not count
	// for much.
	looksInWindow = 5
	lookMost      = time.Minute
	// mostUse is how much of a core a pod may use that is not in use.
	mostUse = 0.02
	// askTime is how long an agent may take to answer, and checkTime the relay.
	askTime, checkTime = 5 * time.Second, 2 * time.Second
	// asksAtOnce bounds the pods that are asked at one time.
	asksAtOnce = 16
	// clearTries is how often a look is tried again that a probe fell into, and clearAgain how long after.
	clearTries, clearAgain = 10, 100 * time.Millisecond
)

// set is the pods of one ReplicaSet.
type set struct {
	name     string
	pods     []Pod
	next     time.Time // when they are to be looked at
	looking  bool      // that goes on, with the set's own goroutine
	watched  map[types.UID]*watched
	said     string // why they cannot sleep, as was told last
	finished chan struct{}
}

// watched is a pod that was looked at.
type watched struct {
	last  *sample
	quiet time.Time // since when nobody used it, and zero when that is not known
	uses  uint64
}

// sample is what a pod had done until some moment.
type sample struct {
	at       time.Time
	accepted uint64 // connections
	probed   uint64 // those of them that were probes
	used     uint64 // of the processor, in nanoseconds
	open     uint32 // connections from outside that are open at that moment
}

// visited says whether somebody connected to a pod between two samples. What does not fit counts as such.
func (s sample) visited(before sample) string {
	switch {
	case s.used == 0 || s.used < before.used || s.accepted < before.accepted || s.probed < before.probed:
		return "its counters began anew"
	case s.accepted-before.accepted != s.probed-before.probed:
		return "it accepted a connection"
	}
	return ""
}

// since says how a pod was used between two samples, and nothing when it was not.
func (s sample) since(before sample) string {
	visited := s.visited(before)
	switch {
	case visited != "":
		return visited
	case s.open > 0 || before.open > 0: // it is used until its connections end, not only when they begin
		return "it has or had a connection open"
	case float64(s.used-before.used) >= mostUse*float64(s.at.Sub(before.at)):
		return "it used the processor"
	}
	return ""
}

// Run watches the pods until ctx ends.
func (m *Manager) Run(ctx context.Context) error {
	sets := map[types.UID]*set{}
	var looks sync.WaitGroup
	defer looks.Wait()
	ticks := time.NewTicker(m.Times.Tick)
	defer ticks.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticks.C:
		}
		now := map[types.UID][]Pod{}
		for _, pod := range m.Pods.Sleepers() {
			if of := owner(pod.Pod); of != nil {
				now[of.UID] = append(now[of.UID], pod)
			}
		}
		for uid, pods := range now {
			s := sets[uid]
			if s == nil {
				s = &set{name: owner(pods[0].Pod).Name, watched: map[types.UID]*watched{}, finished: make(chan struct{}, 1)}
				sets[uid] = s
			}
			select {
			case <-s.finished:
				s.looking = false
			default:
			}
			if s.looking || time.Now().Before(s.next) {
				continue
			}
			slices.SortFunc(pods, func(a, b Pod) int { return cmp.Compare(a.Name, b.Name) })
			s.pods, s.looking = pods, true
			looks.Go(func() {
				m.look(ctx, s)
				s.finished <- struct{}{}
			})
		}
		maps.DeleteFunc(sets, func(uid types.UID, _ *set) bool { return now[uid] == nil })
	}
}

// look sees whether the pods of a set are used, and puts them to sleep when they were not for long enough.
func (m *Manager) look(ctx context.Context, s *set) {
	log := m.Log.With("replicaset", s.pods[0].Namespace+"/"+s.name)
	window, sleeps, err := m.window(s.pods)
	every := min(max(window/looksInWindow, m.Times.Tick), lookMost)
	defer func() { s.next = time.Now().Add(every) }()
	if err == nil && sleeps && m.Listener == nil {
		err = errors.New("vxlet takes no connections for sleeping pods (up --wake-listen, --wake-ports)")
	}
	var asleep, awake []Pod
	for _, pod := range s.pods {
		switch pod.State {
		case Sleeping:
			asleep = append(asleep, pod)
		case Awake:
			awake = append(awake, pod)
		}
	}
	if err != nil || !sleeps {
		// Those that sleep already would never wake, or are not to sleep any more.
		for _, pod := range asleep {
			log.Info("a pod is woken, which is not to sleep", "pod", pod.Name, "why", err)
			m.Pods.Waken(pod.UID)
		}
		if err != nil {
			m.tellOnce(s, err)
		}
		return
	}
	if len(asleep) > 0 { // somebody may have made another Service for them, or have hibernated them by hand
		if services, err := m.services(asleep[0].Pod); err == nil {
			if err := m.assignAll(ctx, services); err != nil {
				log.Warn("a Service could not be made to wake its pods", "error", err)
			}
		}
	}

	used := m.see(ctx, s, awake)
	for pod, why := range used {
		log.Debug("a pod is in use", "pod", pod, "why", why)
	}
	if len(used) > 0 {
		for _, pod := range asleep { // the first was woken, and then the controller ended
			m.Pods.Waken(pod.UID)
		}
		return
	}
	if len(awake) == 0 || len(awake)+len(asleep) < len(s.pods) || !m.whole(s) {
		return
	}
	for _, pod := range awake {
		if quiet := s.watched[pod.UID].quiet; quiet.IsZero() || time.Since(quiet) < window {
			return
		}
	}
	err = m.lull(ctx, s, awake, window)
	for _, one := range s.watched { // if they do not sleep now, they are to be unused for as long again
		one.quiet = time.Now()
	}
	if because, is := errors.AsType[cannot](err); is {
		m.tellOnce(s, because)
	} else if err != nil {
		log.Info("the pods stay awake", "why", err)
	} else {
		s.said = ""
		log.Info("the pods sleep", "pods", len(awake), "unused_for", window)
	}
}

// window is how long the pods of a set have to be unused, and whether they are to sleep at all.
func (m *Manager) window(pods []Pod) (longest time.Duration, sleeps bool, err error) {
	for _, pod := range pods {
		after, err := After(pod.Pod)
		if err != nil || after == 0 {
			return 0, false, err
		}
		if after < m.Times.Least {
			return 0, false, fmt.Errorf("%s: %s is less than %s", AnnotationAfter, after, m.Times.Least)
		}
		longest = max(longest, after)
	}
	return longest, true, nil
}

// tellOnce has an event say why pods cannot sleep, and not again before it is another reason.
func (m *Manager) tellOnce(s *set, why error) {
	if s.said == why.Error() {
		return
	}
	s.said = why.Error()
	m.Log.Warn("pods cannot sleep", "replicaset", s.pods[0].Namespace+"/"+s.name, "why", why)
	for _, pod := range s.pods {
		m.event(pod.Pod, corev1.EventTypeWarning, reasonCannot, "It cannot sleep while it is not used: %v", why)
	}
}

// whole says whether a ReplicaSet has all of its pods, and all of them are here.
func (m *Manager) whole(s *set) bool {
	of := owner(s.pods[0].Pod)
	rs, err := m.ReplicaSets.ReplicaSets(s.pods[0].Namespace).Get(of.Name)
	return err == nil && rs.UID == of.UID && rs.DeletionTimestamp == nil && (rs.Spec.Replicas == nil && len(s.pods) == 1 ||
		rs.Spec.Replicas != nil && int(*rs.Spec.Replicas) == len(s.pods))
}

// see looks at the pods that are awake. It gives those that were used since the last look, and why.
func (m *Manager) see(ctx context.Context, s *set, awake []Pod) map[string]string {
	maps.DeleteFunc(s.watched, func(uid types.UID, _ *watched) bool {
		return !slices.ContainsFunc(awake, func(pod Pod) bool { return pod.UID == uid })
	})
	why := make([]string, len(awake))
	var asking errgroup.Group
	asking.SetLimit(asksAtOnce)
	for i, pod := range awake {
		one := s.watched[pod.UID]
		if one == nil {
			one = &watched{uses: pod.Uses}
			s.watched[pod.UID] = one
		}
		asking.Go(func() error {
			why[i] = m.seeOne(ctx, pod, one)
			return nil
		})
	}
	_ = asking.Wait()
	used := map[string]string{}
	for i, pod := range awake {
		if why[i] != "" {
			used[pod.Name] = why[i]
		}
	}
	return used
}

func (m *Manager) seeOne(ctx context.Context, pod Pod, one *watched) (used string) {
	now, err := m.sample(ctx, pod)
	switch {
	case err != nil: // nobody knows what it does, which is no reason to wake others
		m.Log.Debug("a pod does not say whether it is used", "pod", pod.Namespace+"/"+pod.Name, "error", err)
		one.last, one.quiet = nil, time.Time{}
		return ""
	case pod.InUse || pod.Uses != one.uses:
		used = "somebody uses kubectl on it, or it serves a connection that woke it"
	case one.last != nil:
		used = now.since(*one.last)
	}
	one.last, one.uses = &now, pod.Uses
	if used != "" || one.quiet.IsZero() {
		one.quiet = now.at
	}
	return used
}

var errNeverClear = errors.New("a probe is always under way")

// sample asks a pod's agent what it has done. No probe may be under way meanwhile, or nobody could tell whether its
// connection is among those that the agent counted.
func (m *Manager) sample(ctx context.Context, pod Pod) (sample, error) {
	agent := agentv1.NewAgentClient(m.Virtax.GuestConn(pod.Machine, agentv1.ServiceName))
	for range clearTries {
		_, before, settled := pod.Probes.Seen()
		if settled {
			call, cancel := context.WithTimeout(ctx, askTime)
			said, err := agent.Stats(call, &agentv1.StatsRequest{})
			cancel()
			if err != nil {
				return sample{}, err
			}
			if connected, after, _ := pod.Probes.Seen(); after == before {
				return sample{at: time.Now(), accepted: said.GetConnectionsAccepted(), probed: connected, used: said.GetCpuUsageCoreNanoseconds(), open: said.GetConnectionsOpen()}, nil
			}
		}
		if !wait(ctx, clearAgain) {
			return sample{}, ctx.Err()
		}
	}
	return sample{}, errNeverClear
}

// lull puts pods to sleep that were not used. An error says why they stay awake, and then they are as before.
func (m *Manager) lull(ctx context.Context, s *set, pods []Pod, window time.Duration) (err error) {
	services, err := m.services(pods[0].Pod)
	if err != nil {
		return err
	}
	if err := m.assignAll(ctx, services); errors.Is(err, errNoPort) {
		return cannot{err}
	} else if err != nil {
		return err
	}
	if err := m.check(ctx, pods[0]); err != nil {
		return err
	}
	if err := m.visited(ctx, pods); err != nil {
		return err
	}
	for _, pod := range pods {
		if m.Captured == nil {
			break
		}
		if captured, err := m.Captured(ctx, pod.Machine); captured || err != nil {
			return errors.Join(fmt.Errorf("the machine of the pod %s may be being captured", pod.Name), err)
		}
	}

	// From here on the connections come to vxlet, which can still give them to the pods.
	defer func() {
		if err != nil {
			for _, pod := range pods {
				m.Pods.Waken(pod.UID)
			}
		}
	}()
	addresses := map[string]bool{}
	for _, pod := range pods {
		addresses[pod.Status.PodIP] = true
		m.Pods.Doze(pod.UID)
	}
	for until := time.Now().Add(tableTime); !covered(m.Table(), services, addresses); {
		if time.Now().After(until) {
			return errors.New("the Service table does not lead to vxlet yet")
		}
		if !wait(ctx, lookAgain) {
			return ctx.Err()
		}
	}
	if !wait(ctx, m.Times.Settle) {
		return ctx.Err()
	}

	now := map[types.UID]Pod{}
	for _, pod := range m.Pods.Sleepers() {
		now[pod.UID] = pod
	}
	for i, pod := range pods {
		is := now[pod.UID]
		if is.State != Dozing {
			return fmt.Errorf("the pod %s came to be used, or is not ready any more", pod.Name)
		}
		// The new table alone takes some of the processor, and the time was short. So that does not count here.
		last, err := m.sample(ctx, is)
		if err != nil {
			return fmt.Errorf("the pod %s does not say whether it is used: %w", pod.Name, err)
		}
		one := s.watched[pod.UID]
		if used := last.visited(*one.last); used != "" || is.InUse || is.Uses != one.uses {
			return fmt.Errorf("the pod %s is used: %s", pod.Name, cmp.Or(used, "through vxlet"))
		}
		one.last, pods[i] = &last, is
	}
	if err := m.visited(ctx, pods); err != nil {
		return err
	}
	for _, pod := range pods {
		if err := m.keepUsed(ctx, pod, s.watched[pod.UID].last.used); err != nil {
			return err
		}
	}
	for _, pod := range pods {
		m.event(pod.Pod, corev1.EventTypeNormal, reasonSleeps, "Nobody used it for %s. A connection to its Service wakes it", window)
		m.Pods.Hibernate(pod.UID)
	}
	return nil
}

func (m *Manager) assignAll(ctx context.Context, services []*corev1.Service) error {
	for _, service := range services {
		if err := m.assign(ctx, service); err != nil {
			return err
		}
	}
	return nil
}

// check has a pod connect to the relay, and sees whether that comes here. A relay that is older than this, or
// whose config is, would leave the pods asleep for ever.
func (m *Manager) check(ctx context.Context, pod Pod) error {
	m.checking.Lock()
	defer m.checking.Unlock()
	select {
	case <-m.arrived:
	default:
	}
	ctx, cancel := context.WithTimeout(ctx, askTime)
	defer cancel()
	agent := agentv1.NewAgentClient(m.Virtax.GuestConn(pod.Machine, agentv1.ServiceName))
	result, err := agent.Probe(ctx, &agentv1.ProbeRequest{TimeoutMs: uint32(checkTime.Milliseconds()), Kind: &agentv1.ProbeRequest_Tcp{
		Tcp: &agentv1.TCPSocket{Host: m.Relay.String(), Port: uint32(m.Ports.First)},
	}})
	if err != nil {
		return err
	}
	if !result.GetSuccess() {
		return cannotf("the relay does not listen at %s:%d (%s). The host service needs an image of this version, and wake_ports and wake_target in its config",
			m.Relay, m.Ports.First, result.GetMessage())
	}
	select {
	case <-m.arrived:
		return nil
	case <-time.After(checkTime):
		return cannotf("a connection to the relay at %s:%d does not come to vxlet: wake_target in the host service's config has to be what vxlet up has as --wake-listen",
			m.Relay, m.Ports.First)
	case <-ctx.Done():
		return ctx.Err()
	}
}

// visited is an error when a client from outside has a connection open to one of the pods. It may use it again at
// any time, and would wait in vain for a machine that is hibernated.
func (m *Manager) visited(ctx context.Context, pods []Pod) error {
	ctx, cancel := context.WithTimeout(ctx, askTime)
	defer cancel()
	for _, pod := range pods {
		said, err := agentv1.NewAgentClient(m.Virtax.GuestConn(pod.Machine, agentv1.ServiceName)).Stats(ctx, &agentv1.StatsRequest{})
		if err != nil {
			return err
		}
		if said.ConnectionsOpen == nil { // an agent from before it could count them
			m.blind.Do(func() {
				m.Log.Warn("it cannot be seen whether pods have connections open, and one that is quiet for long breaks when its pod goes to sleep", "pod", pod.Namespace+"/"+pod.Name)
			})
			continue
		}
		if n := said.GetConnectionsOpen(); n > 0 {
			return fmt.Errorf("the pod %s has %d connections open", pod.Name, n)
		}
	}
	return nil
}

// keepUsed notes on a pod what it had used of the processor. While it sleeps nobody can ask it, and a controller
// that starts meanwhile would have nothing to tell the autoscaler.
func (m *Manager) keepUsed(ctx context.Context, pod Pod, used uint64) error {
	patch, err := json.Marshal(map[string]any{"metadata": map[string]any{
		"uid": pod.UID, "annotations": map[string]string{AnnotationUsed: strconv.FormatUint(used, 10)},
	}})
	if err != nil {
		return err
	}
	_, err = m.Kube.CoreV1().Pods(pod.Namespace).Patch(ctx, pod.Name, types.MergePatchType, patch, metav1.PatchOptions{})
	if err != nil {
		return fmt.Errorf("note what the pod %s has used: %w", pod.Name, err)
	}
	return nil
}
