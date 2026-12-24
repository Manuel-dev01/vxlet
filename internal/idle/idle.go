// Package idle has the pods of a Deployment sleep while nobody uses them, and wakes them for the first connection
// to a Service of theirs. docs/scale-to-zero.md says how.
//
// It decides when a pod sleeps and when it wakes. The provider has the machines, and does it.
package idle

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"sync"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	appsv1listers "k8s.io/client-go/listers/apps/v1"
	corev1listers "k8s.io/client-go/listers/core/v1"
	discoveryv1listers "k8s.io/client-go/listers/discovery/v1"
	"k8s.io/client-go/tools/record"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/internal/inside"
	"github.com/Manuel-dev01/vxlet/internal/relay"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
)

const (
	// AnnotationAfter on a pod says for how long it has to be unused before it sleeps, such as 10m.
	AnnotationAfter = "vxlet.dev/idle-after"
	// AnnotationPorts on a Service has the port of the relay that wakes its pods, for each of its own: 80=20017.
	AnnotationPorts = "vxlet.dev/wake-ports"
	// AnnotationUsed on a pod is the processor time that it had used when it went to sleep, in nanoseconds.
	AnnotationUsed = "vxlet.dev/used-before-sleep"
	// Hibernated is the condition of a pod that sleeps, is about to, or is not ready again yet.
	Hibernated corev1.PodConditionType = "vxlet.dev/Hibernated"
)

// The reasons of events.
const (
	reasonSleeps = "FellAsleep"
	reasonCannot = "CannotSleep"
)

// ErrGone says that a pod is not there any more.
var ErrGone = errors.New("the pod is gone")

// After is how long a pod has to be unused before it sleeps, and 0 for one that never does.
func After(pod *corev1.Pod) (time.Duration, error) {
	text := pod.Annotations[AnnotationAfter]
	if text == "" || owner(pod) == nil {
		return 0, nil
	}
	after, err := time.ParseDuration(text)
	if err != nil || after <= 0 {
		return 0, fmt.Errorf("%s: %q is not a time such as 10m", AnnotationAfter, text)
	}
	return after, nil
}

// Sleeps says whether a pod is one of those that this package has sleep, or that it had sleep before the
// annotation was taken away, or its ReplicaSet let it go.
func Sleeps(pod *corev1.Pod) bool {
	return Asleep(pod) || owner(pod) != nil && pod.Annotations[AnnotationAfter] != ""
}

// Orphaned says whether a pod sleeps that belongs to no ReplicaSet any more. Nobody would wake it, so it is to wake now.
func Orphaned(pod *corev1.Pod) bool { return Asleep(pod) && owner(pod) == nil }

// Asleep says whether a pod sleeps, as Kubernetes knows it.
func Asleep(pod *corev1.Pod) bool { return has(pod, Hibernated) }

// UsedBefore is the processor time that a pod had used when it went to sleep, and 0 when that is not known.
func UsedBefore(pod *corev1.Pod) uint64 {
	used, _ := strconv.ParseUint(pod.Annotations[AnnotationUsed], 10, 64)
	return used
}

func has(pod *corev1.Pod, kind corev1.PodConditionType) bool {
	return slices.ContainsFunc(pod.Status.Conditions, func(c corev1.PodCondition) bool {
		return c.Type == kind && c.Status == corev1.ConditionTrue
	})
}

// owner is the ReplicaSet of a pod, or nil.
func owner(pod *corev1.Pod) *metav1.OwnerReference {
	of := metav1.GetControllerOf(pod)
	if of == nil || of.Kind != "ReplicaSet" || of.APIVersion != appsv1.SchemeGroupVersion.String() {
		return nil
	}
	return of
}

// State is how far a pod is.
type State int

// The states.
const (
	Busy     State = iota // it starts, stops, moves, wakes, or is not ready
	Awake                 // it is ready, and nothing is under way with it
	Dozing                // it is told to be asleep, and its machine still runs and serves
	Sleeping              // its machine is hibernated, or is about to be
)

// Pod is a pod that may sleep.
type Pod struct {
	*corev1.Pod
	Machine string
	State   State
	// Uses is how many execs, logs and forwarded connections there were, and InUse says that one goes on.
	Uses  uint64
	InUse bool
	// Probes counts the connections of its probes.
	Probes *inside.Probes
}

// Pods is what the provider does for this package. None of it waits, but for Rouse.
type Pods interface {
	// Sleepers are the pods for which Sleeps holds and that are not on their way out.
	Sleepers() []Pod
	// Doze has a pod that is Awake told to be asleep.
	Doze(types.UID)
	// Hibernate has the machine of a pod that is Dozing hibernated, unless the pod is in use.
	Hibernate(types.UID)
	// Waken has a pod be ready again, whether it dozes or sleeps.
	Waken(types.UID)
	// Rouse is Waken for any pod. It waits until the pod is ready and gives its machine. ErrGone says that it
	// never will be.
	Rouse(context.Context, types.UID) (machine string, err error)
	// Use keeps a pod awake until end is called.
	Use(types.UID) (end func())
}

// Config is what a Manager works with.
type Config struct {
	Virtax      *client.Client
	Kube        kubernetes.Interface
	Pods        Pods
	PodLister   corev1listers.PodLister // of the node's pods
	Services    corev1listers.ServiceLister
	Slices      discoveryv1listers.EndpointSliceLister
	ReplicaSets appsv1listers.ReplicaSetLister
	// Table is the newest Service table, as Rewrite left it.
	Table func() *agentv1.ServiceTable
	// Captured says whether a machine is being captured, or a point of it is not ready yet, which would be lost. It
	// may be nil.
	Captured func(ctx context.Context, machine string) (bool, error)
	// Relay is the address of the relay, and Ports those that it forwards to Listener, for Serve. Without a
	// Listener no pod sleeps, and those that do are woken.
	Relay    netip.Addr
	Ports    relay.PortRange
	Listener net.Listener
	// Network is the pods' network. Only its machines may wake them, unless Allowed says who may.
	Network string
	Allowed func(context.Context, netip.Addr) (bool, error)
	// Times are for tests, which have no time.
	Times  Times
	Events record.EventRecorder
	Log    *slog.Logger
}

// Times are how long things take. Those that are zero are as the constants say.
type Times struct {
	Least  time.Duration // the shortest time without use that a pod can ask for
	Tick   time.Duration // between two looks at which pods there are
	Settle time.Duration // for the pods to take over the table before those that sleep are hibernated
	Hold   time.Duration // for a connection to wait for a pod
}

// Manager puts pods to sleep and wakes them.
type Manager struct {
	Config
	streams *inside.Streams
	arrived chan struct{}
	slots   chan struct{}
	blind   sync.Once // told that open connections cannot be seen

	mu       sync.Mutex
	given    map[uint16]portOf // ports that were written on Services and may not be in the lister yet
	checking sync.Mutex        // one check of the relay at a time
	machines machines
}

const (
	// leastAfter keeps pods from going to sleep between two requests of the same user.
	leastAfter = 10 * time.Second
	tick       = time.Second
	settle     = 3 * time.Second
	holdTime   = 30 * time.Second
	// tableTime is how long the table may take to lead to vxlet.
	tableTime = 30 * time.Second
	// maxHeld is how many connections there may be at once, waiting or served.
	maxHeld = 1024
)

// New makes a Manager. Serve and Run are to be called, and its Rewrite is for the tables of netsvc.
func New(config Config) *Manager {
	if config.Log == nil {
		config.Log = slog.New(slog.DiscardHandler)
	}
	m := &Manager{
		Config: config, streams: inside.NewStreams(config.Virtax), arrived: make(chan struct{}, 1), slots: make(chan struct{}, maxHeld),
		given: map[uint16]portOf{},
	}
	if m.Allowed == nil {
		m.Allowed = m.ours
	}
	t := &m.Times
	t.Least, t.Tick = cmp.Or(t.Least, leastAfter), cmp.Or(t.Tick, tick)
	t.Settle, t.Hold = cmp.Or(t.Settle, settle), cmp.Or(t.Hold, holdTime)
	return m
}

func (m *Manager) event(pod *corev1.Pod, kind, reason, format string, args ...any) {
	if m.Events != nil {
		m.Events.Eventf(&corev1.ObjectReference{Kind: "Pod", APIVersion: "v1", Namespace: pod.Namespace, Name: pod.Name, UID: pod.UID},
			kind, reason, format, args...)
	}
}

// wait is false when ctx ended first.
func wait(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
