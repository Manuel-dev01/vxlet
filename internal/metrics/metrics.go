// Package metrics has what vxlet tells Prometheus of itself.
//
// Every label has a short list of values that is known beforehand, and none has a name in it: not of a pod, an
// object, an image or a user. What an error says never gets here, only its code, as it can hold what a pod's own
// command wrote. deploy/README.md says what each metric means.
package metrics

import (
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	corev1listers "k8s.io/client-go/listers/core/v1"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/internal/report"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
)

var (
	// callBuckets are for a List that takes a millisecond and for a Ready that waits for an image.
	callBuckets = []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60}
	// createBuckets are close to each other where forks are, at tens to hundreds of milliseconds, and go on to a
	// cold start that has to fetch a large image.
	createBuckets  = []float64{.05, .1, .15, .2, .25, .3, .4, .5, .75, 1, 1.5, 2, 3, 5, 10, 20, 30, 60, 120, 300}
	captureBuckets = []float64{.25, .5, 1, 2.5, 5, 10, 20, 30, 60, 120, 300, 600}
	// primeBuckets end where a pod has waited for its turn and for its command for as long as it may.
	primeBuckets = []float64{.05, .1, .25, .5, 1, 1.5, 2, 3, 4, 5, 7.5, 10, 15, 20, 30, 45, 60}
	// pushBuckets end where the provider gives a push up.
	pushBuckets = []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5}
)

// The outcomes of a call that are no code of the client's.
const (
	outcomeOK    = "ok"
	outcomeOther = "other"
)

// ForkOutcome is how a try to start a pod from a ready-point went.
type ForkOutcome string

// The outcomes of a fork.
const (
	ForkOK ForkOutcome = "ok"
	// ForkFailed counts against the pod and its point.
	ForkFailed ForkOutcome = "failed"
	// ForkNoPoint: the point was gone, or had failed.
	ForkNoPoint ForkOutcome = "no-point"
	// ForkUnavailable: the cluster had no room or no leader, or the pod was deleted meanwhile. A cold start would
	// have met the same.
	ForkUnavailable ForkOutcome = "unavailable"
)

// PrimeOutcome is how the vxlet.dev/prime command of a fork went.
type PrimeOutcome string

// The outcomes of a prime. The fork is Ready after each of them.
const (
	PrimeOK PrimeOutcome = "ok"
	// PrimeFailed: the command failed, or nobody knows how it ended.
	PrimeFailed PrimeOutcome = "failed"
	// PrimeLate: the command had not ended in time.
	PrimeLate PrimeOutcome = "late"
	// PrimeSkipped: its turn did not come in time.
	PrimeSkipped PrimeOutcome = "skipped"
)

// The kinds of what garbage collection removes.
const (
	KindPod   = "pod"   // all that was left of a pod: its machine, disk, store and point
	KindPoint = "point" // the ready-point of a ReplicaSet
	KindStore = "store" // of a Secret or ConfigMap
	KindImage = "image" // the disk of an image that nothing has used for a while
	KindPort  = "port"  // a public port that no Service asks for
)

// pointStates and podPhases are told of also when there is none, so that a graph has a zero and not a gap.
var (
	pointStates = []string{"capturing", "ready", "pinned", "invalid"}
	podPhases   = []corev1.PodPhase{corev1.PodPending, corev1.PodRunning, corev1.PodSucceeded, corev1.PodFailed, corev1.PodUnknown}
)

// Metrics holds the metrics of one controller. All methods do nothing on a nil *Metrics, so a part of vxlet that
// runs by itself needs none.
type Metrics struct {
	registry *prometheus.Registry
	node     atomic.Pointer[node]

	calls       *prometheus.HistogramVec
	agentErrors *prometheus.CounterVec
	pushes      prometheus.Histogram
	creates     *prometheus.HistogramVec
	points      *prometheus.GaugeVec
	captures    prometheus.Histogram
	forks       *prometheus.CounterVec
	primes      *prometheus.HistogramVec
	removed     *prometheus.CounterVec
	leader      prometheus.Gauge
	renewed     atomic.Int64 // when the Lease was renewed last, in ms since 1970; 0 without one
}

// New makes the metrics of a controller, in a registry of their own.
func New(version string) *Metrics {
	m := &Metrics{
		registry: prometheus.NewRegistry(),
		calls: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "vxlet_virtax_call_seconds", Buckets: callBuckets,
			Help: "How long calls of the virtax API took, with their retries, and streams until they ended, by call and by outcome.",
		}, []string{"rpc", "outcome"}),
		agentErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "vxlet_agent_call_errors_total", Help: "Calls of the agent in a pod's machine that failed, without those that vxlet cancelled.",
		}, []string{"rpc"}),
		pushes: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "vxlet_service_table_push_seconds", Buckets: pushBuckets, Help: "How long it took to give one pod a Service table.",
		}),
		creates: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "vxlet_pod_create_seconds", Buckets: createBuckets,
			Help: "The time from when vxlet got a pod until it was ready for the first time, by whether it started from its image or from another pod's memory.",
		}, []string{"mode"}),
		points: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "vxlet_forkscale_points", Help: "The ready-points of ReplicaSets, by state.",
		}, []string{"state"}),
		captures: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "vxlet_forkscale_capture_seconds", Buckets: captureBuckets, Help: "The time from asking for a capture until pods could be forked from it.",
		}),
		forks: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "vxlet_forkscale_forks_total", Help: "Tries to start a pod from a ready-point, by outcome.",
		}, []string{"outcome"}),
		primes: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "vxlet_forkscale_prime_seconds", Buckets: primeBuckets,
			Help: "The time from when a fork could be primed until its prime command was over, with the wait for its turn, by outcome.",
		}, []string{"outcome"}),
		removed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "vxlet_gc_removed_total", Help: "What was removed from virtax because it belonged to nothing any more, by kind.",
		}, []string{"kind"}),
		leader: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "vxlet_leader", Help: "1 while this vxlet runs the node. One that stands by serves no metrics.",
		}),
	}
	build := prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "vxlet_build_info", Help: "Always 1, with the version of vxlet that runs.", ConstLabels: prometheus.Labels{"version": version},
	})
	build.Set(1)
	m.registry.MustRegister(build, m.calls, m.agentErrors, m.pushes, m.creates, m.points, m.captures, m.forks, m.primes, m.removed, m.leader, nodeCollector{m}, leaseCollector{m})

	for _, mode := range []bool{false, true} {
		m.creates.WithLabelValues(modeOf(mode))
	}
	for _, state := range pointStates {
		m.points.WithLabelValues(state)
	}
	for _, outcome := range []ForkOutcome{ForkOK, ForkFailed, ForkNoPoint, ForkUnavailable} {
		m.forks.WithLabelValues(string(outcome))
	}
	for _, outcome := range []PrimeOutcome{PrimeOK, PrimeFailed, PrimeLate, PrimeSkipped} {
		m.primes.WithLabelValues(string(outcome))
	}
	for _, kind := range []string{KindPod, KindPoint, KindStore, KindImage, KindPort} {
		m.removed.WithLabelValues(kind)
	}
	return m
}

// Handler serves the metrics to whoever asks.
func (m *Metrics) Handler() http.Handler {
	if m == nil {
		return http.NotFoundHandler()
	}
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

// Call is for client.Config.Observe.
func (m *Metrics) Call(call client.Call) {
	if m == nil {
		return
	}
	if call.Guest == "" {
		m.calls.WithLabelValues(rpcOf(call.Method), outcomeOf(call.Err)).Observe(call.Took.Seconds())
		return
	}
	switch {
	case client.Is(call.Err, client.CodeCancelled): // the pod is deleted, or vxlet ends
	case call.Err != nil:
		m.agentErrors.WithLabelValues(guestRPC(call.Method)).Inc()
	case call.Method == agentv1.Agent_ApplyServices_FullMethodName:
		m.pushes.Observe(call.Took.Seconds())
	}
}

// rpcOf shortens "/virtax.control.machine.Machine/Get" to "Machine.Get". The names are those of the generated
// clients, so there are no more than the API has calls.
func rpcOf(method string) string {
	service, call, _ := strings.Cut(strings.TrimPrefix(method, "/"), "/")
	return service[strings.LastIndexByte(service, '.')+1:] + "." + call
}

// guestRPC is the call alone, as there is only one service.
func guestRPC(method string) string { return method[strings.LastIndexByte(method, '/')+1:] }

// outcomeOf is the code of an error. The client makes up a code from the message when it does not know one, and a
// message can say anything, so only the codes that it lists are told.
func outcomeOf(err error) string {
	if err == nil {
		return outcomeOK
	}
	failure, ok := errors.AsType[*client.Failure](client.FromError(err))
	switch {
	case !ok:
		return outcomeOther
	case failure.Known(), failure.Code == client.CodeNotInAPI:
		return failure.Code
	}
	return outcomeOther
}

// PodReady is for a pod that is ready for the first time, this long after vxlet got it.
func (m *Metrics) PodReady(forked bool, took time.Duration) {
	if m != nil {
		m.creates.WithLabelValues(modeOf(forked)).Observe(took.Seconds())
	}
}

func modeOf(forked bool) string {
	if forked {
		return "fork"
	}
	return "cold"
}

// Points takes the ready-points that there are now.
func (m *Metrics) Points(points []report.Point) {
	if m == nil {
		return
	}
	count := map[string]int{}
	for _, point := range points {
		count[point.State]++
	}
	for _, state := range pointStates {
		m.points.WithLabelValues(state).Set(float64(count[state]))
	}
}

// Captured is for a capture from which pods can be forked, this long after it was asked for.
func (m *Metrics) Captured(took time.Duration) {
	if m != nil {
		m.captures.Observe(took.Seconds())
	}
}

// Forked is for each try to start a pod from a ready-point.
func (m *Metrics) Forked(outcome ForkOutcome) {
	if m != nil {
		m.forks.WithLabelValues(string(outcome)).Inc()
	}
}

// Primed is for each prime of a fork that is over, this long after the fork could be primed.
func (m *Metrics) Primed(outcome PrimeOutcome, took time.Duration) {
	if m != nil {
		m.primes.WithLabelValues(string(outcome)).Observe(took.Seconds())
	}
}

// Removed is for something that garbage collection removed: one of the kinds above.
func (m *Metrics) Removed(kind string) {
	if m != nil {
		m.removed.WithLabelValues(kind).Inc()
	}
}

// Leads is for a vxlet that runs the node from now on, and for each renewal of its Lease, with the time of that. The time
// is zero when there is no Lease.
func (m *Metrics) Leads(renewed time.Time) {
	if m == nil {
		return
	}
	m.leader.Set(1)
	if !renewed.IsZero() {
		m.renewed.Store(renewed.UnixMilli())
	}
}

var renewedDesc = prometheus.NewDesc("vxlet_leader_renewed_timestamp_seconds",
	"When this vxlet renewed its Lease last, in seconds since 1970. It ends itself 10 s after that. Only with --leader-elect.", nil, nil)

// leaseCollector tells of the Lease when there is one, so that nobody takes a 0 for one that was never renewed.
type leaseCollector struct{ of *Metrics }

func (leaseCollector) Describe(to chan<- *prometheus.Desc) { to <- renewedDesc }

func (c leaseCollector) Collect(to chan<- prometheus.Metric) {
	if at := c.of.renewed.Load(); at != 0 {
		to <- prometheus.MustNewConstMetric(renewedDesc, prometheus.GaugeValue, float64(at)/1000)
	}
}

// node is what is looked up when somebody asks for the metrics.
type node struct {
	pods  corev1listers.PodLister
	table func() *agentv1.ServiceTable
}

// Watch says where the node's pods and the newest Service table are to be found.
func (m *Metrics) Watch(pods corev1listers.PodLister, table func() *agentv1.ServiceTable) {
	if m != nil {
		m.node.Store(&node{pods, table})
	}
}

var (
	podsDesc  = prometheus.NewDesc("vxlet_pods", "The pods of this node in Kubernetes, by phase.", []string{"phase"}, nil)
	tableDesc = prometheus.NewDesc("vxlet_service_table_version",
		"The version of the newest Service table, which is the time it was made, in milliseconds since 1970. It is 0 before there is one.", nil, nil)
)

// nodeCollector looks at the node, once Watch was called.
type nodeCollector struct{ of *Metrics }

func (nodeCollector) Describe(to chan<- *prometheus.Desc) { to <- podsDesc; to <- tableDesc }

func (c nodeCollector) Collect(to chan<- prometheus.Metric) {
	node := c.of.node.Load()
	if node == nil {
		return
	}
	to <- prometheus.MustNewConstMetric(tableDesc, prometheus.GaugeValue, float64(node.table().GetVersion()))
	pods, err := node.pods.List(labels.Everything())
	if err != nil {
		to <- prometheus.NewInvalidMetric(podsDesc, err)
		return
	}
	count := map[corev1.PodPhase]int{}
	for _, pod := range pods {
		count[phaseOf(pod)]++
	}
	for _, phase := range podPhases {
		to <- prometheus.MustNewConstMetric(podsDesc, prometheus.GaugeValue, float64(count[phase]), string(phase))
	}
}

// phaseOf is one of podPhases. Whoever may write a pod's status can put anything there.
func phaseOf(pod *corev1.Pod) corev1.PodPhase {
	if pod.Status.Phase == "" { // nobody has said anything of it yet
		return corev1.PodPending
	}
	for _, phase := range podPhases {
		if pod.Status.Phase == phase {
			return phase
		}
	}
	return corev1.PodUnknown
}
