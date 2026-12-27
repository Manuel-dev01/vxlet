// Package expose has Services of type NodePort and LoadBalancer reached from outside the cluster, by virtax's public
// ports.
//
// # What virtax gives
//
// A public port is one TCP or UDP port of a public address. It leads to one port of one machine, or nowhere. The
// machine sees the address of the client. When its machine does not run, or its worker is dead, what comes in is
// dropped without a word. To lead it elsewhere is one call, and breaks the connections that are open through it. A
// machine that is moved to another worker stays the same machine, so its ports go on.
//
// # The entry
//
// A Service has many pods and a port has one machine. So one pod is the entry: the port leads to it, and its agent
// sends each new connection on to one of the Service's endpoints, by the table that it has for its own connections
// (agent/nft). There is no machine to run for this alone, and no list of endpoints to keep in virtax.
//
//   - The port leads to a port of the entry's machine that stands for the node port (netsvc.EntryPort), and not to the
//     container's port: what other pods send to that one has been balanced already.
//   - The entry is a ready pod of the Service, chosen by a hash, so that Services with the same pods have different
//     ones. It stays the entry for as long as it can be, since a change breaks connections.
//   - It changes at once when the pod is to be deleted, is not ready, falls asleep or its worker is dead. Kubernetes tells
//     of all four in the pod. A worker is dead for virtax after 30 seconds, and until then nobody knows.
//   - A pod becomes the entry only once its agent has a table with the entry port in it, so that no client is refused in
//     between.
//   - When pods that sleep are all that a Service has, its table leads to vxlet, which wakes them (internal/idle).
//     Something has to be awake to be the entry then: another pod of the namespace that never sleeps, or one of
//     kube-system, such as CoreDNS. Pods of other namespaces are never taken, as they could read what passes through.
//     The same goes for a Service whose endpoints are no pods of this node.
//   - An endpoint in another machine sees the entry's address, as with kube-proxy: it would answer the client past the
//     entry otherwise. The entry itself sees the client's.
//
// One pod gets all connections, straight to its container's port, in three cases: with externalTrafficPolicy Local,
// which is about the client's address, for a Service without node ports, and for pods whose agent is older than this.
//
// # Which ports
//
// The public port of a node port is the number that Kubernetes gave out. The range in virtax's configuration has to
// have it, as that of deploy/cluster.toml.example does with 30000 to 32767. A LoadBalancer gets its Service port too,
// if a range has that. If none does, an Event says so and names the node port, and status.loadBalancer stays empty: an
// address there means that the Service's port answers at it. It is taken away while no pod could answer.
// loadBalancerSourceRanges is for all ports of the Service, the node ports too, which Kubernetes leaves open.
//
// # What belongs to whom
//
// All state is in virtax. A port carries the labels of the cluster, of the Service's UID, and of the node whose vxlet
// holds it. Nothing without all of them is touched, so a port that something else has is only told of. When vxlet
// starts, and each minute, it lists its ports, and releases those that no Service asks for any more. Two vxlets of one
// cluster, one for each processor architecture, share its Services so: the first one there has the port.
package expose

import (
	"cmp"
	"context"
	"log/slog"
	"net/netip"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	corev1listers "k8s.io/client-go/listers/core/v1"
	discoveryv1listers "k8s.io/client-go/listers/discovery/v1"
	"k8s.io/client-go/tools/record"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/internal/metrics"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
)

// Nothing is the Config.Range with which no Service is reached from outside.
const Nothing = "none"

// Class is the spec.loadBalancerClass of Services that are for vxlet alone. Those without a class are vxlet's too.
const Class = "vxlet.dev/public-port"

// The reasons of events, on the Service.
const (
	reasonOpen     = "PublicPortOpen"
	reasonTaken    = "PublicPortTaken"
	reasonNotGiven = "PublicPortNotGiven"
	reasonFailed   = "PublicPortFailed"
	reasonSources  = "NoSourceRange"
	reasonOnePod   = "OnePodServes"
	reasonNoEntry  = "NoEntry"
)

const (
	// every is how often the ports are listed anew, for what somebody else has changed.
	every = time.Minute
	// again is how soon an entry is looked for again whose agent has not the table yet.
	again = 50 * time.Millisecond
	// firstWait and lastWait are how long it takes to try again what has failed.
	firstWait, lastWait = 250 * time.Millisecond, 30 * time.Second
	// callTime is how long virtax or Kubernetes may take for one call.
	callTime = 10 * time.Second
	// atOnce bounds the calls that are made at one time.
	atOnce = 16
)

// Machine is what there is to know of a pod's machine.
type Machine struct {
	ID string
	// Table is the version of the Service table that its agent has, and Entries says that it can be an entry.
	Table   uint64
	Entries bool
}

// Config is what a Manager works with.
type Config struct {
	Virtax  *client.Client
	Kube    kubernetes.Interface
	Cluster string // the vxlet cluster's name
	Node    string // the Kubernetes node's
	// Range is the only range of virtax to take ports of, and all of them when it is empty.
	Range string
	// Address is told to clients in place of the one that virtax has, as behind a cloud's translation of addresses. It
	// may be the zero value.
	Address netip.Addr

	Services corev1listers.ServiceLister
	Slices   discoveryv1listers.EndpointSliceLister
	Pods     corev1listers.PodLister // of the node's pods
	// Table is the newest Service table, or nil while there is none. Call Look when it is another.
	Table func() *agentv1.ServiceTable
	// Machine gives a pod's, if it has one whose agent answers.
	Machine func(types.UID) (Machine, bool)

	Events  record.EventRecorder // may be nil
	Metrics *metrics.Metrics     // may be nil
	Log     *slog.Logger
	Every   time.Duration // for tests: every, when it is 0
}

// Manager keeps the public ports of the Services. All but Look belongs to the goroutine of Run.
type Manager struct {
	Config
	dirty chan struct{}

	ranges []*clusterpb.Range
	ports  map[string]*clusterpb.PublicPort // the cluster's, by id, also those that another node's vxlet has
	listed time.Time                        // zero when they are to be listed anew
	since  map[entryKey]uint64              // the first table that had an entry
	tries  map[string]*try                  // what has failed, by what was tried
	told   map[types.UID]map[string]string  // the events that hold, by reason and port

	mu sync.Mutex // guards ports, listed and tries while calls are under way
}

type entryKey struct {
	protocol agentv1.Protocol
	port     uint32
}

// try is something that failed.
type try struct {
	wait time.Duration
	next time.Time
	why  error
	used bool // in this pass
}

// New makes a Manager. Run is to be called.
func New(config Config) *Manager {
	if config.Log == nil {
		config.Log = slog.New(slog.DiscardHandler)
	}
	config.Every = cmp.Or(config.Every, every)
	return &Manager{
		Config: config, dirty: make(chan struct{}, 1), ports: map[string]*clusterpb.PublicPort{},
		since: map[entryKey]uint64{}, tries: map[string]*try{}, told: map[types.UID]map[string]string{},
	}
}

// Look has the Services, their endpoints and the pods looked at at once.
func (m *Manager) Look() {
	select {
	case m.dirty <- struct{}{}:
	default:
	}
}

// Run keeps the ports until ctx ends. They stay as they are then.
func (m *Manager) Run(ctx context.Context) error {
	for {
		after := m.pass(ctx)
		timer := time.NewTimer(after)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-m.dirty:
		case <-timer.C:
		}
		timer.Stop()
	}
}

// tell has an event on the Service say something once, until it is something else.
func (m *Manager) tell(service *corev1.Service, kind, reason, about, message string) {
	said := m.told[service.UID]
	if said == nil {
		said = map[string]string{}
		m.told[service.UID] = said
	}
	if said[reason+" "+about] == message {
		return
	}
	said[reason+" "+about] = message
	if kind == corev1.EventTypeWarning {
		m.Log.Warn(message, "service", service.Namespace+"/"+service.Name, "reason", reason)
	} else {
		m.Log.Info(message, "service", service.Namespace+"/"+service.Name, "reason", reason)
	}
	if m.Events != nil {
		m.Events.Event(&corev1.ObjectReference{Kind: "Service", APIVersion: "v1", Namespace: service.Namespace, Name: service.Name, UID: service.UID}, kind, reason, message)
	}
}

// well forgets what tell has said, so that it is said anew when it is so again.
func (m *Manager) well(service *corev1.Service, about string, reasons ...string) {
	for _, reason := range reasons {
		delete(m.told[service.UID], reason+" "+about)
	}
}
