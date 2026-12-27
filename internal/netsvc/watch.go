package netsvc

import (
	"context"
	"errors"
	"log/slog"
	"net/netip"
	"sync/atomic"
	"time"

	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/informers"
	corev1listers "k8s.io/client-go/listers/core/v1"
	discoveryv1listers "k8s.io/client-go/listers/discovery/v1"
	"k8s.io/client-go/tools/cache"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
)

// gather is the least time between two tables. Each one goes to every pod, and a Deployment that grows
// changes its endpoints many times in a second. A change after a quiet time goes out at once.
const gather = 250 * time.Millisecond

// Watcher keeps the table of the cluster's Services up to date.
type Watcher struct {
	// Rewrite changes each new table before it is compared and given out. Set it before Run, or not at all. Call
	// Look when it would do something else than before.
	Rewrite func(*agentv1.ServiceTable)
	// Node is the address of the node, at which pods reach node ports. Without it they do not. Set it before Run.
	Node netip.Addr

	cidr     netip.Prefix
	log      *slog.Logger
	changed  func()
	services corev1listers.ServiceLister
	slices   discoveryv1listers.EndpointSliceLister
	synced   []cache.InformerSynced
	dirty    chan struct{}
	table    atomic.Pointer[agentv1.ServiceTable]
	skipped  map[Skipped]bool // told already
}

// NewWatcher makes a Watcher on a factory, which the caller starts afterwards. changed is called when there
// is another table.
func NewWatcher(factory informers.SharedInformerFactory, serviceCIDR netip.Prefix, changed func(), log *slog.Logger) (*Watcher, error) {
	services, endpoints := factory.Core().V1().Services(), factory.Discovery().V1().EndpointSlices()
	w := &Watcher{
		cidr: serviceCIDR, log: log, changed: changed, services: services.Lister(), slices: endpoints.Lister(),
		dirty: make(chan struct{}, 1), skipped: map[Skipped]bool{},
	}
	look := w.Look
	handler := cache.ResourceEventHandlerFuncs{
		AddFunc: func(any) { look() }, UpdateFunc: func(_, _ any) { look() }, DeleteFunc: func(any) { look() },
	}
	for _, informer := range []cache.SharedIndexInformer{services.Informer(), endpoints.Informer()} {
		registration, err := informer.AddEventHandler(handler)
		if err != nil {
			return nil, err
		}
		w.synced = append(w.synced, registration.HasSynced)
	}
	return w, nil
}

// Look has the table built again soon.
func (w *Watcher) Look() {
	select {
	case w.dirty <- struct{}{}:
	default:
	}
}

// Table is the newest table, without a token, and nil until all Services are known: half a table would have
// pods refuse connections to Services that are there.
func (w *Watcher) Table() *agentv1.ServiceTable { return w.table.Load() }

// Run builds the tables until ctx ends.
func (w *Watcher) Run(ctx context.Context) error {
	if !cache.WaitForCacheSync(ctx.Done(), w.synced...) {
		return errors.Join(errors.New("the Services could not be listed"), ctx.Err())
	}
	for {
		if err := w.build(); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(gather):
		}
		select {
		case <-ctx.Done():
			return nil
		case <-w.dirty:
		}
	}
}

func (w *Watcher) build() error {
	services, err := w.services.List(labels.Everything())
	if err != nil {
		return err
	}
	slices, err := w.slices.List(labels.Everything())
	if err != nil {
		return err
	}
	old := w.table.Load()
	// A pod refuses a table that is older than its own, and that can be from the controller before this one.
	// So versions follow the clock.
	version := max(uint64(time.Now().UnixMilli()), old.GetVersion()+1)
	table, skipped := BuildTable(version, services, slices)
	table, outside := Within(table, w.cidr)
	if w.Node.Is4() {
		table.NodeAddress = w.Node.String()
	}
	if w.Rewrite != nil {
		w.Rewrite(table)
	}
	now := map[Skipped]bool{}
	for _, one := range append(skipped, outside...) {
		now[one] = true
		if !w.skipped[one] {
			w.log.Warn("not all of a Service is served", "service", one.Namespace+"/"+one.Name, "port", one.Port,
				"reason", one.Reason, "message", one.Message, "served", one.Served)
		}
	}
	w.skipped = now
	if Equal(old, table) {
		return nil
	}
	w.table.Store(table)
	w.log.Info("the Services changed", "version", version, "services", len(table.GetServices()))
	w.changed()
	return nil
}
