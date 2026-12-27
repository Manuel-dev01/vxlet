package controller

import (
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/record"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/internal/expose"
	"github.com/Manuel-dev01/vxlet/internal/netsvc"
	"github.com/Manuel-dev01/vxlet/internal/node"
	"github.com/Manuel-dev01/vxlet/internal/provider"
)

// publicPorts makes what has Services reached from outside. mine is of the node's pods, and all of the rest. It is to
// be called after scaleToZero, whose change to the table it keeps.
func publicPorts(cfg Config, p *provider.Provider, services *netsvc.Watcher, mine, all informers.SharedInformerFactory, events record.EventRecorder) (*expose.Manager, error) {
	core := all.Core().V1()
	m := expose.New(expose.Config{
		Virtax: cfg.Virtax, Kube: cfg.Kube, Cluster: cfg.Cluster, Node: node.Name(cfg.Architecture), Range: cfg.PublicRange, Address: cfg.PublicAddress,
		Services: core.Services().Lister(), Slices: all.Discovery().V1().EndpointSlices().Lister(), Pods: mine.Core().V1().Pods().Lister(),
		Table: services.Table,
		Machine: func(uid types.UID) (expose.Machine, bool) {
			entry, ok := p.Entry(uid)
			return expose.Machine{ID: entry.Machine, Table: entry.Table, Entries: entry.Entries}, ok
		},
		Events: events, Metrics: cfg.Metrics, Log: cfg.Log.With("part", "public-ports"),
	})
	if cfg.PublicRange == expose.Nothing {
		rewrite := services.Rewrite
		services.Rewrite = func(table *agentv1.ServiceTable) {
			if rewrite != nil {
				rewrite(table)
			}
			for _, service := range table.GetServices() {
				for _, port := range service.GetPorts() {
					port.EntryPort = 0 // no pod has to take what nobody sends
				}
			}
		}
	}
	look := cache.ResourceEventHandlerFuncs{
		AddFunc: func(any) { m.Look() }, UpdateFunc: func(_, _ any) { m.Look() }, DeleteFunc: func(any) { m.Look() },
	}
	for _, informer := range []cache.SharedIndexInformer{
		core.Services().Informer(), all.Discovery().V1().EndpointSlices().Informer(), mine.Core().V1().Pods().Informer(),
	} {
		if _, err := informer.AddEventHandler(look); err != nil {
			return nil, err
		}
	}
	return m, nil
}
