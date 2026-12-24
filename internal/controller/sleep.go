package controller

import (
	"context"
	"net"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/record"

	"github.com/Manuel-dev01/vxlet/internal/forkscale"
	"github.com/Manuel-dev01/vxlet/internal/idle"
	"github.com/Manuel-dev01/vxlet/internal/netsvc"
	"github.com/Manuel-dev01/vxlet/internal/provider"
)

// scaleToZero makes what puts pods to sleep and wakes them. mine is of the node's pods, and all of the rest.
func scaleToZero(ctx context.Context, cfg Config, p *provider.Provider, forks *forkscale.Scaler, network string, services *netsvc.Watcher,
	mine, all informers.SharedInformerFactory, events record.EventRecorder) (*idle.Manager, error) {
	log := cfg.Log.With("part", "sleep")
	var listener net.Listener
	if cfg.WakeListen != "" && !cfg.WakePorts.Empty() {
		ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", cfg.WakeListen)
		if err != nil {
			// Only pods with the annotation need it. A second vxlet on this host, for another node, has it already.
			log.Warn("no pod can sleep: the connections that would wake it cannot be taken", "error", err)
		} else {
			listener = ln
			context.AfterFunc(ctx, func() { _ = ln.Close() }) // also when Serve is never called
		}
	}
	sleeper := idle.New(idle.Config{
		Virtax: cfg.Virtax, Kube: cfg.Kube, Pods: p, PodLister: mine.Core().V1().Pods().Lister(),
		Services: all.Core().V1().Services().Lister(), Slices: all.Discovery().V1().EndpointSlices().Lister(),
		ReplicaSets: all.Apps().V1().ReplicaSets().Lister(), Table: services.Table, Captured: forks.Busy,
		Relay: cfg.Address, Ports: cfg.WakePorts, Listener: listener, Network: network, Events: events, Log: log,
	})
	services.Rewrite = sleeper.Rewrite
	look := func(pod any) {
		if pod, is := pod.(*corev1.Pod); is && idle.Sleeps(pod) {
			services.Look() // the table goes by its conditions too
		}
	}
	_, err := mine.Core().V1().Pods().Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: look, UpdateFunc: func(_, now any) { look(now) }, DeleteFunc: look,
	})
	return sleeper, err
}
