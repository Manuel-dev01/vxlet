package controller

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/informers"

	"github.com/Manuel-dev01/vxlet/internal/expose"
	"github.com/Manuel-dev01/vxlet/internal/forkscale"
	"github.com/Manuel-dev01/vxlet/internal/mapping"
	"github.com/Manuel-dev01/vxlet/internal/node"
	"github.com/Manuel-dev01/vxlet/internal/provider"
	"github.com/Manuel-dev01/vxlet/internal/state"
)

// Orphans lists what is in virtax with the cluster's label and belongs to nothing any more: what a controller that
// runs would remove. It only reads. Of cfg it needs the two clients, Cluster, Architecture and Log.
func Orphans(ctx context.Context, cfg Config) ([]provider.Orphan, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	name := node.Name(cfg.Architecture)
	all := informers.NewSharedInformerFactory(cfg.Kube, 0)
	core := all.Core().V1()
	forks := forkscale.New(ctx, forkscale.Config{
		Virtax: cfg.Virtax, Cluster: cfg.Cluster, Node: name, ReplicaSets: all.Apps().V1().ReplicaSets().Lister(), Log: cfg.Log,
	})
	p := provider.New(ctx, provider.Config{
		Virtax: cfg.Virtax, Kube: cfg.Kube, Cluster: mapping.Cluster{Name: cfg.Cluster, NodeName: name},
		ConfigMaps: core.ConfigMaps().Lister(), Secrets: core.Secrets().Lister(), Forks: forks, Log: cfg.Log,
	})
	services := core.Services().Lister()
	all.Start(ctx.Done())
	defer all.Shutdown()
	defer cancel() // before Shutdown, which waits
	for what, synced := range all.WaitForCacheSync(ctx.Done()) {
		if !synced {
			return nil, fmt.Errorf("the %v could not be listed: %w", what, context.Cause(ctx))
		}
	}

	orphans, err := p.Orphans(ctx)
	if err != nil {
		return nil, err
	}
	points, err := forks.Orphans(ctx)
	if err != nil {
		return nil, err
	}
	for _, one := range points {
		has := one.Point.GetLabels()
		orphans = append(orphans, provider.Orphan{
			Kind: "point", ID: one.Point.GetId(), Name: one.Point.GetName(),
			Why: fmt.Sprintf("%s (captured from the pod %s/%s)", one.Why, has[state.LabelNamespace], has[state.LabelPod]),
		})
	}
	exist, err := services.List(labels.Everything())
	if err != nil {
		return nil, err
	}
	ports, err := expose.Orphans(ctx, expose.Config{Virtax: cfg.Virtax, Cluster: cfg.Cluster, Node: name, Range: cfg.PublicRange}, exist)
	if err != nil {
		return nil, err
	}
	for _, one := range ports {
		orphans = append(orphans, provider.Orphan{Kind: "port", ID: one.Port.GetId(), Name: one.Port.GetName(), Why: one.Why})
	}
	return orphans, nil
}
