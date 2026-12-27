package controller

import (
	"fmt"

	certificatesv1 "k8s.io/api/certificates/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	certificateslisters "k8s.io/client-go/listers/certificates/v1"
	"k8s.io/client-go/tools/cache"

	"github.com/Manuel-dev01/vxlet/internal/provider"
)

// trustBundles gives a list of the cluster's ClusterTrustBundles, and has the provider follow them. The list is nil when
// the API server has none, as before Kubernetes 1.37: to watch them would then wait for ever.
func trustBundles(kube kubernetes.Interface, all informers.SharedInformerFactory, p func() *provider.Provider) (certificateslisters.ClusterTrustBundleLister, error) {
	served, err := kube.Discovery().ServerResourcesForGroupVersion(certificatesv1.SchemeGroupVersion.String())
	if err != nil && !apierrors.IsNotFound(err) {
		return nil, fmt.Errorf("what the API server has of %s: %w", certificatesv1.SchemeGroupVersion, err)
	}
	if served != nil {
		for _, one := range served.APIResources {
			if one.Name == "clustertrustbundles" {
				bundles := all.Certificates().V1().ClusterTrustBundles()
				_, err := bundles.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
					AddFunc:    func(any) { p().TrustBundlesChanged() },
					UpdateFunc: func(_, _ any) { p().TrustBundlesChanged() },
					DeleteFunc: func(any) { p().TrustBundlesChanged() },
				})
				return bundles.Lister(), err
			}
		}
	}
	return nil, nil
}
