package mapping

import (
	"bytes"
	"encoding/pem"
	"path"
	"slices"

	certificatesv1 "k8s.io/api/certificates/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
)

// A projected volume can have the certificates of ClusterTrustBundles as a file. One file is made of several objects,
// so it is an entry of the pod's own store, and changes with them.

// bundleSource is such a file of a pod.
type bundleSource struct {
	volume string
	*corev1.ClusterTrustBundleProjection
}

func (s bundleSource) entry() string { return entryName("trust."+s.volume, path.Clean(s.Path)) }

func bundleSources(pod *corev1.Pod) (all []bundleSource) {
	for _, volume := range pod.Spec.Volumes {
		if volume.Projected == nil {
			continue
		}
		for _, source := range volume.Projected.Sources {
			if source.ClusterTrustBundle != nil {
				all = append(all, bundleSource{volume.Name, source.ClusterTrustBundle})
			}
		}
	}
	return all
}

// HasTrustBundles says whether a pod has files that are made of ClusterTrustBundles.
func HasTrustBundles(pod *corev1.Pod) bool { return len(bundleSources(pod)) > 0 }

// TrustBundles are the texts of those files now, by volume and path. One that cannot be made is not among them.
func TrustBundles(pod *corev1.Pod, bundles []*certificatesv1.ClusterTrustBundle) map[string][]byte {
	files := map[string][]byte{}
	for _, source := range bundleSources(pod) {
		if text, err := certificatesOf(source.ClusterTrustBundleProjection, bundles); err == nil {
			files[source.volume+"/"+path.Clean(source.Path)] = text
		}
	}
	return files
}

func (b *builder) bundleFile(volume string, source *corev1.ClusterTrustBundleProjection, mode int32) ([]content, error) {
	text, err := certificatesOf(source, b.in.Objects.TrustBundles)
	if err != nil {
		return nil, err
	}
	return []content{{path.Clean(source.Path), b.podEntry(bundleSource{volume, source}.entry(), text), mode}}, nil
}

// certificatesOf are the certificates that a projection chooses, each once, in an order that says nothing.
func certificatesOf(source *corev1.ClusterTrustBundleProjection, bundles []*certificatesv1.ClusterTrustBundle) ([]byte, error) {
	matches := func(*certificatesv1.ClusterTrustBundle) bool { return false }
	what := ""
	switch {
	case source.Name != nil:
		what = *source.Name
		matches = func(one *certificatesv1.ClusterTrustBundle) bool { return one.Name == *source.Name }
	case source.SignerName != nil:
		what = "of the signer " + *source.SignerName
		selector := labels.Nothing()
		if source.LabelSelector != nil {
			var err error
			if selector, err = metav1.LabelSelectorAsSelector(source.LabelSelector); err != nil {
				return nil, badConfig("the label selector for ClusterTrustBundles: %v", err)
			}
		}
		matches = func(one *certificatesv1.ClusterTrustBundle) bool {
			return one.Spec.SignerName == *source.SignerName && selector.Matches(labels.Set(one.Labels))
		}
	}
	found := false
	var certificates [][]byte
	for _, one := range bundles {
		if !matches(one) {
			continue
		}
		found = true
		rest := []byte(one.Spec.TrustBundle)
		for {
			var block *pem.Block
			if block, rest = pem.Decode(rest); block == nil {
				break
			}
			if block.Type == "CERTIFICATE" {
				certificates = append(certificates, block.Bytes)
			}
		}
	}
	if !found && !isTrue(source.Optional) {
		return nil, missing(mandatory+"ClusterTrustBundleNotFound", "references non-existent ClusterTrustBundle %s", what)
	}
	slices.SortFunc(certificates, bytes.Compare)
	text := []byte{}
	for _, one := range slices.CompactFunc(certificates, bytes.Equal) {
		text = append(text, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: one})...)
	}
	return text, nil
}
