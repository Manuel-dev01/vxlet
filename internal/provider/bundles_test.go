package provider

import (
	"encoding/pem"
	"testing"

	certificatesv1 "k8s.io/api/certificates/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	secretpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/secret"
)

// A pod waits for a ClusterTrustBundle that is not there, and its file follows the bundle from then on. One that goes
// leaves the file as it is.
func TestTrustBundleInFile(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	certificate := func(text string) string {
		return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: []byte(text)}))
	}
	pod := podOf("web", func(p *corev1.Pod) {
		p.Spec.Volumes = []corev1.Volume{{Name: "trust", VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{Sources: []corev1.VolumeProjection{
			{ClusterTrustBundle: &corev1.ClusterTrustBundleProjection{Name: new("ours"), Path: "ca.pem"}}}}}}}
		p.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{Name: "trust", MountPath: "/trust"}}
	})
	r.create(pod)
	r.until("the pod waits", func() bool {
		all := r.status(pod).ContainerStatuses
		return len(all) == 1 && all[0].State.Waiting != nil && all[0].State.Waiting.Reason == "CreateContainerConfigError"
	})

	bundle := &certificatesv1.ClusterTrustBundle{ObjectMeta: metav1.ObjectMeta{Name: "ours"}, Spec: certificatesv1.ClusterTrustBundleSpec{TrustBundle: certificate("one")}}
	_ = r.bundles.Add(bundle)
	r.TrustBundlesChanged()
	r.ready(pod)
	has := func(text string) func() bool {
		return func() bool {
			stores, _ := r.api.Secret.ListStores(t.Context(), &secretpb.ListStoresRequest{})
			if len(stores.GetStores()) != 1 || len(stores.GetStores()[0].GetSecrets()) != 1 {
				return false
			}
			value, _ := r.cluster.SecretValue(stores.GetStores()[0].GetId(), stores.GetStores()[0].GetSecrets()[0])
			return string(value) == text
		}
	}
	r.until("the file has the bundle", has(certificate("one")))

	changed := bundle.DeepCopy()
	changed.Spec.TrustBundle = certificate("two")
	_ = r.bundles.Update(changed)
	r.TrustBundlesChanged()
	r.until("the file follows", has(certificate("two")))

	_ = r.bundles.Delete(changed)
	r.TrustBundlesChanged()
	if err := r.adopt(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !has(certificate("two"))() {
		t.Error("the file went with the bundle")
	}
}
