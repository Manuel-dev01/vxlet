package mapping

import (
	"encoding/pem"
	"errors"
	"strings"
	"testing"

	certificatesv1 "k8s.io/api/certificates/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func certificate(text string) string {
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: []byte(text)}))
}

func TestCertificatesOf(t *testing.T) {
	bundle := func(name, signer, tier, text string) *certificatesv1.ClusterTrustBundle {
		return &certificatesv1.ClusterTrustBundle{
			ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"tier": tier}},
			Spec:       certificatesv1.ClusterTrustBundleSpec{SignerName: signer, TrustBundle: text},
		}
	}
	bundles := []*certificatesv1.ClusterTrustBundle{
		bundle("plain", "", "", "a word before\n"+certificate("b")+"\n"+certificate("a")),
		bundle("s:one", "example.com/s", "live", certificate("a")+certificate("c")),
		bundle("s:two", "example.com/s", "live", certificate("c")+certificate("d")),
		bundle("s:old", "example.com/s", "old", certificate("e")),
		bundle("t:one", "example.com/t", "live", certificate("f")),
	}
	live := &metav1.LabelSelector{MatchLabels: map[string]string{"tier": "live"}}
	for name, c := range map[string]struct {
		source corev1.ClusterTrustBundleProjection
		want   string // the certificates; "-" when the pod has to wait
	}{
		"by name":                 {corev1.ClusterTrustBundleProjection{Name: new("plain")}, "ab"},
		"by signer and labels":    {corev1.ClusterTrustBundleProjection{SignerName: new("example.com/s"), LabelSelector: live}, "acd"},
		"all of a signer":         {corev1.ClusterTrustBundleProjection{SignerName: new("example.com/s"), LabelSelector: &metav1.LabelSelector{}}, "acde"},
		"no selector, so none":    {corev1.ClusterTrustBundleProjection{SignerName: new("example.com/s")}, "-"},
		"a name that is not":      {corev1.ClusterTrustBundleProjection{Name: new("other")}, "-"},
		"one that need not be":    {corev1.ClusterTrustBundleProjection{Name: new("other"), Optional: new(true)}, ""},
		"none of a signer's, too": {corev1.ClusterTrustBundleProjection{SignerName: new("example.com/u"), LabelSelector: live, Optional: new(true)}, ""},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := certificatesOf(&c.source, bundles)
			if c.want == "-" {
				var why *Error
				if !errors.As(err, &why) || !why.Waiting {
					t.Fatalf("got %q and %v, and the pod is to wait", got, err)
				}
				return
			}
			var want strings.Builder
			for _, one := range c.want {
				want.WriteString(certificate(string(one)))
			}
			if err != nil || string(got) != want.String() {
				t.Errorf("got %v and\n%s, want\n%s", err, got, want.String())
			}
		})
	}
}
