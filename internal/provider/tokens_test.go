package provider

import (
	"testing"
	"time"

	authv1 "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/Manuel-dev01/vxlet/internal/mapping"
)

// The API server gives a token another life than was asked for when it has a limit, and the token is renewed by that.
func TestTokenRenewal(t *testing.T) {
	const hour = time.Hour
	for _, c := range []struct {
		name    string
		granted []time.Duration // for each token; 0 when it does not say
		want    time.Duration
	}{
		{"as asked", []time.Duration{hour}, 48 * time.Minute},
		{"less", []time.Duration{10 * time.Minute}, 8 * time.Minute},
		{"more", []time.Duration{10 * hour}, 8 * hour},
		{"the first to end counts", []time.Duration{10 * hour, 5 * hour}, 4 * hour},
		{"at least once a day", []time.Duration{1000 * hour}, 24 * hour},
		{"it does not say", []time.Duration{0}, 48 * time.Minute},
		{"the clocks differ by more than its life", []time.Duration{-hour}, 48 * time.Minute},
	} {
		t.Run(c.name, func(t *testing.T) {
			kube, now, asked := fake.NewClientset(), time.Now(), 0
			kube.PrependReactor("create", "serviceaccounts", func(clienttesting.Action) (bool, runtime.Object, error) {
				answer := &authv1.TokenRequest{Status: authv1.TokenRequestStatus{Token: "x"}}
				if granted := c.granted[asked]; granted != 0 {
					answer.Status.ExpirationTimestamp = metav1.NewTime(now.Add(granted))
				}
				asked++
				return true, answer, nil
			})
			p := &Provider{Config: Config{Kube: kube}}
			pod := podOf("web")
			source := pod.Spec.Volumes[0].Projected.Sources[0]
			for i := 1; i < len(c.granted); i++ {
				more := source.DeepCopy()
				more.ServiceAccountToken.Path = "another"
				pod.Spec.Volumes[0].Projected.Sources = append(pod.Spec.Volumes[0].Projected.Sources, *more)
			}
			tokens := mapping.Tokens(pod)
			for _, token := range tokens {
				if _, err := p.token(t.Context(), pod, token); err != nil {
					t.Fatal(err)
				}
			}
			if got := renewal(tokens, now).Sub(now); got != c.want {
				t.Errorf("renewed after %v, want %v", got, c.want)
			}
		})
	}
}
