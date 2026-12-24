package provider

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/Manuel-dev01/vxlet/internal/mapping"
	"github.com/Manuel-dev01/vxlet/internal/metrics"
	"github.com/Manuel-dev01/vxlet/internal/metrics/metricstest"
	"github.com/Manuel-dev01/vxlet/internal/state"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	secretpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/secret"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

// Each start of a pod is counted once, as what it was.
func TestMetricsOfStarts(t *testing.T) {
	t.Parallel()
	r := newRig(t, fakecontrol.PointsReadyAtOnce())
	r.Metrics = metrics.New("test") // before there is a pod, and only pods look at it
	r.scale(replica(0), replica(1), replica(2))
	r.until("all starts are kept", func() bool { return len(r.Starts()) == 3 })
	r.Wake()
	got := metricstest.Read(t, r.Metrics)
	for mode, forked := range map[string]bool{"cold": false, "fork": true} {
		var n, took float64
		for _, s := range r.Starts() {
			if s.Forked == forked {
				n, took = n+1, took+s.Ready.Sub(s.Taken).Seconds()
			}
		}
		count, sum := got[`vxlet_pod_create_seconds_count{mode="`+mode+`"}`], got[`vxlet_pod_create_seconds_sum{mode="`+mode+`"}`]
		if count != n || sum < took-.001 || sum > took+.001 {
			t.Errorf("%s: %v starts in %v s, want %v in %v", mode, count, sum, n, took)
		}
	}
}

// What is left of a pod counts once it is gone, and so does the store of a ConfigMap that is no more. A pod that is
// deleted in the usual way is not garbage.
func TestMetricsOfLeftovers(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	r.Metrics = metrics.New("test")
	pod := podOf("web")
	r.create(pod)
	r.ready(pod)
	if err := r.DeletePod(t.Context(), pod); err != nil {
		t.Fatal(err)
	}
	r.until("the pod is gone", func() bool { m, d, s := r.left(); return m+d+s == 0 })

	name := "root-left"
	labels := state.ForPod("test", state.RolePod, state.Pod{UID: "0a0a0a0a-0000-4000-8000-000000000001", Namespace: "default", Name: "old"})
	if _, err := r.api.Disk.Copy(t.Context(), &diskpb.CopyRequest{Disk: r.image.GetId(), Described: &modelpb.Described{Name: &name, Labels: &modelpb.Labels{Labels: labels}}}); err != nil {
		t.Fatal(err)
	}
	store := mapping.ConfigMapStore("test", &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "app", UID: "c0c0c0c0-0000-4000-8000-000000000001"}})
	if _, err := r.api.Secret.CreateStore(t.Context(), &secretpb.CreateStoreRequest{Described: &modelpb.Described{Name: &store.Name, Labels: &modelpb.Labels{Labels: store.Labels}}}); err != nil {
		t.Fatal(err)
	}
	r.Resync()
	removed := func(kind string) float64 {
		return metricstest.Read(t, r.Metrics)[`vxlet_gc_removed_total{kind="`+kind+`"}`]
	}
	r.until("both are counted", func() bool { return removed(metrics.KindPod) == 1 && removed(metrics.KindStore) == 1 })
	if m, d, s := r.left(); m+d+s != 0 {
		t.Errorf("%d machines, %d disks and %d stores are left", m, d, s)
	}
}
