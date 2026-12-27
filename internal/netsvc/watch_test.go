package netsvc

import (
	"context"
	"fmt"
	"log/slog"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/fake"
)

func TestWatcher(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	port, tcp, yes := int32(8080), corev1.ProtocolTCP, true
	kube := fake.NewClientset(
		&corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "web"},
			Spec:       corev1.ServiceSpec{ClusterIP: "10.43.1.1", ClusterIPs: []string{"10.43.1.1"}, Ports: []corev1.ServicePort{{Port: 80}}},
		},
		&corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "outside"},
			Spec:       corev1.ServiceSpec{ClusterIP: "10.99.1.1", ClusterIPs: []string{"10.99.1.1"}, Ports: []corev1.ServicePort{{Port: 80}}},
		})
	slice := &discoveryv1.EndpointSlice{
		ObjectMeta:  metav1.ObjectMeta{Namespace: "default", Name: "web-1", Labels: map[string]string{discoveryv1.LabelServiceName: "web"}},
		AddressType: discoveryv1.AddressTypeIPv4,
		Ports:       []discoveryv1.EndpointPort{{Port: &port, Protocol: &tcp}},
	}
	slices := kube.DiscoveryV1().EndpointSlices("default")
	if _, err := slices.Create(ctx, slice, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	factory := informers.NewSharedInformerFactory(kube, 0)
	var changes atomic.Int32
	w, err := NewWatcher(factory, netip.MustParsePrefix("10.43.0.0/16"), func() { changes.Add(1) }, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	w.Node = netip.MustParseAddr("10.64.255.250")
	if w.Table() != nil {
		t.Error("a table before anything is known")
	}
	before := uint64(time.Now().UnixMilli())
	factory.Start(ctx.Done())
	done := make(chan error)
	go func() { done <- w.Run(ctx) }()
	endpoints := func() int {
		if table := w.Table(); len(table.GetServices()) == 1 {
			return len(table.Services[0].Ports[0].Endpoints)
		}
		return -1
	}
	until := func(want int) {
		t.Helper()
		for end := time.Now().Add(5 * time.Second); endpoints() != want; time.Sleep(time.Millisecond) {
			if time.Now().After(end) {
				t.Fatalf("%d endpoints, want %d in %v", endpoints(), want, w.Table())
			}
		}
	}
	until(0)
	if at := w.Table().NodeAddress; at != "10.64.255.250" {
		t.Errorf("the node's address is %q in the table", at)
	}
	if first := w.Table().Version; first < before {
		t.Errorf("version %d is behind the clock, so pods would refuse it after a restart", first)
	}

	// Many changes in a row make few tables, each newer than the last.
	last := w.Table().Version
	for i := range 40 {
		slice = slice.DeepCopy()
		slice.Endpoints = append(slice.Endpoints, discoveryv1.Endpoint{Addresses: []string{fmt.Sprint("10.64.0.", i+1)}, Conditions: discoveryv1.EndpointConditions{Ready: &yes}})
		if _, err := slices.Update(ctx, slice, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	until(40)
	if made := changes.Load(); made > 20 {
		t.Errorf("%d tables for 40 changes in a row", made)
	}
	if now := w.Table().Version; now <= last {
		t.Errorf("version %d after %d", now, last)
	}

	// A change that routes the same is none.
	time.Sleep(2 * gather)
	made := changes.Load()
	slice = slice.DeepCopy()
	slice.Annotations = map[string]string{"a": "b"}
	if _, err := slices.Update(ctx, slice, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(3 * gather)
	if now := changes.Load(); now != made {
		t.Errorf("%d more tables for a change of an annotation", now-made)
	}
	cancel()
	if err := <-done; err != nil {
		t.Error(err)
	}
}
