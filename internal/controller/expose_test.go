package controller

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/Manuel-dev01/vxlet/agent/guest/guesttest"
	"github.com/Manuel-dev01/vxlet/internal/state"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

// A Service of type NodePort is reached through a pod, and through another once that one is gone: from the fault to the
// public port, with all of vxlet in between. Only what the fake cannot do is missing: the time that a real virtax and
// a real API server take.
func TestPublicPort(t *testing.T) {
	k, control := newKube(t), fakecontrol.New(t, guesttest.Agent(t), fakecontrol.PointsReadyAtOnce(), fakecontrol.Workers("one", "two", "three"))
	free, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	listen := free.Addr().String()
	_ = free.Close()
	callers := filepath.Join(t.TempDir(), "client-ca.crt")
	if err := os.WriteFile(callers, k.caPEM(), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(t.Context())
	ended := make(chan error, 1)
	go func() {
		ended <- Run(ctx, Config{
			Virtax: control.Dial(), Kube: k, Cluster: "test", Architecture: modelpb.Architecture_ARCHITECTURE_X86_64,
			Address: netip.MustParseAddr("127.0.0.1"), Listen: listen,
			Domain: "cluster.local", DNS: netip.MustParseAddr("10.43.0.10"), ServiceCIDR: netip.MustParsePrefix("10.43.0.0/16"),
			KubeCA: k.caPEM(), ClientCAFile: callers, Version: "v1.37.1+vxlet.test", Log: slog.New(slog.DiscardHandler),
		})
	}()
	defer func() { stop(); <-ended }()

	service := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "web", UID: "6f1c2d3e-0000-4000-8000-0000000000aa"},
		Spec: corev1.ServiceSpec{Type: corev1.ServiceTypeNodePort, ClusterIP: "10.43.0.20", ClusterIPs: []string{"10.43.0.20"},
			Ports: []corev1.ServicePort{{Protocol: corev1.ProtocolTCP, Port: 80, NodePort: 30080}}},
	}
	if _, err := k.CoreV1().Services("default").Create(ctx, service, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	slice := &discoveryv1.EndpointSlice{
		ObjectMeta:  metav1.ObjectMeta{Namespace: "default", Name: "web-1", Labels: map[string]string{discoveryv1.LabelServiceName: "web"}},
		AddressType: discoveryv1.AddressTypeIPv4, Ports: []discoveryv1.EndpointPort{{Port: new(int32(8080)), Protocol: new(corev1.ProtocolTCP), Name: new("")}},
	}
	app := appImage(t)
	pods := k.CoreV1().Pods("default")
	for i := range 3 {
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: fmt.Sprint("web-", i), UID: types.UID(fmt.Sprintf("6f1c2d3e-0000-4000-8000-00000000000%d", i))},
			Spec:       corev1.PodSpec{NodeName: "virtax-amd64", Containers: []corev1.Container{{Name: "main", Image: app}}},
		}
		if _, err := pods.Create(ctx, pod, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		until(t, "the pod is ready", func() bool {
			now, err := pods.Get(ctx, pod.Name, metav1.GetOptions{})
			if err != nil || now.Status.PodIP == "" || !slices.ContainsFunc(now.Status.Conditions, func(c corev1.PodCondition) bool {
				return c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue
			}) {
				return false
			}
			slice.Endpoints = append(slice.Endpoints, discoveryv1.Endpoint{Addresses: []string{now.Status.PodIP}, Conditions: discoveryv1.EndpointConditions{Ready: new(true)},
				TargetRef: &corev1.ObjectReference{Kind: "Pod", Namespace: "default", Name: now.Name, UID: now.UID}})
			return true
		})
	}
	if _, err := k.DiscoveryV1().EndpointSlices("default").Create(ctx, slice, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}

	api := control.Dial()
	at := netip.MustParseAddrPort(fakecontrol.PublicAddress + ":30080")
	entry := func() *clusterpb.Placed {
		id, port, ok := control.Knock("198.51.100.7", clusterpb.Protocol_PROTOCOL_TCP, at)
		if !ok {
			return nil
		}
		if port != 62848 {
			t.Errorf("it leads to port %d", port)
		}
		machine, err := api.Machine.Get(ctx, &machinepb.GetRequest{Machine: id})
		if err != nil {
			return nil // it is being removed
		}
		return machine
	}
	until(t, "the node port answers", func() bool { return entry() != nil })

	for _, fault := range []struct {
		name string
		do   func(pod string, on string)
	}{
		{"its worker is dead for virtax", func(_, on string) { control.LoseWorker(on) }},
		{"it is deleted", func(pod, _ string) {
			if err := pods.Delete(ctx, pod, metav1.DeleteOptions{}); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		was := entry()
		if was == nil {
			t.Fatal("the node port does not answer")
		}
		fault.do(was.GetLabels()[state.LabelPod], was.GetOn())
		began := time.Now()
		for now := entry(); now == nil || now.GetId() == was.GetId(); now = entry() {
			if time.Since(began) > 15*time.Second {
				t.Fatalf("%s: the port does not lead to another pod", fault.name)
			}
			time.Sleep(100 * time.Microsecond)
		}
		t.Logf("%s: the port led to another pod after %s", fault.name, time.Since(began).Round(100*time.Microsecond))
	}

	if err := k.CoreV1().Services("default").Delete(ctx, "web", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	until(t, "the port is released", func() bool { return len(control.Calls("Port.Release")) == 1 })
}
