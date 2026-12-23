package controller

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
)

// What is written comes from a pod as it was before somebody labelled it. The status takes the place of the one
// before, and the rest stays.
func TestUpdateStatusLeavesTheRest(t *testing.T) {
	kube := fake.NewClientset(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "a", Name: "web", UID: "1", Labels: map[string]string{"new": "yes"}},
		Status:     corev1.PodStatus{Phase: corev1.PodPending, Reason: "Creating"},
	})
	pods := podClient{kube.CoreV1(), nil}.Pods("a")
	status := func(name string, uid types.UID, phase corev1.PodPhase) error {
		_, err := pods.UpdateStatus(t.Context(), &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Namespace: "a", Name: name, UID: uid, ResourceVersion: "3"}, Status: corev1.PodStatus{Phase: phase},
		}, metav1.UpdateOptions{})
		return err
	}
	if err := status("web", "1", corev1.PodRunning); err != nil {
		t.Fatal(err)
	}
	if err := status("web", "2", corev1.PodFailed); !apierrors.IsNotFound(err) {
		t.Errorf("the status of another pod of the same name: %v, want that it is not found", err)
	}
	if err := status("gone", "3", corev1.PodFailed); !apierrors.IsNotFound(err) {
		t.Errorf("the status of a pod that is gone: %v, want that it is not found", err)
	}
	now, err := pods.Get(t.Context(), "web", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if now.Status.Phase != corev1.PodRunning || now.Status.Reason != "" || now.Labels["new"] != "yes" {
		t.Errorf("the pod is %+v", now)
	}
}
