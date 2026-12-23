package controller

import (
	"strconv"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
)

// The fake API takes any version, and the real one does not. So here it is made to look at it.
func TestUpdateStatusOfChangedPod(t *testing.T) {
	stored := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "a", Name: "web", UID: "1", ResourceVersion: "7", Labels: map[string]string{"new": "yes"}}}
	kube := fake.NewClientset(stored)
	kube.PrependReactor("update", "pods", func(action clienttesting.Action) (bool, runtime.Object, error) {
		given := action.(clienttesting.UpdateAction).GetObject().(*corev1.Pod)
		now, err := kube.Tracker().Get(action.GetResource(), "a", "web")
		if err != nil {
			return true, nil, err
		}
		if version := now.(*corev1.Pod).ResourceVersion; given.ResourceVersion != version {
			return true, nil, apierrors.NewConflict(action.GetResource().GroupResource(), "web", nil)
		}
		number, err := strconv.Atoi(given.ResourceVersion)
		given.ResourceVersion = strconv.Itoa(number + 1)
		return false, nil, err // and it is kept
	})
	pods := podClient{kube.CoreV1(), nil}.Pods("a")
	status := func(uid types.UID, phase corev1.PodPhase) error {
		_, err := pods.UpdateStatus(t.Context(), &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Namespace: "a", Name: "web", UID: uid, ResourceVersion: "3"}, Status: corev1.PodStatus{Phase: phase},
		}, metav1.UpdateOptions{})
		return err
	}
	if err := status("1", corev1.PodRunning); err != nil {
		t.Fatal(err)
	}
	if err := status("2", corev1.PodFailed); !apierrors.IsConflict(err) {
		t.Errorf("the status of another pod of the same name: %v, want a conflict", err)
	}
	now, err := pods.Get(t.Context(), "web", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if now.Status.Phase != corev1.PodRunning || now.Labels["new"] != "yes" || now.ResourceVersion != "8" {
		t.Errorf("the pod is %+v", now)
	}
}
