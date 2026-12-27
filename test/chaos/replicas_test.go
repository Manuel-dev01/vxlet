package chaos

import (
	"cmp"
	"context"
	"slices"
	"sync"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
)

// replicaSets plays the controller of ReplicaSets, and the scheduler, for one namespace: it makes the pods that
// are missing, on the node, and deletes those that are too many.
type replicaSets struct {
	w      *world
	cancel context.CancelFunc
	ended  sync.WaitGroup
}

func playReplicaSets(w *world) *replicaSets {
	ctx, cancel := context.WithCancel(context.Background())
	r := &replicaSets{w: w, cancel: cancel}
	r.ended.Go(func() {
		for ctx.Err() == nil {
			r.look(ctx)
			select {
			case <-ctx.Done():
			case <-time.After(50 * time.Millisecond):
			}
		}
	})
	return r
}

func (r *replicaSets) stop() {
	r.cancel()
	r.ended.Wait()
}

func (r *replicaSets) look(ctx context.Context) {
	sets, err := r.w.kube.AppsV1().ReplicaSets(r.w.namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return // it looks again
	}
	pods := r.w.kube.CoreV1().Pods(r.w.namespace)
	list, err := pods.List(ctx, metav1.ListOptions{})
	if err != nil {
		return
	}
	for i := range sets.Items {
		set := &sets.Items[i]
		var has []corev1.Pod
		for _, pod := range list.Items {
			if metav1.IsControlledBy(&pod, set) && pod.DeletionTimestamp == nil && !ended(&pod) {
				has = append(has, pod)
			}
		}
		want := int(*set.Spec.Replicas)
		for range want - len(has) {
			template := set.Spec.Template.DeepCopy()
			pod := &corev1.Pod{ObjectMeta: template.ObjectMeta, Spec: template.Spec}
			pod.GenerateName, pod.Spec.NodeName = set.Name+"-", nodeName
			pod.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(set, appsv1.SchemeGroupVersion.WithKind("ReplicaSet"))}
			if _, err := pods.Create(ctx, pod, metav1.CreateOptions{}); err != nil && ctx.Err() == nil {
				r.w.Errorf("make a pod of %s: %v", set.Name, err)
			}
		}
		// Those that are not ready go first, and then the youngest.
		slices.SortFunc(has, func(a, b corev1.Pod) int {
			rank := map[bool]int{false: 0, true: 1}
			return cmp.Or(rank[isReady(&a)]-rank[isReady(&b)], b.CreationTimestamp.Compare(a.CreationTimestamp.Time), cmp.Compare(a.Name, b.Name))
		})
		for i := range max(0, len(has)-want) {
			if err := pods.Delete(ctx, has[i].Name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) && ctx.Err() == nil {
				r.w.Errorf("delete the pod %s: %v", has[i].Name, err)
			}
		}
	}
}

// deploy makes the ReplicaSet that a Deployment would, whose pods scale by fork.
func (w *world) deploy(name string, replicas int32, change ...func(*appsv1.ReplicaSet)) *appsv1.ReplicaSet {
	w.Helper()
	labels := map[string]string{"app": name, appsv1.DefaultDeploymentUniqueLabelKey: "5d4"}
	set := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels},
		Spec: appsv1.ReplicaSetSpec{
			Replicas: &replicas, Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels, Annotations: map[string]string{"vxlet.dev/scale": "fork"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: shared.image}}},
			},
		},
	}
	for _, one := range change {
		one(set)
	}
	set, err := w.kube.AppsV1().ReplicaSets(w.namespace).Create(w.Context(), set, metav1.CreateOptions{})
	if err != nil {
		w.Fatal(err)
	}
	return set
}

func (w *world) scale(name string, replicas int32) {
	w.Helper()
	sets := w.kube.AppsV1().ReplicaSets(w.namespace)
	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		set, err := sets.Get(w.Context(), name, metav1.GetOptions{})
		if err != nil {
			return err
		}
		set.Spec.Replicas = &replicas
		_, err = sets.Update(w.Context(), set, metav1.UpdateOptions{})
		return err
	}); err != nil {
		w.Fatal(err)
	}
}
