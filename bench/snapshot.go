package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/utils/ptr"
)

// The figures of a volume snapshot.
const (
	figureSnapshot = "snapshot.ready"         // from making the VolumeSnapshot until it can be used
	figureRestore  = "snapshot.restore_ready" // from making a claim of it until a pod with that is ready
	modeSnapshot   = "snapshot"
)

var snapshots = schema.GroupVersionResource{Group: "snapshot.storage.k8s.io", Version: "v1", Resource: "volumesnapshots"}

// snapshot takes snapshots of the volume of a pod that runs, and starts the same pod from each.
func (b *bench) snapshot(ctx context.Context) error {
	source, err := b.kube.CoreV1().Pods(b.namespace).Get(ctx, b.pod, metav1.GetOptions{})
	if err != nil {
		return err
	}
	volume, err := claimOf(source)
	if err != nil {
		return err
	}
	claim, err := b.kube.CoreV1().PersistentVolumeClaims(b.namespace).Get(ctx, volume.PersistentVolumeClaim.ClaimName, metav1.GetOptions{})
	if err != nil {
		return err
	}
	out, err := openResults(b.out)
	if err != nil {
		return err
	}
	defer out.close()
	if err := out.describe(ctx, b, source.Spec.Containers[0], map[string]any{
		"scenario": modeSnapshot, "pod": b.pod, "check": b.check, "runs": b.runs, "size": claim.Status.Capacity.Storage().String(),
	}); err != nil {
		return err
	}
	for i := range b.runs {
		if err := b.snapshotOnce(ctx, out, source, claim, i); err != nil {
			return fmt.Errorf("run %d: %w", i, err)
		}
	}
	return nil
}

func claimOf(pod *corev1.Pod) (*corev1.Volume, error) {
	var found *corev1.Volume
	for i := range pod.Spec.Volumes {
		if pod.Spec.Volumes[i].PersistentVolumeClaim == nil {
			continue
		}
		if found != nil {
			return nil, fmt.Errorf("the pod %s has more than one claim", pod.Name)
		}
		found = &pod.Spec.Volumes[i]
	}
	if found == nil {
		return nil, fmt.Errorf("the pod %s has no claim", pod.Name)
	}
	return found, nil
}

func (b *bench) snapshotOnce(ctx context.Context, out *results, source *corev1.Pod, claim *corev1.PersistentVolumeClaim, run int) (err error) {
	name := fmt.Sprintf("bench-%s-%d", source.Name, run)
	want, err := b.exec(ctx, source, "sh", "-c", b.check)
	if err != nil {
		return fmt.Errorf("the check in the source: %w", err)
	}
	defer func() { err = errors.Join(err, b.removeSnapshot(ctx, name)) }()

	shots := b.objects.Resource(snapshots).Namespace(b.namespace)
	began := time.Now()
	if _, err := shots.Create(ctx, &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "snapshot.storage.k8s.io/v1", "kind": "VolumeSnapshot", "metadata": map[string]any{"name": name},
		"spec": map[string]any{"source": map[string]any{"persistentVolumeClaimName": claim.Name}},
	}}, metav1.CreateOptions{}); err != nil {
		return err
	}
	if err := b.often(ctx, "the snapshot can be used", func() (bool, error) {
		now, err := shots.Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return false, err
		}
		ready, _, _ := unstructured.NestedBool(now.Object, "status", "readyToUse")
		why, _, _ := unstructured.NestedString(now.Object, "status", "error", "message")
		if why != "" {
			return ready, errors.New(why)
		}
		return ready, nil
	}); err != nil {
		return err
	}
	taken := time.Since(began)

	began = time.Now()
	if _, err := b.kube.CoreV1().PersistentVolumeClaims(b.namespace).Create(ctx, &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: claim.Spec.StorageClassName, AccessModes: claim.Spec.AccessModes, Resources: claim.Spec.Resources,
			DataSource: &corev1.TypedLocalObjectReference{APIGroup: ptr.To(snapshots.Group), Kind: "VolumeSnapshot", Name: name},
		},
	}, metav1.CreateOptions{}); err != nil {
		return err
	}
	pods := b.kube.CoreV1().Pods(b.namespace)
	pod, err := pods.Create(ctx, restored(source, name), metav1.CreateOptions{})
	if err != nil {
		return err
	}
	if err := b.often(ctx, "the pod from the snapshot is ready", func() (bool, error) {
		pod, err = pods.Get(ctx, name, metav1.GetOptions{})
		return err == nil && isReady(pod), err
	}); err != nil {
		return err
	}
	back := time.Since(began)
	got, err := b.exec(ctx, pod, "sh", "-c", b.check)
	if err != nil {
		return fmt.Errorf("the check in the copy: %w", err)
	}
	if !bytes.Equal(got, want) {
		return fmt.Errorf("the check gives %q in the copy, and %q in the source", bytes.TrimSpace(got), bytes.TrimSpace(want))
	}
	b.log.Info("restored", "run", run, "snapshot", taken, "restore", back)
	sample := func(figure string, value time.Duration) error {
		return out.sample(sample{Figure: figure, Mode: modeSnapshot, From: 1, N: 1, Run: run, Value: value.Seconds(), Unit: "s", T: time.Now().UTC()})
	}
	return errors.Join(sample(figureSnapshot, taken), sample(figureRestore, back))
}

// restored is the source's pod with another claim, and nobody's.
func restored(source *corev1.Pod, name string) *corev1.Pod {
	spec := *source.Spec.DeepCopy()
	spec.NodeName, spec.Hostname, spec.Subdomain, spec.Priority, spec.PreemptionPolicy = "", "", "", nil, nil
	token := ""
	var volumes []corev1.Volume
	for _, volume := range spec.Volumes {
		if volume.Projected != nil && strings.HasPrefix(volume.Name, "kube-api-access-") { // the API server adds it again
			token = volume.Name
			continue
		}
		if volume.PersistentVolumeClaim != nil {
			volume.PersistentVolumeClaim.ClaimName = name
		}
		volumes = append(volumes, volume)
	}
	spec.Volumes = volumes
	for i := range spec.Containers {
		var mounts []corev1.VolumeMount
		for _, mount := range spec.Containers[i].VolumeMounts {
			if mount.Name != token {
				mounts = append(mounts, mount)
			}
		}
		spec.Containers[i].VolumeMounts = mounts
	}
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: spec}
}

// removeSnapshot takes away what a run made, and waits until the pod is gone, whose disk is in use until then.
func (b *bench) removeSnapshot(ctx context.Context, name string) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Minute)
	defer cancel()
	pods := b.kube.CoreV1().Pods(b.namespace)
	failed := []error{pods.Delete(ctx, name, metav1.DeleteOptions{})}
	if failed[0] == nil {
		failed[0] = b.until(ctx, "the pod is gone", func() (bool, error) {
			_, err := pods.Get(ctx, name, metav1.GetOptions{})
			return apierrors.IsNotFound(err), nil
		})
	}
	failed = append(failed, b.kube.CoreV1().PersistentVolumeClaims(b.namespace).Delete(ctx, name, metav1.DeleteOptions{}),
		b.objects.Resource(snapshots).Namespace(b.namespace).Delete(ctx, name, metav1.DeleteOptions{}))
	for i, err := range failed {
		if apierrors.IsNotFound(err) {
			failed[i] = nil
		}
	}
	return errors.Join(failed...)
}
