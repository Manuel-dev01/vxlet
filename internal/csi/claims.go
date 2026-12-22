package csi

import (
	"fmt"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/Manuel-dev01/vxlet/internal/mapping"
)

// ClaimDisks gives the ids of the disks behind a pod's PersistentVolumeClaims, by claim name, as
// mapping.Input.ClaimDisks takes them.
//
// claims are the PersistentVolumeClaims that the pod's volumes name (see mapping.ClaimName), by name, and
// volumes the PersistentVolumes that those are bound to, by name. One that is not in the map does not exist.
// The error is a *mapping.Error, whose Waiting says whether it can pass without a change to the pod.
func ClaimDisks(
	pod *corev1.Pod, claims map[string]*corev1.PersistentVolumeClaim, volumes map[string]*corev1.PersistentVolume,
) (map[string]string, error) {
	disks := map[string]string{}
	claimOf := map[string]string{} // by disk
	for i := range pod.Spec.Volumes {
		volume := &pod.Spec.Volumes[i]
		name := mapping.ClaimName(pod, volume)
		if name == "" {
			continue
		}
		if disks[name] != "" {
			return nil, never("persistentvolumeclaim %q is wanted by two volumes of the pod, and a disk is attached once", name)
		}
		disk, err := claimDisk(pod, volume, claims[name], volumes)
		if err != nil {
			return nil, err
		}
		if other := claimOf[disk]; other != "" {
			return nil, never("persistentvolumeclaims %q and %q are of one disk, %s, and a disk is attached once", other, name, disk)
		}
		disks[name], claimOf[disk] = disk, name
	}
	return disks, nil
}

func claimDisk(
	pod *corev1.Pod, volume *corev1.Volume, claim *corev1.PersistentVolumeClaim, volumes map[string]*corev1.PersistentVolume,
) (string, error) {
	name := mapping.ClaimName(pod, volume)
	if claim == nil {
		return "", yet("persistentvolumeclaim %q not found", name)
	}
	if volume.Ephemeral != nil && !metav1.IsControlledBy(claim, pod) {
		return "", yet("persistentvolumeclaim %q was not made for this pod, and stands in the way of its ephemeral volume", name)
	}
	if claim.Status.Phase == corev1.ClaimLost {
		return "", yet("persistentvolumeclaim %q has lost its persistentvolume %q", name, claim.Spec.VolumeName)
	}
	if claim.Status.Phase != corev1.ClaimBound || claim.Spec.VolumeName == "" {
		return "", yet("persistentvolumeclaim %q is not bound yet", name)
	}
	bound := volumes[claim.Spec.VolumeName]
	if bound == nil {
		return "", yet("persistentvolumeclaim %q is bound to the persistentvolume %q, which was not found", name, claim.Spec.VolumeName)
	}
	if ref := bound.Spec.ClaimRef; ref == nil || ref.UID != claim.UID {
		return "", yet("persistentvolumeclaim %q is bound to the persistentvolume %q, which is another claim's", name, bound.Name)
	}
	source := bound.Spec.CSI
	if source == nil || source.Driver != DriverName {
		return "", never("persistentvolumeclaim %q is not a volume of %s, and no other can be attached: use the StorageClass vxlet", name, DriverName)
	}
	if mode := bound.Spec.VolumeMode; mode != nil && *mode == corev1.PersistentVolumeBlock {
		return "", never("persistentvolumeclaim %q is a raw block volume, and volumes are used as file systems", name)
	}
	if source.VolumeHandle == "" {
		return "", never("the persistentvolume %q names no disk", bound.Name)
	}
	return source.VolumeHandle, nil
}

// yet is for what the cluster can still bring about, and never for what needs another pod or claim.
func yet(format string, args ...any) error {
	return &mapping.Error{Reason: mapping.ReasonConfig, Message: fmt.Sprintf(format, args...), Waiting: true}
}

func never(format string, args ...any) error {
	return &mapping.Error{Reason: mapping.ReasonUnsupported, Message: fmt.Sprintf(format, args...)}
}
