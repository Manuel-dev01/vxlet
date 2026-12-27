package mapping

import (
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
)

// ImageBlock is how the names of the disks begin that image volumes have.
const ImageBlock = "img"

// imageVolume is in front of the names that ImageVolumes gives. No container's name has a slash.
const imageVolume = "volumes/"

// ImageVolumes are the image volumes that a container of the pod mounts. Each is given as a container of which only the
// name, the image and its pull policy count, since its disk is made just as that of a container besides the main one.
func ImageVolumes(pod *corev1.Pod) []*corev1.Container {
	var all []*corev1.Container
	for _, volume := range pod.Spec.Volumes {
		if name := imageVolume + volume.Name; volume.Image != nil && UserOf(pod, name) != "" {
			all = append(all, &corev1.Container{Name: name, Image: volume.Image.Reference, ImagePullPolicy: volume.Image.PullPolicy})
		}
	}
	return all
}

// IsImageVolume says whether a name is of ImageVolumes.
func IsImageVolume(name string) bool { return strings.HasPrefix(name, imageVolume) }

// UserOf is the container that cannot start without a disk: for one of ImageVolumes the first that mounts it, and else
// the container of that name itself.
func UserOf(pod *corev1.Pod, name string) string {
	volume, is := strings.CutPrefix(name, imageVolume)
	if !is {
		return name
	}
	for _, container := range slices.Concat(pod.Spec.InitContainers, pod.Spec.Containers) {
		if slices.ContainsFunc(container.VolumeMounts, func(mount corev1.VolumeMount) bool { return mount.Name == volume }) {
			return container.Name
		}
	}
	return ""
}
