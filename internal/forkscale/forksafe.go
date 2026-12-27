// Package forkscale decides how a ReplicaSet scales out by fork: whether its pods may be forked,
// what state its ready-point is in, and what a new pod does while there is no point to start from.
//
// These decisions are pure functions of Kubernetes objects, virtax points and the time they are given, so
// a controller that restarts comes to the same answer. The Scaler reads what they need, and does what they
// say: it captures the first replica, and removes the points that are of no more use.
package forkscale

import (
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"

	"github.com/Manuel-dev01/vxlet/internal/mapping"
)

// OwnerKind is the kind of the object that controls a pod, as its owner reference says it.
type OwnerKind string

// The kinds a pod may have. Only a ReplicaSet's pods are forked.
const (
	OwnerNone        OwnerKind = ""
	OwnerReplicaSet  OwnerKind = "ReplicaSet"
	OwnerStatefulSet OwnerKind = "StatefulSet"
	OwnerDaemonSet   OwnerKind = "DaemonSet"
	OwnerJob         OwnerKind = "Job"
)

// Reason is a stable code for why a pod template cannot be forked.
type Reason string

// The reasons.
const (
	ReasonOwner          Reason = "NotOwnedByReplicaSet"
	ReasonContainers     Reason = "NotOneContainer"
	ReasonInitContainers Reason = "InitContainers"
	ReasonRestartPolicy  Reason = "RestartPolicyNotAlways"
	ReasonEnv            Reason = "PodIdentityInEnv"
	ReasonCommand        Reason = "PodIdentityInCommand"
	ReasonSubPath        Reason = "PodIdentityInSubPath"
	ReasonDownwardFile   Reason = "PodIdentityInFile"
	ReasonClaim          Reason = "PersistentVolumeClaim"
	ReasonEphemeral      Reason = "EphemeralVolumeClaim"
	ReasonHostPath       Reason = "HostPath"
	ReasonImageVolume    Reason = "ImageVolume"
)

// Unsafe is one thing that keeps a template from being forked. Message says what to change.
type Unsafe struct {
	Reason  Reason
	Message string
}

// identityFields are the fields whose values differ between the pods of one ReplicaSet. Labels and
// annotations are not among them: every replica gets the template's.
var identityFields = []string{"metadata.name", "metadata.uid", "status.podIP", "status.podIPs"}

func isIdentity(ref *corev1.ObjectFieldSelector) bool {
	return ref != nil && slices.Contains(identityFields, ref.FieldPath)
}

// ForkSafe lists everything that keeps the pods of a template from being forked, in the template's
// order; nothing when they can be. A fork carries on with the memory of the replica it came from,
// so whatever that replica learned about itself when it started would be wrong in every fork.
//
// It sees only what the template declares. An application that takes its identity from the hostname
// when it starts passes, and is for the user to know about.
func ForkSafe(template *corev1.PodTemplateSpec, owner OwnerKind) []Unsafe {
	if template == nil {
		template = &corev1.PodTemplateSpec{}
	}
	c := &checker{}
	spec := &template.Spec
	switch owner {
	case OwnerReplicaSet:
	case OwnerNone:
		c.add(ReasonOwner, "the pod has no owner: only the pods of a ReplicaSet are forked, so use a Deployment")
	default:
		c.add(ReasonOwner, "the pod is owned by a %s: only the pods of a ReplicaSet, which are interchangeable, are forked", owner)
	}
	if n := len(spec.Containers); n != 1 {
		c.add(ReasonContainers, "the pod has %d containers, and only a pod with exactly one is forked", n)
	}
	if len(spec.InitContainers) > 0 {
		c.add(ReasonInitContainers, "the pod has init containers (%s), which a fork would not run: do their work in the main container or in the image", containerNames(spec.InitContainers))
	}
	// An empty policy means Always.
	if policy := spec.RestartPolicy; policy != "" && policy != corev1.RestartPolicyAlways {
		c.add(ReasonRestartPolicy, "restartPolicy is %s, and only pods that always restart are forked", policy)
	}
	for i := range spec.Containers {
		// A container may have a policy of its own, which wins over the pod's.
		if policy := spec.Containers[i].RestartPolicy; policy != nil && *policy != corev1.ContainerRestartPolicyAlways {
			c.add(ReasonRestartPolicy, "the restartPolicy of container %s is %s, and only pods that always restart are forked", spec.Containers[i].Name, *policy)
		}
	}
	for _, containers := range [][]corev1.Container{spec.InitContainers, spec.Containers} {
		for i := range containers {
			c.container(&containers[i])
		}
	}
	for i := range spec.Volumes {
		c.volume(&spec.Volumes[i])
	}
	return c.found
}

func containerNames(containers []corev1.Container) string {
	names := make([]string, len(containers))
	for i := range containers {
		names[i] = containers[i].Name
	}
	return strings.Join(names, ", ")
}

type checker struct{ found []Unsafe }

func (c *checker) add(reason Reason, format string, args ...any) {
	c.found = append(c.found, Unsafe{reason, fmt.Sprintf(format, args...)})
}

// container follows the pod's identity from the variables that hold it to every place that names
// one of them. A user who removes the variable alone would otherwise meet the next place only then.
func (c *checker) container(container *corev1.Container) {
	// The value a variable has in the end is the last one given for it, and $(NAME) in a value
	// means what NAME was up to there. So this follows the list as the kubelet does.
	holds := map[string]bool{}
	for _, env := range container.Env {
		if env.ValueFrom != nil {
			holds[env.Name] = isIdentity(env.ValueFrom.FieldRef)
			if holds[env.Name] {
				c.add(ReasonEnv, "the variable %s of container %s is the pod's %s, and a running process keeps the value of the pod it was forked from: remove it, and have the application read the hostname or its address when it needs them",
					env.Name, container.Name, env.ValueFrom.FieldRef.FieldPath)
			}
			continue
		}
		named := references(holds, env.Value)
		holds[env.Name] = len(named) > 0
		if len(named) > 0 {
			c.add(ReasonEnv, "the variable %s of container %s is made from %s, which differs for each pod: a running process keeps the value of the pod it was forked from",
				env.Name, container.Name, list(named))
		}
	}
	for _, part := range []struct {
		field string
		texts []string
	}{{"command", container.Command}, {"args", container.Args}} {
		if named := references(holds, part.texts...); len(named) > 0 {
			c.add(ReasonCommand, "the %s of container %s names %s, which differs for each pod: a fork runs on with what the first replica was started with",
				part.field, container.Name, list(named))
		}
	}
	for _, mount := range container.VolumeMounts {
		if named := references(holds, mount.SubPathExpr); len(named) > 0 {
			c.add(ReasonSubPath, "the subPathExpr of the mount at %s in container %s names %s, which differs for each pod: a fork keeps the first replica's directory",
				mount.MountPath, container.Name, list(named))
		}
	}
}

// references are the variables among those marked that the texts name as $(NAME). An escaped
// $$(NAME) names none.
func references(marked map[string]bool, texts ...string) []string {
	var named []string
	for _, text := range texts {
		mapping.Expand(text, func(name string) (string, bool) {
			if marked[name] && !slices.Contains(named, name) {
				named = append(named, name)
			}
			return "", true
		})
	}
	return named
}

func list(names []string) string { return "$(" + strings.Join(names, "), $(") + ")" }

// volume checks a volume whether or not a container mounts it: one that is not mounted is a claim
// or a mistake, and neither is worth a fork that differs from a cold start.
func (c *checker) volume(volume *corev1.Volume) {
	switch {
	case volume.PersistentVolumeClaim != nil:
		c.add(ReasonClaim, "the volume %s is the PersistentVolumeClaim %s, whose disk cannot be shared with a fork: keep the data outside the pod, or scale without forks",
			volume.Name, volume.PersistentVolumeClaim.ClaimName)
	case volume.Ephemeral != nil:
		c.add(ReasonEphemeral, "the ephemeral volume %s is a PersistentVolumeClaim of each pod's own, and a fork would come with the first replica's data: use an emptyDir", volume.Name)
	case volume.HostPath != nil:
		c.add(ReasonHostPath, "the volume %s is a hostPath, and a pod has no host to share: use an emptyDir, a ConfigMap or a Secret", volume.Name)
	case volume.Image != nil:
		c.add(ReasonImageVolume, "the volume %s is the image %s, which the machine has as a disk besides its root disk, and only the root disk goes with the memory: have the files in the container's own image, or scale without forks",
			volume.Name, volume.Image.Reference)
	case volume.DownwardAPI != nil:
		c.files(volume.Name, volume.DownwardAPI.Items)
	case volume.Projected != nil:
		// A projected service-account token is each pod's own too, but it is made to be read again
		// as it is renewed, and the file is replaced in the fork.
		for _, source := range volume.Projected.Sources {
			if source.DownwardAPI != nil {
				c.files(volume.Name, source.DownwardAPI.Items)
			}
		}
	}
}

func (c *checker) files(volume string, items []corev1.DownwardAPIVolumeFile) {
	for _, item := range items {
		if isIdentity(item.FieldRef) {
			c.add(ReasonDownwardFile, "the file %s of volume %s is the pod's %s: a fork gets its own file, but the application may have read the first replica's already. Remove it, and have the application read the hostname when it needs it",
				item.Path, volume, item.FieldRef.FieldPath)
		}
	}
}
