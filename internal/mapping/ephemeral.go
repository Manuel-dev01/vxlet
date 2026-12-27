package mapping

import (
	"path"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
)

// EphemeralBlock is how the names of the disks begin that ephemeral containers have. The container's place in the pod's
// list follows, which Kubernetes only ever adds to.
const EphemeralBlock = "eph"

// Ephemerals are the pod's ephemeral containers, in the pod's order. They have no probes, hooks and resources.
func Ephemerals(pod *corev1.Pod) []*corev1.Container {
	var all []*corev1.Container
	for i := range pod.Spec.EphemeralContainers {
		all = append(all, (*corev1.Container)(&pod.Spec.EphemeralContainers[i].EphemeralContainerCommon))
	}
	return all
}

// Ephemeral works out how the agent is to run an ephemeral container in a machine that is there already. in.Beside has its
// image. What only a new machine could be given is refused.
func Ephemeral(in Input, container *corev1.Container, machine *clusterpb.Placed) (agentv1.ConfigContainer, []string, error) {
	var none agentv1.ConfigContainer
	if len(container.VolumeDevices) > 0 {
		return none, nil, unsupported("raw block volumes (volumeDevices) are not supported")
	}
	b := &builder{in: in, pod: in.Pod, container: container, size: Resources(in.Pod, in.Largest), stores: map[string]*Store{}, plan: &Plan{}}
	one, err := b.besideOf(container, 0, false)
	if err != nil {
		return none, nil, err
	}
	if len(one.files) > 0 {
		var names []string
		for name := range one.config.SecretEnv {
			names = append(names, name)
		}
		slices.Sort(names)
		return none, nil, unsupported("an ephemeral container cannot have variables with the values of a Secret: %s", strings.Join(names, ", "))
	}
	config := one.config
	config.Kind, config.Restart = agentv1.KindEphemeral, agentv1.RestartNever
	config.MemoryBytes, config.CPUMillis = 0, 0
	volumes := map[string]*corev1.Volume{}
	for i := range in.Pod.Spec.Volumes {
		volumes[in.Pod.Spec.Volumes[i].Name] = &in.Pod.Spec.Volumes[i]
	}
	mounts, err := one.mountsOf(volumes, one)
	if err != nil {
		return none, nil, err
	}
	for _, mount := range mounts {
		bind, found := volumeIn(in.Pod, volumes[mount.Name], machine)
		if !found {
			return none, nil, unsupported("the volume %q is not in the pod's machine as a whole: an ephemeral container can only have one that another container has", mount.Name)
		}
		bind.Path, bind.SubPath, bind.ReadOnly = mount.MountPath, mount.sub, bind.ReadOnly || mount.ReadOnly
		config.Binds = append(config.Binds, bind)
	}
	return config, b.plan.Warnings, nil
}

// volumeIn finds where a volume is in a machine, by where the pod's containers have it from.
func volumeIn(pod *corev1.Pod, volume *corev1.Volume, machine *clusterpb.Placed) (bind agentv1.ConfigBind, found bool) {
	config, _ := AgentConfig(machine)
	claimed := ClaimName(pod, volume) != ""
	image := volume.Image != nil
	files := volume.EmptyDir == nil && !claimed && !image // which can only be read, and of which a container can have a part alone
	look := func(container *corev1.Container, binds []agentv1.ConfigBind) bool {
		for _, mount := range container.VolumeMounts {
			if mount.Name != volume.Name || files && mount.SubPath+mount.SubPathExpr != "" {
				continue
			}
			for _, one := range binds {
				if one.Path == path.Clean(mount.MountPath) {
					bind = agentv1.ConfigBind{From: one.From, Disk: one.Disk, Image: image, ReadOnly: files || image || volume.PersistentVolumeClaim != nil && volume.PersistentVolumeClaim.ReadOnly}
					return true
				}
			}
		}
		return false
	}
	for _, container := range Besides(pod) {
		for _, one := range config.Containers {
			if one.Name == container.Name && look(container, one.Binds) {
				return bind, true
			}
		}
	}
	main := &pod.Spec.Containers[0]
	if look(main, config.Binds) {
		return bind, true
	}
	for _, mount := range main.VolumeMounts { // it has it whole, right there
		if mount.Name == volume.Name && !files {
			return agentv1.ConfigBind{From: path.Clean(mount.MountPath), Disk: claimed}, true
		}
	}
	return bind, false
}

// AttachesBy says whether kubectl attach reaches a container of a machine through the agent, with its input or its
// terminal. The outputs of any other are its log.
func AttachesBy(machine *clusterpb.Placed, name string) bool {
	config, _ := AgentConfig(machine)
	all := slices.Concat(config.Containers, config.Ephemeral)
	if config.Main != nil {
		all = append(all, *config.Main)
	}
	return slices.ContainsFunc(all, func(one agentv1.ConfigContainer) bool { return one.Name == name && (one.Stdin || one.TTY) })
}
