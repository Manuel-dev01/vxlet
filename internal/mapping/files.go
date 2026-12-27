package mapping

import (
	"maps"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/internal/state"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// Files are the files of a pod's volumes as they are to be now, and the stores that they are in, by name. A Secret or
// ConfigMap can get and lose keys while the pod runs, and one that is optional can come and go. It fails when one that
// the pod cannot do without is missing: a pod that runs keeps its files then.
func Files(in Input) ([]*modelpb.SecretFile, []Store, error) {
	in.ClaimDisks = map[string]string{}
	for i := range in.Pod.Spec.Volumes {
		if claim := ClaimName(in.Pod, &in.Pod.Spec.Volumes[i]); claim != "" {
			in.ClaimDisks[claim] = "-" // which disk it is does not matter here
		}
	}
	in.Beside = map[string]Beside{}
	for _, volume := range ImageVolumes(in.Pod) {
		in.Beside[volume.Name] = Beside{Disk: "-"}
	}
	b := &builder{in: in, pod: in.Pod, stores: map[string]*Store{}, plan: &Plan{PodStore: OwnStore(in.Pod)}}
	of := func(container *corev1.Container) (builder, error) {
		one := builder{in: in, pod: in.Pod, container: container, stores: map[string]*Store{}, plan: &Plan{PodStore: b.plan.PodStore}}
		if !slices.ContainsFunc(container.VolumeMounts, func(mount corev1.VolumeMount) bool { return mount.SubPathExpr != "" }) {
			return one, nil
		}
		_, err := one.environment()
		return one, err
	}
	main, err := of(&in.Pod.Spec.Containers[0])
	if err != nil {
		return nil, nil, err
	}
	b.container, b.vars = main.container, main.vars
	var others []*beside
	for _, container := range Besides(in.Pod) {
		one, err := of(container)
		if err != nil {
			return nil, nil, err
		}
		others = append(others, &beside{builder: one})
	}
	volumes, err := b.volumes(others)
	if err != nil {
		return nil, nil, err
	}
	var stores []Store
	for _, name := range slices.Sorted(maps.Keys(b.stores)) {
		stores = append(stores, *b.stores[name])
	}
	return volumes.files, stores, nil
}

// OwnStore is the name of a pod's own store.
func OwnStore(pod *corev1.Pod) string { return state.StoreName(string(pod.UID)) }

// OfVolume says whether a file of a machine is one of its pod's volumes, and not a variable of a container.
func OfVolume(file *modelpb.SecretFile) bool {
	return !strings.HasPrefix(file.GetPath(), agentv1.ContainersDir+"/")
}

// Shows says whether a volume of the pod has files of this Secret, or of this ConfigMap.
func Shows(pod *corev1.Pod, secret, configMap string) bool {
	return slices.ContainsFunc(pod.Spec.Volumes, func(volume corev1.Volume) bool {
		switch {
		case volume.Secret != nil:
			return secret != "" && volume.Secret.SecretName == secret
		case volume.ConfigMap != nil:
			return configMap != "" && volume.ConfigMap.Name == configMap
		case volume.Projected != nil:
			return slices.ContainsFunc(volume.Projected.Sources, func(source corev1.VolumeProjection) bool {
				return secret != "" && source.Secret != nil && source.Secret.Name == secret ||
					configMap != "" && source.ConfigMap != nil && source.ConfigMap.Name == configMap
			})
		}
		return false
	})
}
