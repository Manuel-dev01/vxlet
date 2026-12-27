package mapping

import (
	"cmp"
	"fmt"
	"path"
	"slices"

	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// beside is a container besides the main one, which the agent runs. It has a builder of its own for its variables and
// its command, which adds to the same plan.
type beside struct {
	builder
	config agentv1.ConfigContainer
	files  []*modelpb.SecretFile // with the values of its secret variables
	device *modelpb.Device       // its root file system
}

// Besides are the pod's containers besides the main one, in the order in which they start: the init containers and
// sidecars, and then the others.
func Besides(pod *corev1.Pod) []*corev1.Container {
	var all []*corev1.Container
	for i := range pod.Spec.InitContainers {
		all = append(all, &pod.Spec.InitContainers[i])
	}
	for i := range pod.Spec.Containers {
		if i > 0 {
			all = append(all, &pod.Spec.Containers[i])
		}
	}
	return all
}

// IsSidecar says whether an init container is one that goes on beside the others.
func IsSidecar(container *corev1.Container) bool {
	return container.RestartPolicy != nil && *container.RestartPolicy == corev1.ContainerRestartPolicyAlways
}

func (b *builder) beside() ([]*beside, error) {
	var all []*beside
	for i, container := range Besides(b.pod) {
		one, err := b.besideOf(container, i, i < len(b.pod.Spec.InitContainers))
		if err != nil {
			return nil, err
		}
		all = append(all, one)
	}
	return all, nil
}

func (b *builder) besideOf(container *corev1.Container, nth int, first bool) (*beside, error) {
	from := b.in.Beside[container.Name]
	if from.Disk == "" {
		return nil, fmt.Errorf("the container %s has no disk", container.Name)
	}
	one := &beside{builder: builder{
		in: b.in, pod: b.pod, container: container, image: from.Image, size: b.size, stores: b.stores, plan: b.plan,
	}}
	values, err := one.environment()
	if err != nil {
		return nil, err
	}
	command, args, err := one.command()
	if err != nil {
		return nil, err
	}
	user, err := User(b.pod, container, from.Image)
	if err != nil {
		return nil, err
	}
	config := agentv1.ConfigContainer{
		Name: container.Name, Kind: agentv1.KindApp, Command: slices.Concat(command, args),
		Env: map[string]string{}, SecretEnv: map[string]string{},
		Workdir: one.workdir(), User: user, StopSignal: one.stopSignal(), TerminationLog: container.TerminationMessagePath,
		Restart: restart(restartPolicy(b.pod, container)), Stdin: container.Stdin, StdinOnce: container.StdinOnce, TTY: container.TTY,
	}
	if first {
		config.Kind = agentv1.KindInit
		if IsSidecar(container) {
			config.Kind, config.AwaitsStart = agentv1.KindSidecar, container.StartupProbe != nil || container.Lifecycle != nil && container.Lifecycle.PostStart != nil
		} else if config.Restart == agentv1.RestartAlways {
			config.Restart = agentv1.RestartOnFailure
		}
	}
	one.secure(&config)
	config.MemoryBytes = container.Resources.Limits.Memory().Value()
	config.CPUMillis = container.Resources.Limits.Cpu().MilliValue()

	for name, value := range values {
		ref := value.GetSecret()
		if ref == nil {
			config.Env[name] = value.GetValue()
			continue
		}
		// The configuration can be read by all who may look at the machine, so a secret is not in it.
		file := path.Join(agentv1.ContainersDir, container.Name, "env", entryName("v", name))
		config.SecretEnv[name] = file
		one.files = append(one.files, &modelpb.SecretFile{Path: file, Secret: ref, Mode: proto.Uint32(0o400)})
	}
	slices.SortFunc(one.files, func(a, b *modelpb.SecretFile) int { return cmp.Compare(a.GetPath(), b.GetPath()) })
	one.config = config
	one.device = &modelpb.Device{Kind: &modelpb.Device_Block{Block: &modelpb.BlockDevice{
		Name: fmt.Sprintf("%s%d", BesideBlock, nth), Disk: from.Disk, MountAt: proto.String(agentv1.ContainerRoot(container.Name)),
	}}}
	return one, nil
}

// BesideBlock is how the names of the disks begin that containers besides the main one have.
const BesideBlock = "ctr"

func restart(policy corev1.RestartPolicy) string {
	switch policy {
	case corev1.RestartPolicyNever:
		return agentv1.RestartNever
	case corev1.RestartPolicyOnFailure:
		return agentv1.RestartOnFailure
	default:
		return agentv1.RestartAlways
	}
}
