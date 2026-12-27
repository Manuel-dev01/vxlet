package provider

import (
	"context"
	"io"
	"os"

	"github.com/virtual-kubelet/virtual-kubelet/errdefs"
	"github.com/virtual-kubelet/virtual-kubelet/node/api"
	"k8s.io/apimachinery/pkg/types"

	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"

	"github.com/Manuel-dev01/vxlet/internal/inside"
	"github.com/Manuel-dev01/vxlet/internal/mapping"
	"github.com/Manuel-dev01/vxlet/internal/state"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
)

// container is the machine that a container of a pod runs in, or ran in last. An empty name is the pod's only
// container.
func (p *Provider) container(ctx context.Context, namespace, name, container string) (*clusterpb.Placed, error) {
	id, err := p.Machine(namespace, name)
	if err != nil {
		return nil, err
	}
	w := p.find(types.NamespacedName{Namespace: namespace, Name: name})
	if w == nil {
		return nil, errdefs.NotFoundf("pod %s/%s is not here", namespace, name)
	}
	if container != "" && containerNamed(w.pod(), container) == nil {
		return nil, errdefs.NotFoundf("the pod %s/%s has no container %q", namespace, name, container)
	}
	machine, err := p.Virtax.Machine.Get(ctx, &machinepb.GetRequest{Machine: id})
	if client.Is(err, "no-such-machine") {
		return nil, errdefs.NotFoundf("the machine of the pod %s/%s is gone", namespace, name)
	}
	if err != nil {
		return nil, err
	}
	return w.roused(ctx, machine) // sleep.go
}

// running is container for what needs one that runs.
func (p *Provider) running(ctx context.Context, namespace, name, container string) (*clusterpb.Placed, error) {
	machine, err := p.container(ctx, namespace, name, container)
	if err != nil {
		return nil, err
	}
	// A paused machine is for virtax to refuse, and so is one that is hibernated and not for scale-to-zero.
	if machine.GetPhase() == modelpb.Phase_PHASE_STOPPED {
		return nil, errdefs.InvalidInputf("the container of the pod %s/%s does not run", namespace, name)
	}
	return machine, nil
}

// GetContainerLogs is kubectl logs.
func (p *Provider) GetContainerLogs(
	ctx context.Context, namespace, podName, containerName string, opts api.ContainerLogOpts,
) (_ io.ReadCloser, err error) {
	opts = inside.WithTail(ctx, opts)
	end := p.use(namespace, podName) // sleep.go
	defer func() {
		if err != nil {
			end()
		}
	}()
	machine, err := p.container(ctx, namespace, podName, containerName)
	if err != nil {
		return nil, err
	}
	beside := p.besideName(namespace, podName, containerName)
	if w := p.find(types.NamespacedName{Namespace: namespace, Name: podName}); opts.Previous && beside == "" && w != nil {
		log, err := p.previousLog(ctx, w.pod(), machine, opts)
		return inUse{log, end}, err
	}
	// Once the log is kept it is complete, and the machine may be about to stop.
	kept := p.logPath(types.UID(machine.GetLabels()[state.LabelPodUID]), beside)
	if _, err := os.Stat(kept); err == nil || machine.GetPhase() == modelpb.Phase_PHASE_STOPPED {
		log, err := inside.KeptLog(kept, opts)
		return inUse{log, end}, err
	}
	log, err := p.streams.Of(beside).Logs(ctx, machine.GetId(), opts)
	return inUse{log, end}, err
}

// RunInContainer is kubectl exec. The command runs as the user and in the directory of the container's own.
// An exit code comes back as the bare error that the kubelet's API looks for.
func (p *Provider) RunInContainer(
	ctx context.Context, namespace, podName, containerName string, cmd []string, attach api.AttachIO,
) error {
	defer p.use(namespace, podName)() // sleep.go
	machine, err := p.running(ctx, namespace, podName, containerName)
	if err != nil {
		return err
	}
	options := execOptions(machine)
	if beside := p.besideName(namespace, podName, containerName); beside != "" {
		options = inside.In(beside)
	}
	return p.streams.Exec(ctx, machine.GetId(), cmd, attach, options)
}

// AttachToContainer is kubectl attach. A container with an input or a terminal of its own has them from the agent, and of
// any other the log is followed.
func (p *Provider) AttachToContainer(
	ctx context.Context, namespace, podName, containerName string, attach api.AttachIO,
) error {
	defer p.use(namespace, podName)() // sleep.go
	machine, err := p.running(ctx, namespace, podName, containerName)
	if err != nil {
		return err
	}
	if containerName == "" {
		if w := p.find(types.NamespacedName{Namespace: namespace, Name: podName}); w != nil {
			containerName = w.pod().Spec.Containers[0].Name
		}
	}
	if mapping.AttachesBy(machine, containerName) {
		return p.streams.Attach(ctx, machine.GetId(), containerName, attach)
	}
	return p.streams.Of(p.besideName(namespace, podName, containerName)).Watch(ctx, machine.GetId(), attach)
}

// PortForward is one connection of kubectl port-forward.
func (p *Provider) PortForward(ctx context.Context, namespace, pod string, port int32, stream io.ReadWriteCloser) error {
	defer p.use(namespace, pod)() // sleep.go
	machine, err := p.running(ctx, namespace, pod, "")
	if err != nil {
		return err
	}
	return p.streams.PortForward(ctx, machine.GetId(), port, stream)
}
