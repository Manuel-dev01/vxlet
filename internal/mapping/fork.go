package mapping

import (
	"encoding/json"
	"fmt"

	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/internal/state"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// A pod that starts from a ready-point has a plan like any other, made with New, and takes these steps
// with it:
//
//	copy, err := mapping.ForkDisk(cluster, pod, point)  // its root disk, for Input.RootDisk
//	request, err := plan.ForkRequest(point)             // Machine.Create
//	services, err := plan.ForkServices(machine)         // Inside.Services, once it runs
//	environment, err := plan.Environment(ids)           // Inside.Environment
//
// Until the last two are done, the machine has its source's token, name and files.

// BootBlock is virtax's name for the disk a machine starts from.
const BootBlock = "boot"

// ForkDisk is the request for the root disk of a pod that starts from a point: a copy of the point's
// frozen boot disk, which goes with the point's memory. The label tells it from a copy of the image, which
// has the same name and is no disk for a fork.
func ForkDisk(cluster string, pod *corev1.Pod, point *modelpb.Point) (*diskpb.CopyRequest, error) {
	for _, disk := range point.GetDisks() {
		if disk.GetName() != BootBlock {
			continue
		}
		labels := state.ForPod(cluster, state.RolePod, state.Pod{
			UID: string(pod.UID), Namespace: pod.Namespace, Name: pod.Name, Run: pod.Labels[state.LabelRun],
		}).With(state.LabelPoint, point.GetId())
		return &diskpb.CopyRequest{Disk: disk.GetDisk(), Described: &modelpb.Described{
			Name:   proto.String(state.RootName(string(pod.UID))),
			Labels: &modelpb.Labels{Labels: labels},
		}}, nil
	}
	return nil, fmt.Errorf("the point %s has no boot disk", point.GetId())
}

// ForkRequest is the request that starts the pod's machine from a point. Input.RootDisk is then a copy of
// the point's boot disk. The size, the command, the variables and the services are the point's, and virtax
// takes none here.
func (p *Plan) ForkRequest(point *modelpb.Point) (*machinepb.CreateRequest, error) {
	source := point.GetLabels()[state.LabelPod]
	if source == "" {
		// Without it the machine would pass for one that started cold, and be captured.
		return nil, fmt.Errorf("the point %s does not say which pod it was captured from", point.GetId())
	}
	// virtax matches the devices by name and refuses the machine otherwise. It is said here in words that
	// name the volume.
	for _, device := range p.request.GetDevices() {
		if block := device.GetBlock(); block != nil {
			return nil, unsupported("the disk %s is the pod's own, and a pod that has one is not forked", block.GetName())
		}
	}
	for _, device := range point.GetShape().GetDevices() {
		if block := device.GetBlock(); block != nil && block.GetName() != BootBlock {
			return nil, fmt.Errorf("the point %s has the disk %s, and the pod has none for it", point.GetId(), block.GetName())
		}
	}
	labels := state.Labels(p.request.GetDescribed().GetLabels().GetLabels()).
		With(state.LabelForkedFrom, source).
		With(state.LabelPoint, point.GetId()).
		With(state.LabelInputsHash, point.GetLabels()[state.LabelInputsHash]) // what its memory was made with
	if depth := point.GetLabels()[state.LabelDepth]; depth != "" {
		labels = labels.With(state.LabelDepth, depth)
	}
	if image := point.GetLabels()[state.LabelImage]; image != "" {
		labels = labels.With(state.LabelImage, image)
	}
	if err := labels.Validate(); err != nil {
		return nil, badConfig("the machine's labels: %v", err)
	}
	request := proto.CloneOf(p.request)
	request.Described.Labels.Labels = labels
	request.Start = &modelpb.Start{From: &modelpb.Start_Point{Point: &modelpb.FromPoint{
		Point: point.GetId(), Disk: p.request.GetStart().GetOci().GetDisk(),
	}}}
	return request, nil
}

// ForkServices gives a fork's agent the configuration of its own pod: a new token, and the generation after
// its source's. machine is the fork as the cluster shows it, which has its source's configuration until this
// one is set. A machine that has its pod's already keeps it, so the step can be taken twice.
func (p *Plan) ForkServices(machine *clusterpb.Placed) ([]*modelpb.UsesService, error) {
	has, ok := AgentConfig(machine)
	if ok && has.Pod.UID == p.Agent.Pod.UID {
		return proto.CloneOf(machine.GetInside()).GetServices(), nil
	}
	config := p.Agent
	config.Generation = max(has.Generation, 1) + 1 // only pods started cold are captured, and they have 1
	text, err := json.Marshal(config)
	if err != nil {
		return nil, fmt.Errorf("the agent's config: %w", err)
	}
	return []*modelpb.UsesService{{Service: agentv1.ServiceName, Config: proto.String(string(text))}}, nil
}

// AgentConfig is what the agent of a machine is configured with, and false when the machine has none that
// can be read.
func AgentConfig(machine *clusterpb.Placed) (agentv1.Config, bool) {
	for _, service := range machine.GetInside().GetServices() {
		if service.GetService() != agentv1.ServiceName {
			continue
		}
		var config agentv1.Config
		if json.Unmarshal([]byte(service.GetConfig()), &config) != nil {
			return agentv1.Config{}, false
		}
		return config, true
	}
	return agentv1.Config{}, false
}
