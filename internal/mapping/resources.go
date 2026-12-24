package mapping

import (
	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

const (
	mib = 1 << 20
	// MinMemory is room for the guest's kernel, init and the agent. S1 measures the real floor.
	MinMemory = 256 * mib
	// DefaultMemory is for a container that says nothing of memory.
	DefaultMemory = 1024 * mib
)

// Resources is the size of a pod's machine: the limit when there is one, or else the request, in
// whole processors and whole MiB.
//
// workerMemory is that of the largest worker, or 0 when that is not known. A limit may be larger than the node, and
// then the node's memory is the limit. No worker would take a machine of that size. A request stays as it is.
func Resources(pod *corev1.Pod, workerMemory uint64) *modelpb.Size {
	container := &pod.Spec.Containers[0]
	cpus := uint32(1)
	if cpu := amount(pod, corev1.ResourceCPU); cpu != nil {
		cpus = max(1, uint32(cpu.Value())) // Value rounds up
	}
	memory := uint64(DefaultMemory)
	if quantity := amount(pod, corev1.ResourceMemory); quantity != nil {
		memory = max(MinMemory, (uint64(quantity.Value())+mib-1)/mib*mib)
		if memory > workerMemory && workerMemory > 0 {
			memory = max(MinMemory, workerMemory/mib*mib, requested(pod, *quantity))
		}
	}
	most := &modelpb.MostGiven{Cpus: proto.Uint32(cpus), Memory: proto.Uint64(memory)}
	for _, policy := range container.ResizePolicy {
		switch policy.ResourceName {
		case corev1.ResourceCPU:
			most.Cpus = proto.Uint32(2 * cpus)
		case corev1.ResourceMemory:
			most.Memory = proto.Uint64(2 * memory)
			if workerMemory > 0 {
				most.Memory = proto.Uint64(max(memory, min(2*memory, workerMemory/mib*mib)))
			}
		}
	}
	return &modelpb.Size{Cpus: cpus, Memory: memory, Most: most}
}

// requested is the memory that the pod asks for, in whole MiB. A request that equals the limit says nothing:
// Kubernetes gives it to every pod that has a limit alone.
func requested(pod *corev1.Pod, limit resource.Quantity) uint64 {
	quantity, there := pod.Spec.Containers[0].Resources.Requests[corev1.ResourceMemory]
	if !there && pod.Spec.Resources != nil {
		quantity = pod.Spec.Resources.Requests[corev1.ResourceMemory]
	}
	if quantity.Cmp(limit) == 0 && len(pod.Spec.Containers[0].Resources.Limits)+len(limitsOf(pod)) > 0 {
		return 0
	}
	return (uint64(quantity.Value()) + mib - 1) / mib * mib
}

func limitsOf(pod *corev1.Pod) corev1.ResourceList {
	if pod.Spec.Resources == nil {
		return nil
	}
	return pod.Spec.Resources.Limits
}

// amount is the container's limit, the pod's own limit, the container's request or the pod's own
// request, whichever is there first; nil when none is.
func amount(pod *corev1.Pod, name corev1.ResourceName) *resource.Quantity {
	container := &pod.Spec.Containers[0]
	var whole corev1.ResourceRequirements
	if pod.Spec.Resources != nil {
		whole = *pod.Spec.Resources
	}
	for _, list := range []corev1.ResourceList{
		container.Resources.Limits, whole.Limits, container.Resources.Requests, whole.Requests,
	} {
		if quantity, there := list[name]; there && !quantity.IsZero() {
			return &quantity
		}
	}
	return nil
}
