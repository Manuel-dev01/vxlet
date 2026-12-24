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

// Worker is the size of the largest worker. The zero value says that it is not known.
type Worker struct {
	CPUs   uint32
	Memory uint64
}

// Resources is the size of a pod's machine: the limit when there is one, or else the request, in
// whole processors and whole MiB.
//
// A limit can be larger than any worker, as some charts have it, and no worker would take such a machine. For
// memory it then says no more than no limit does. For processors it means all that the worker has.
func Resources(pod *corev1.Pod, largest Worker) *modelpb.Size {
	container := &pod.Spec.Containers[0]
	cpus := uint32(1)
	if cpu := amount(pod, corev1.ResourceCPU); cpu != nil {
		cpus = max(1, uint32(cpu.Value())) // Value rounds up
		if largest.CPUs > 0 {
			cpus = max(min(cpus, largest.CPUs), uint32(asked(pod, corev1.ResourceCPU)))
		}
	}
	memory := uint64(DefaultMemory)
	if quantity := amount(pod, corev1.ResourceMemory); quantity != nil {
		memory = max(MinMemory, wholeMiB(quantity.Value()))
		if largest.Memory > 0 && memory > largest.Memory {
			memory = max(MinMemory, wholeMiB(asked(pod, corev1.ResourceMemory)))
			if asked(pod, corev1.ResourceMemory) == 0 {
				memory = DefaultMemory
			}
		}
	}
	most := &modelpb.MostGiven{Cpus: proto.Uint32(cpus), Memory: proto.Uint64(memory)}
	for _, policy := range container.ResizePolicy {
		switch policy.ResourceName {
		case corev1.ResourceCPU:
			most.Cpus = proto.Uint32(2 * cpus)
		case corev1.ResourceMemory:
			most.Memory = proto.Uint64(2 * memory)
		}
	}
	return &modelpb.Size{Cpus: cpus, Memory: memory, Most: most}
}

func wholeMiB(bytes int64) uint64 { return (uint64(bytes) + mib - 1) / mib * mib }

// asked is what the pod requests by itself, or 0. Kubernetes gives a pod that has a limit alone a request of the
// same size, which says nothing.
func asked(pod *corev1.Pod, name corev1.ResourceName) int64 {
	of := func(r *corev1.ResourceRequirements) int64 {
		request, there := r.Requests[name]
		if limit, limited := r.Limits[name]; !there || limited && request.Cmp(limit) == 0 {
			return 0
		}
		return request.Value()
	}
	if own := of(&pod.Spec.Containers[0].Resources); own != 0 || pod.Spec.Resources == nil {
		return own
	}
	return of(pod.Spec.Resources)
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
