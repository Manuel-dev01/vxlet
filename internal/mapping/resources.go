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
	// MemoryStep is what the memory of a machine that runs changes by, from what it has.
	MemoryStep = 128 * mib
)

// Worker is the size of the largest worker. The zero value says that it is not known.
type Worker struct {
	CPUs   uint32
	Memory uint64
}

// Resources is the size of a pod's machine: the limits of its containers when there are, or else what they request, in
// whole processors and whole MiB.
//
// A limit can be larger than any worker, as some charts have it, and no worker would take such a machine. For
// memory it then says no more than no limit does. For processors it means all that the worker has.
func Resources(pod *corev1.Pod, largest Worker) *modelpb.Size {
	cpus := uint32(1)
	if cpu := amount(pod, corev1.ResourceCPU); cpu != nil {
		cpus = max(1, uint32(cpu.Value())) // Value rounds up
		if largest.CPUs > 0 {
			cpus = max(min(cpus, largest.CPUs), uint32(asked(pod, corev1.ResourceCPU)))
		}
	}
	// A container that says nothing of memory needs some beside those that do.
	silent := uint64(0)
	if pod.Spec.Resources == nil {
		for _, container := range lasting(pod) {
			if given(container, corev1.ResourceMemory) == nil {
				silent += MinMemory
			}
		}
	}
	memory := uint64(DefaultMemory)
	if quantity := amount(pod, corev1.ResourceMemory); quantity != nil {
		memory = max(MinMemory, wholeMiB(quantity.Value())+silent)
		if silent > 0 {
			memory = max(memory, DefaultMemory)
		}
		if largest.Memory > 0 && memory > largest.Memory {
			memory = max(MinMemory, wholeMiB(asked(pod, corev1.ResourceMemory)))
			if asked(pod, corev1.ResourceMemory) == 0 {
				memory = DefaultMemory
			}
		}
	}
	most := &modelpb.MostGiven{Cpus: proto.Uint32(cpus), Memory: proto.Uint64(memory)}
	for _, policy := range pod.Spec.Containers[0].ResizePolicy {
		switch policy.ResourceName {
		case corev1.ResourceCPU:
			most.Cpus = proto.Uint32(2 * cpus)
		case corev1.ResourceMemory:
			most.Memory = proto.Uint64(memory + MemorySteps(memory))
		}
	}
	return &modelpb.Size{Cpus: cpus, Memory: memory, Most: most}
}

// MemorySteps is this much memory or a little more, in whole steps.
func MemorySteps(bytes uint64) uint64 { return (bytes + MemoryStep - 1) / MemoryStep * MemoryStep }

func wholeMiB(bytes int64) uint64 { return (uint64(bytes) + mib - 1) / mib * mib }

// lasting are the containers that run at the same time: all but the init containers that end.
func lasting(pod *corev1.Pod) []*corev1.Container {
	var all []*corev1.Container
	for i := range pod.Spec.InitContainers {
		if IsSidecar(&pod.Spec.InitContainers[i]) {
			all = append(all, &pod.Spec.InitContainers[i])
		}
	}
	for i := range pod.Spec.Containers {
		all = append(all, &pod.Spec.Containers[i])
	}
	return all
}

// together is what the containers of a pod need of what of gives for each: all those that run at the same time, or an
// init container and the sidecars before it when that is more. It is nil when none says anything.
func together(pod *corev1.Pod, of func(*corev1.Container) *resource.Quantity) *resource.Quantity {
	var sum *resource.Quantity
	add := func(more *resource.Quantity) {
		if more != nil && sum == nil {
			sum = &resource.Quantity{Format: more.Format}
		}
		if more != nil {
			sum.Add(*more)
		}
	}
	var most *resource.Quantity
	for i := range pod.Spec.InitContainers {
		container := &pod.Spec.InitContainers[i]
		if IsSidecar(container) {
			add(of(container))
			continue
		}
		if own := of(container); own != nil {
			if sum != nil {
				own.Add(*sum)
			}
			if most == nil || own.Cmp(*most) > 0 {
				most = own
			}
		}
	}
	for i := range pod.Spec.Containers {
		add(of(&pod.Spec.Containers[i]))
	}
	if sum == nil || most != nil && most.Cmp(*sum) > 0 {
		return most
	}
	return sum
}

func in(list corev1.ResourceList, name corev1.ResourceName) *resource.Quantity {
	if quantity, there := list[name]; there && !quantity.IsZero() {
		quantity = quantity.DeepCopy()
		return &quantity
	}
	return nil
}

// given is a container's limit, or else its request.
func given(container *corev1.Container, name corev1.ResourceName) *resource.Quantity {
	if limit := in(container.Resources.Limits, name); limit != nil {
		return limit
	}
	return in(container.Resources.Requests, name)
}

// asked is what the pod requests by itself, or 0. Kubernetes gives a pod that has a limit alone a request of the
// same size, which says nothing.
func asked(pod *corev1.Pod, name corev1.ResourceName) int64 {
	of := func(r *corev1.ResourceRequirements) *resource.Quantity {
		request, there := r.Requests[name]
		if limit, limited := r.Limits[name]; !there || limited && request.Cmp(limit) == 0 {
			return nil
		}
		return in(r.Requests, name)
	}
	own := together(pod, func(container *corev1.Container) *resource.Quantity { return of(&container.Resources) })
	if own == nil && pod.Spec.Resources != nil {
		own = of(pod.Spec.Resources)
	}
	if own == nil {
		return 0
	}
	return own.Value()
}

// amount is the containers' limits, when each that lasts has one, the pod's own limit, the containers' limits or else
// requests, or the pod's own request, whichever is there first; nil when none is.
func amount(pod *corev1.Pod, name corev1.ResourceName) *resource.Quantity {
	var whole corev1.ResourceRequirements
	if pod.Spec.Resources != nil {
		whole = *pod.Spec.Resources
	}
	limited := true
	for _, container := range lasting(pod) {
		limited = limited && in(container.Resources.Limits, name) != nil
	}
	either := func(container *corev1.Container) *resource.Quantity { return given(container, name) }
	if limited {
		return together(pod, either)
	}
	if limit := in(whole.Limits, name); limit != nil {
		return limit
	}
	if sum := together(pod, either); sum != nil {
		return sum
	}
	return in(whole.Requests, name)
}
