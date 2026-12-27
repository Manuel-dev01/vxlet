package main

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/selection"
	"k8s.io/apimachinery/pkg/util/rand"

	"github.com/Manuel-dev01/vxlet/internal/state"
)

const (
	// nodePrefix begins the names of vxlet's nodes: virtax-amd64 and virtax-arm64.
	nodePrefix = "virtax-"
	// annotationOnFork is the command that the agent runs in a fork once it is a pod of its own. It is the one
	// annotation of vxlet's that is meant for a fork.
	annotationOnFork = "vxlet.dev/on-fork"
	// tokenVolume begins the name of the volume with the service-account token that the API server gives a pod.
	tokenVolume = "kube-api-access-"
	// maxHostname is how much of a pod's name its hostname has. The names made here are no longer, so that the
	// random part, which tells two forks apart, is not cut off.
	maxHostname = 63
)

// forkable says why a pod cannot be forked, if it cannot.
func forkable(pod *corev1.Pod) error {
	if err := runsHere(pod); err != nil {
		return err
	}
	for _, container := range pod.Status.ContainerStatuses {
		if container.State.Running == nil { // such as CrashLoopBackOff, in which the pod still counts as Running
			return fmt.Errorf("the container %s of pod/%s does not run now%s, so there is no memory to start from", container.Name, pod.Name, because(container.State))
		}
	}
	for _, volume := range pod.Spec.Volumes {
		// Every volume of vxlet's is a disk that one machine can have. A copy of it would be another claim, which
		// is not for this command to make, and without it the memory would not fit the files.
		switch {
		case volume.PersistentVolumeClaim != nil:
			return fmt.Errorf("pod/%s has the volume %s, the PersistentVolumeClaim %s: its disk cannot be in two machines, so the pod cannot be forked",
				pod.Name, volume.Name, volume.PersistentVolumeClaim.ClaimName)
		case volume.Ephemeral != nil:
			return fmt.Errorf("pod/%s has the ephemeral volume %s: a fork would get an empty one and expect the files of this one, so the pod cannot be forked",
				pod.Name, volume.Name)
		case volume.Image != nil:
			return fmt.Errorf("pod/%s has the image volume %s: its machine has a disk more for it, which does not go with the memory, so the pod cannot be forked",
				pod.Name, volume.Name)
		}
	}
	return nil
}

// runsHere says why a pod has no running machine of vxlet's, if it has none.
func runsHere(pod *corev1.Pod) error {
	switch {
	case pod.DeletionTimestamp != nil:
		return fmt.Errorf("pod/%s is being deleted", pod.Name)
	case pod.Spec.NodeName != "" && !strings.HasPrefix(pod.Spec.NodeName, nodePrefix):
		return fmt.Errorf("pod/%s is on the node %s, which is not vxlet's: only a pod on a node %s<arch> is a machine", pod.Name, pod.Spec.NodeName, nodePrefix)
	case pod.Spec.NodeName == "" || pod.Status.Phase != corev1.PodRunning:
		phase := pod.Status.Phase
		if phase == "" {
			phase = corev1.PodPending
		}
		return fmt.Errorf("pod/%s is %s, and has to be Running", pod.Name, phase)
	}
	return nil
}

func because(state corev1.ContainerState) string {
	switch {
	case state.Waiting != nil && state.Waiting.Reason != "":
		return " (" + state.Waiting.Reason + ")"
	case state.Terminated != nil && state.Terminated.Reason != "":
		return " (" + state.Terminated.Reason + ")"
	}
	return ""
}

// forkName is the name of a fork that was given none.
func forkName(source string) string {
	end := "-fork-" + rand.String(5)
	if most := maxHostname - len(end); len(source) > most {
		source = strings.TrimRight(source[:most], "-.")
	}
	return source + end
}

// forkOf makes the new Pod: the source's spec, on its node, without what is the source's alone. What the metadata has
// is listed here and not taken over, so an owner, by which a controller would count or delete the fork, and a
// finalizer, such as a Job's, that nobody would take off again, are not in it.
func forkOf(source *corev1.Pod, name string, labels map[string]string) *corev1.Pod {
	spec := *source.Spec.DeepCopy()

	// The fork is another host. The name of a StatefulSet's pod is what its peers find it by.
	spec.Hostname, spec.Subdomain, spec.HostnameOverride = "", "", nil
	// A new pod must not have these: kubectl debug adds them to one that runs.
	spec.EphemeralContainers = nil
	// The API server works these out from the classes that the spec names, and refuses a value that is not the one it
	// would give. A class can have changed since.
	spec.Priority, spec.PreemptionPolicy, spec.Overhead = nil, nil, nil
	// These have controllers act on the pod: as one of a group that is placed as a whole, and before an eviction.
	spec.SchedulingGroup, spec.EvictionResponders = nil, nil

	// The API server adds the token's volume to every pod, and would find its place taken.
	token := func(name string) bool {
		return strings.HasPrefix(name, tokenVolume) && slices.ContainsFunc(source.Spec.Volumes, func(v corev1.Volume) bool {
			return v.Name == name && v.Projected != nil
		})
	}
	spec.Volumes = slices.DeleteFunc(spec.Volumes, func(v corev1.Volume) bool { return token(v.Name) })
	for _, containers := range [][]corev1.Container{spec.InitContainers, spec.Containers} {
		for i := range containers {
			containers[i].VolumeMounts = slices.DeleteFunc(containers[i].VolumeMounts, func(m corev1.VolumeMount) bool { return token(m.Name) })
		}
	}

	annotations := map[string]string{}
	for key, value := range source.Annotations {
		switch {
		case key == annotationOnFork:
		case strings.HasPrefix(key, "vxlet.dev/"): // how the source scales, idles, moves and was made
			continue
		case key == corev1.LastAppliedConfigAnnotation: // no file describes the fork
			continue
		case strings.HasPrefix(key, "batch.kubernetes.io/"): // which part of its Job the source does
			continue
		}
		annotations[key] = value
	}
	annotations[state.AnnotationForkOf] = source.Name

	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: source.Namespace, Name: name, Labels: labels, Annotations: annotations},
		Spec:       spec,
	}
}

// selector is how an object of the namespace picks its pods.
type selector struct {
	kind, name string
	labels.Selector
}

func (s selector) String() string {
	if s.Empty() {
		return s.kind + "/" + s.name + " selects every pod of the namespace"
	}
	return fmt.Sprintf("%s/%s selects the pods with %q", s.kind, s.name, s.Selector)
}

// kindBudget is the one kind here that takes a pod in without harm to the pod.
const kindBudget = "poddisruptionbudget"

// bookkeeping says whether a label is one that the controllers of Kubernetes put on the pods they make. Their
// selectors name most of them, but a controller can be gone, or keep its pods by something that is not looked at here.
func bookkeeping(key string) bool {
	switch key {
	case "pod-template-hash", "pod-template-generation", "controller-revision-hash", "job-name", "controller-uid":
		return true
	}
	domain, _, _ := strings.Cut(key, "/")
	return domain == "apps.kubernetes.io" || domain == "batch.kubernetes.io" || domain == "statefulset.kubernetes.io"
}

// forkLabels are the source's labels without those that anything picks pods by:
//
//   - a Service, so that no traffic reaches the fork. Every label that one of them names goes, not only one per Service:
//     the fork then stays out as well when a selector gets shorter;
//   - a ReplicaSet, StatefulSet, DaemonSet, Job or ReplicationController, which adopts a pod without an owner that it
//     selects, and may delete it as one too many;
//   - a PodDisruptionBudget, which would count the fork as a healthy replica and let a real one go.
//
// NetworkPolicies are not looked at: vxlet has none, so they do not hold for the source either.
//
// A selector can also ask for a label not to be there, and then the fork may match however few it has. The error names
// what would take it in. A budget is only noted: it does nothing to the fork.
func forkLabels(source map[string]string, all []selector) (kept map[string]string, notes []string, err error) {
	kept = maps.Clone(source)
	maps.DeleteFunc(kept, func(key, _ string) bool { return bookkeeping(key) })
	for _, one := range all {
		requirements, _ := one.Requirements()
		for _, r := range requirements {
			switch r.Operator() {
			case selection.NotIn, selection.NotEquals, selection.DoesNotExist: // without the label it would match
			default:
				delete(kept, r.Key())
			}
		}
	}
	for _, one := range all {
		if !one.Matches(labels.Set(kept)) {
			continue
		}
		if one.kind != kindBudget {
			return nil, nil, fmt.Errorf("%s: it would take a fork for one of its own, whatever labels the fork has. Have it select by a label that must be there", one)
		}
		notes = append(notes, fmt.Sprintf("note: %s, and counts the fork among them", one))
	}
	return kept, notes, nil
}
