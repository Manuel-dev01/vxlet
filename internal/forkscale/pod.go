package forkscale

import (
	"crypto/sha256"
	"fmt"
	"slices"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/Manuel-dev01/vxlet/internal/mapping"
)

// The annotations of a pod template that are about scaling by fork.
const (
	AnnotationScale  = "vxlet.dev/scale"  // "fork" asks for it
	AnnotationWarmup = "vxlet.dev/warmup" // a shell command to run in the first replica before its capture
)

// ReasonTemplateHash is for the pods of a ReplicaSet that no Deployment made. Its template can be changed
// in place, and nothing on a pod says which one it was made from, so a point could be of another.
const ReasonTemplateHash Reason = "NoTemplateHash"

// Wants says whether a pod asks to be started by fork: it belongs to a ReplicaSet and has the annotation.
// Whether it can be is for Next to say.
func Wants(pod *corev1.Pod) bool {
	_, ok := ownerOf(pod)
	return ok && pod.Annotations[AnnotationScale] == "fork"
}

// owner is a pod's ReplicaSet, as the pod names it.
type owner struct {
	uid             types.UID
	namespace, name string
	template        string // the pod-template-hash
}

// String is for the log.
func (rs owner) String() string { return rs.namespace + "/" + rs.name }

func ownerOf(pod *corev1.Pod) (owner, bool) {
	ref := metav1.GetControllerOf(pod)
	if ref == nil || ref.Kind != string(OwnerReplicaSet) || !strings.HasPrefix(ref.APIVersion, "apps/") {
		return owner{}, false
	}
	return owner{uid: ref.UID, namespace: pod.Namespace, name: ref.Name, template: pod.Labels[appsv1.DefaultDeploymentUniqueLabelKey]}, true
}

// whyUnsafe lists what keeps a pod from being forked. It goes by the pod and not by the ReplicaSet's template,
// since an admission webhook can have added to it.
func whyUnsafe(rs owner, pod *corev1.Pod) []Unsafe {
	found := ForkSafe(&corev1.PodTemplateSpec{ObjectMeta: pod.ObjectMeta, Spec: pod.Spec}, OwnerReplicaSet)
	if rs.template == "" {
		found = append(found, Unsafe{ReasonTemplateHash, "the ReplicaSet was not made by a Deployment, so nothing says which template a pod is of: use a Deployment"})
	}
	return found
}

// NowOf gives what a pod gets from outside its template. The digest is that of its image for the platform it
// runs on, and in needs neither a disk nor a token yet. Take it once for each try at a pod, and use it both for
// Next and for the machine that follows: a ConfigMap can change in between.
func NowOf(in mapping.Input, imageDigest, agentVersion string) (Now, error) {
	services := in.Objects.Services
	before := func(second int64) (Inputs, error) {
		then := in
		then.Objects.Services = slices.DeleteFunc(slices.Clone(services), func(s *corev1.Service) bool { return madeAt(s) > second })
		return inputsOf(then, imageDigest, agentVersion)
	}
	var newest int64
	for _, service := range services {
		if at := madeAt(service); at > newest && len(mapping.ServiceLinks(in.Pod, []*corev1.Service{service})) > 0 {
			newest = at
		}
	}
	inputs, err := inputsOf(in, imageDigest, agentVersion)
	if err != nil {
		return Now{}, err
	}
	return Now{Label: labelOf(inputs, newest), inputs: inputs, before: before}, nil
}

// madeAt is when the API server made a Service, as exactly as that says it.
func madeAt(service *corev1.Service) int64 { return max(0, service.CreationTimestamp.Unix()) }

func inputsOf(in mapping.Input, imageDigest, agentVersion string) (Inputs, error) {
	sources, err := mapping.Env(in)
	if err != nil {
		return Inputs{}, err
	}
	inputs := Inputs{ImageDigest: imageDigest, Env: sources.Values, Objects: map[ObjectRef]string{}, AgentVersion: agentVersion}
	for name, version := range sources.ConfigMaps {
		inputs.Objects[ObjectRef{"ConfigMap", name}] = version
	}
	for name, version := range sources.Secrets {
		inputs.Objects[ObjectRef{"Secret", name}] = version
	}
	configMap := func(name string) {
		ref := ObjectRef{"ConfigMap", name}
		inputs.Objects[ref] = ""
		if object := in.Objects.ConfigMaps[name]; object != nil {
			inputs.Objects[ref] = object.ResourceVersion
		}
	}
	secret := func(name string) {
		ref := ObjectRef{"Secret", name}
		inputs.Objects[ref] = ""
		if object := in.Objects.Secrets[name]; object != nil {
			inputs.Objects[ref] = object.ResourceVersion
		}
	}
	for _, volume := range in.Pod.Spec.Volumes {
		switch {
		case volume.Secret != nil:
			secret(volume.Secret.SecretName)
		case volume.ConfigMap != nil:
			configMap(volume.ConfigMap.Name)
		case volume.Projected != nil:
			for _, source := range volume.Projected.Sources {
				if source.Secret != nil {
					secret(source.Secret.Name)
				}
				if source.ConfigMap != nil {
					configMap(source.ConfigMap.Name)
				}
			}
		}
	}
	for file, text := range mapping.TrustBundles(in.Pod, in.Objects.TrustBundles) {
		inputs.Objects[ObjectRef{"ClusterTrustBundle", file}] = fmt.Sprintf("%x", sha256.Sum256(text))
	}
	return inputs, nil
}
