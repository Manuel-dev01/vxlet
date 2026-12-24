package mapping

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"net"
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// variable is an environment variable of the container. One that comes from a Secret keeps its
// value here only for $(VAR) references; the request carries the reference.
type variable struct {
	text string
	ref  *modelpb.SecretRef
}

func (v variable) secret() bool { return v.ref != nil }

// environment works out the container's variables, in the kubelet's order: service links, then
// envFrom, then env, where a later one replaces an earlier one of the same name.
//
// envFrom gives one reference for each key and does not use virtax's env_from: there a variable
// given outright always wins over the store's, so a service link would win over a Secret's key.
func (b *builder) environment() (map[string]*modelpb.EnvValue, error) {
	b.vars = map[string]variable{}
	for name, value := range ServiceLinks(b.pod, b.in.Objects.Services) {
		b.vars[name] = variable{text: value}
	}
	for _, from := range b.container.EnvFrom {
		if err := b.envFrom(from); err != nil {
			return nil, err
		}
	}
	for _, env := range b.container.Env {
		if err := b.env(env); err != nil {
			return nil, err
		}
	}
	values := make(map[string]*modelpb.EnvValue, len(b.vars))
	for name, v := range b.vars {
		if v.secret() {
			values[name] = &modelpb.EnvValue{EnvValue: &modelpb.EnvValue_Secret{Secret: v.ref}}
		} else {
			values[name] = &modelpb.EnvValue{EnvValue: &modelpb.EnvValue_Value{Value: v.text}}
		}
	}
	return values, nil
}

func (b *builder) envFrom(from corev1.EnvFromSource) error {
	switch {
	case from.ConfigMapRef != nil:
		configMap, err := b.configMap(from.ConfigMapRef.Name, from.ConfigMapRef.Optional)
		if err != nil {
			return err
		}
		if configMap == nil {
			b.skip(eventNoConfigMap, "the optional configmap %q was not found, and gives no variables", from.ConfigMapRef.Name)
			return nil
		}
		for key, value := range configMap.Data {
			b.vars[from.Prefix+key] = variable{text: value}
		}
	case from.SecretRef != nil:
		secret, err := b.secret(from.SecretRef.Name, from.SecretRef.Optional)
		if err != nil {
			return err
		}
		if secret == nil {
			b.skip(eventNoSecret, "the optional secret %q was not found, and gives no variables", from.SecretRef.Name)
			return nil
		}
		store := b.secretStore(secret)
		for key, value := range secret.Data {
			b.vars[from.Prefix+key] = variable{string(value), &modelpb.SecretRef{Store: store, Name: key}}
		}
	}
	return nil
}

func (b *builder) env(env corev1.EnvVar) error {
	source := env.ValueFrom
	switch {
	case source == nil:
		mentioned := false
		text := Expand(env.Value, func(name string) (string, bool) {
			v, there := b.vars[name]
			mentioned = mentioned || there && v.secret()
			return v.text, there
		})
		v := variable{text: text}
		if mentioned {
			// The value holds a secret now, so it is kept as one.
			v.ref = b.podEntry(entryName("env", env.Name), []byte(text))
		}
		b.vars[env.Name] = v
	case source.ConfigMapKeyRef != nil:
		ref := source.ConfigMapKeyRef
		configMap, err := b.configMap(ref.Name, ref.Optional)
		if err != nil {
			return err
		}
		if configMap == nil {
			b.skip(eventNoConfigMap, "the optional variable %s is left out: configmap %q not found", env.Name, ref.Name)
			return nil
		}
		value, there := configMap.Data[ref.Key]
		if !there {
			if isTrue(ref.Optional) {
				b.skip(eventNoConfigMapKey, "the optional variable %s is left out: configmap %q has no key %s", env.Name, ref.Name, ref.Key)
				return nil
			}
			return missing(mandatory+eventNoConfigMapKey, "couldn't find key %s in ConfigMap %s/%s", ref.Key, b.pod.Namespace, ref.Name)
		}
		b.vars[env.Name] = variable{text: value}
	case source.SecretKeyRef != nil:
		ref := source.SecretKeyRef
		secret, err := b.secret(ref.Name, ref.Optional)
		if err != nil {
			return err
		}
		if secret == nil {
			b.skip(eventNoSecret, "the optional variable %s is left out: secret %q not found", env.Name, ref.Name)
			return nil
		}
		value, there := secret.Data[ref.Key]
		if !there {
			if isTrue(ref.Optional) {
				b.skip(eventNoSecretKey, "the optional variable %s is left out: secret %q has no key %s", env.Name, ref.Name, ref.Key)
				return nil
			}
			return missing(mandatory+eventNoSecretKey, "couldn't find key %s in Secret %s/%s", ref.Key, b.pod.Namespace, ref.Name)
		}
		b.vars[env.Name] = variable{string(value), &modelpb.SecretRef{Store: b.secretStore(secret), Name: ref.Key}}
	case source.FieldRef != nil:
		if of := source.FieldRef.FieldPath; b.in.PodIP == "" && (of == "status.podIP" || of == "status.podIPs") {
			b.vars[env.Name] = variable{text: agentv1.PodIPHere}
			return nil
		}
		value, err := b.field(source.FieldRef.FieldPath)
		if err != nil {
			return err
		}
		b.vars[env.Name] = variable{text: value}
	case source.ResourceFieldRef != nil:
		value, err := b.resourceField(source.ResourceFieldRef)
		if err != nil {
			return err
		}
		b.vars[env.Name] = variable{text: value}
	default:
		return unsupported("variable %s takes its value from a source that is not supported", env.Name)
	}
	return nil
}

func (b *builder) skip(event, format string, args ...any) {
	b.plan.Skipped = append(b.plan.Skipped, Skipped{optional + event, fmt.Sprintf(format, args...)})
}

// configMap finds a ConfigMap. An optional one that is not there is nil without an error.
func (b *builder) configMap(name string, optional *bool) (*corev1.ConfigMap, error) {
	if configMap := b.in.Objects.ConfigMaps[name]; configMap != nil {
		return configMap, nil
	}
	if isTrue(optional) {
		return nil, nil
	}
	return nil, missing(mandatory+eventNoConfigMap, "configmap %q not found", name)
}

func (b *builder) secret(name string, optional *bool) (*corev1.Secret, error) {
	if secret := b.in.Objects.Secrets[name]; secret != nil {
		return secret, nil
	}
	if isTrue(optional) {
		return nil, nil
	}
	return nil, missing(mandatory+eventNoSecret, "secret %q not found", name)
}

func isTrue(b *bool) bool { return b != nil && *b }

// field is the value of a downward API field.
func (b *builder) field(path string) (string, error) {
	pod := b.pod
	if name, key, ok := subscript(path); ok {
		switch name {
		case "metadata.labels":
			return pod.Labels[key], nil
		case "metadata.annotations":
			return pod.Annotations[key], nil
		}
	}
	switch path {
	case "metadata.name":
		return pod.Name, nil
	case "metadata.namespace":
		return pod.Namespace, nil
	case "metadata.uid":
		return string(pod.UID), nil
	case "metadata.labels":
		return formatMap(pod.Labels), nil
	case "metadata.annotations":
		return formatMap(pod.Annotations), nil
	case "spec.nodeName":
		return b.in.Cluster.NodeName, nil
	case "spec.serviceAccountName":
		return pod.Spec.ServiceAccountName, nil
	case "status.hostIP", "status.hostIPs":
		return b.in.Cluster.HostIP, nil
	case "status.podIP", "status.podIPs":
		if b.in.PodIP == "" {
			return "", unsupported("%s is not known before the machine is made", path)
		}
		return b.in.PodIP, nil
	}
	return "", unsupported("the field %s is not supported", path)
}

// subscript reads metadata.labels['key'].
func subscript(path string) (name, key string, ok bool) {
	name, rest, ok := strings.Cut(path, "['")
	if !ok {
		return "", "", false
	}
	key, ok = strings.CutSuffix(rest, "']")
	return name, key, ok
}

// formatMap writes labels or annotations as the kubelet does: a line for each, by key.
func formatMap(m map[string]string) string {
	lines := make([]string, 0, len(m))
	for _, key := range slices.Sorted(maps.Keys(m)) {
		lines = append(lines, fmt.Sprintf("%s=%q", key, m[key]))
	}
	return strings.Join(lines, "\n")
}

// resourceField is the value of a resourceFieldRef. A limit the container does not give is what
// its machine has, where the kubelet says what the node has.
func (b *builder) resourceField(ref *corev1.ResourceFieldSelector) (string, error) {
	container := b.container
	if ref.ContainerName != "" && ref.ContainerName != container.Name {
		of := func(c *corev1.Container) bool { return c.Name == ref.ContainerName }
		all := append(Besides(b.pod), &b.pod.Spec.Containers[0])
		i := slices.IndexFunc(all, of)
		if i < 0 {
			return "", badConfig("container %s not found", ref.ContainerName)
		}
		container = all[i]
	}
	list, name, _ := strings.Cut(ref.Resource, ".")
	given := container.Resources.Requests
	if list == "limits" {
		given = container.Resources.Limits
	} else if list != "requests" {
		return "", unsupported("the resource %s is not supported", ref.Resource)
	}
	quantity, there := given[corev1.ResourceName(name)]
	if !there && list == "limits" {
		switch corev1.ResourceName(name) {
		case corev1.ResourceCPU:
			quantity = *resource.NewQuantity(int64(b.size.GetCpus()), resource.DecimalSI)
		case corev1.ResourceMemory:
			quantity = *resource.NewQuantity(int64(b.size.GetMemory()), resource.BinarySI)
		}
	}
	divisor := ref.Divisor
	if divisor.IsZero() {
		divisor = resource.MustParse("1")
	}
	switch corev1.ResourceName(name) {
	case corev1.ResourceCPU:
		return ceilDivide(quantity.MilliValue(), divisor.MilliValue()), nil
	case corev1.ResourceMemory:
		return ceilDivide(quantity.Value(), divisor.Value()), nil
	}
	return "", unsupported("the resource %s is not supported", ref.Resource)
}

func ceilDivide(value, divisor int64) string {
	quotient := value / divisor
	if value%divisor != 0 {
		quotient++
	}
	return strconv.FormatInt(quotient, 10)
}

// ServiceLinks are the variables that tell a container of Services: those of its own namespace
// unless enableServiceLinks is false, and always those of default/kubernetes.
func ServiceLinks(pod *corev1.Pod, services []*corev1.Service) map[string]string {
	links := map[string]string{}
	all := pod.Spec.EnableServiceLinks == nil || *pod.Spec.EnableServiceLinks
	add := func(service *corev1.Service) {
		ip := service.Spec.ClusterIP
		if ip == "" || ip == corev1.ClusterIPNone || len(service.Spec.Ports) == 0 {
			return
		}
		prefix := variableName(service.Name)
		links[prefix+"_SERVICE_HOST"] = ip
		links[prefix+"_SERVICE_PORT"] = strconv.Itoa(int(service.Spec.Ports[0].Port))
		for i, port := range service.Spec.Ports {
			number := strconv.Itoa(int(port.Port))
			if port.Name != "" {
				links[prefix+"_SERVICE_PORT_"+variableName(port.Name)] = number
			}
			protocol := string(port.Protocol)
			if protocol == "" {
				protocol = string(corev1.ProtocolTCP)
			}
			url := strings.ToLower(protocol) + "://" + net.JoinHostPort(ip, number)
			if i == 0 {
				links[prefix+"_PORT"] = url
			}
			one := prefix + "_PORT_" + number + "_" + strings.ToUpper(protocol)
			links[one] = url
			links[one+"_PROTO"] = strings.ToLower(protocol)
			links[one+"_PORT"] = number
			links[one+"_ADDR"] = ip
		}
	}
	// default/kubernetes comes first, so that a Service of that name in the pod's own namespace
	// replaces it.
	for _, service := range services {
		if service.Namespace == corev1.NamespaceDefault && service.Name == "kubernetes" {
			add(service)
		}
	}
	for _, service := range services {
		if all && service.Namespace == pod.Namespace {
			add(service)
		}
	}
	return links
}

func variableName(name string) string {
	return strings.ToUpper(strings.ReplaceAll(name, "-", "_"))
}

// entryName names an entry of the pod's own store. A part with characters a Kubernetes key may not
// have is written as a hash.
func entryName(kind, name string) string {
	for _, c := range name {
		if (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (c < '0' || c > '9') && c != '-' && c != '_' && c != '.' {
			sum := sha256.Sum256([]byte(name))
			return kind + "." + hex.EncodeToString(sum[:])[:20]
		}
	}
	return kind + "." + name
}
