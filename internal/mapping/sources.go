package mapping

// EnvSources say where the variables of a pod's container come from. Two pods for which they are the same,
// and whose image is the same, start with the same variables.
type EnvSources struct {
	// Values are the variables whose values are no secret. One that comes from a Secret, or was made from one
	// that does, is not here.
	Values map[string]string
	// ConfigMaps and Secrets are the resourceVersions of the objects that env and envFrom name, by the
	// object's name. An optional one that is not there has an empty version. Those that only a volume names are
	// not here.
	ConfigMaps, Secrets map[string]string
}

// Env works out where the variables of a pod come from. It takes nothing of the Input that is made for one
// pod, such as its disk.
func Env(in Input) (*EnvSources, error) {
	if err := Supported(in.Pod); err != nil {
		return nil, err
	}
	b := &builder{
		in: in, pod: in.Pod, container: &in.Pod.Spec.Containers[0], image: in.Image, size: Resources(in.Pod, in.Largest),
		stores: map[string]*Store{}, plan: &Plan{},
	}
	if _, err := b.environment(); err != nil {
		return nil, err
	}
	sources := &EnvSources{Values: map[string]string{}, ConfigMaps: map[string]string{}, Secrets: map[string]string{}}
	for name, v := range b.vars {
		if !v.secret() {
			sources.Values[name] = v.text
		}
	}
	configMap := func(name string) {
		sources.ConfigMaps[name] = ""
		if object := in.Objects.ConfigMaps[name]; object != nil {
			sources.ConfigMaps[name] = object.ResourceVersion
		}
	}
	secret := func(name string) {
		sources.Secrets[name] = ""
		if object := in.Objects.Secrets[name]; object != nil {
			sources.Secrets[name] = object.ResourceVersion
		}
	}
	for _, from := range b.container.EnvFrom {
		if from.ConfigMapRef != nil {
			configMap(from.ConfigMapRef.Name)
		}
		if from.SecretRef != nil {
			secret(from.SecretRef.Name)
		}
	}
	for _, env := range b.container.Env {
		if env.ValueFrom == nil {
			continue
		}
		if ref := env.ValueFrom.ConfigMapKeyRef; ref != nil {
			configMap(ref.Name)
		}
		if ref := env.ValueFrom.SecretKeyRef; ref != nil {
			secret(ref.Name)
		}
	}
	return sources, nil
}
