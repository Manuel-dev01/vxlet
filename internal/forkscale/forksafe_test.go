package forkscale

import (
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
)

func fromField(name, path string) corev1.EnvVar {
	return corev1.EnvVar{Name: name, ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: path}}}
}

func fileOf(path, field string) corev1.DownwardAPIVolumeFile {
	return corev1.DownwardAPIVolumeFile{Path: path, FieldRef: &corev1.ObjectFieldSelector{FieldPath: field}}
}

func volume(name string, source corev1.VolumeSource) corev1.Volume {
	return corev1.Volume{Name: name, VolumeSource: source}
}

func TestForkSafe(t *testing.T) {
	type spec = corev1.PodSpec
	addVolume := func(v corev1.Volume) func(*spec) { return func(s *spec) { s.Volumes = append(s.Volumes, v) } }
	addEnv := func(env ...corev1.EnvVar) func(*spec) {
		return func(s *spec) { s.Containers[0].Env = append(s.Containers[0].Env, env...) }
	}
	for _, c := range []struct {
		name   string
		owner  OwnerKind // a ReplicaSet when empty; "none" for no owner
		change func(*spec)
		want   []Reason
		says   []string
	}{
		{name: "clean"},
		{name: "restartPolicy not given", change: func(s *spec) { s.RestartPolicy = "" }},
		{
			name: "what a fork may have",
			change: func(s *spec) {
				s.Containers[0].Env = []corev1.EnvVar{
					fromField("NAMESPACE", "metadata.namespace"),
					fromField("NODE", "spec.nodeName"),
					fromField("HOST_IP", "status.hostIP"),
					fromField("APP", "metadata.labels['app']"),
					{Name: "CPUS", ValueFrom: &corev1.EnvVarSource{ResourceFieldRef: &corev1.ResourceFieldSelector{Resource: "limits.cpu"}}},
					{Name: "PASSWORD", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{Key: "password"}}},
					{Name: "URL", Value: "http://$(NAMESPACE)/$(POD_NAME)"},
				}
				s.Containers[0].Args = []string{"$(NAMESPACE)", "$(UNKNOWN)"}
				s.Containers[0].VolumeMounts = []corev1.VolumeMount{{Name: "cache", MountPath: "/cache", SubPathExpr: "$(NAMESPACE)"}}
				s.Volumes = []corev1.Volume{
					volume("cache", corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}),
					volume("config", corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{}}),
					volume("secret", corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{}}),
					volume("labels", corev1.VolumeSource{DownwardAPI: &corev1.DownwardAPIVolumeSource{Items: []corev1.DownwardAPIVolumeFile{
						fileOf("labels", "metadata.labels"),
						{Path: "cpu", ResourceFieldRef: &corev1.ResourceFieldSelector{Resource: "limits.cpu"}},
					}}}),
					// The volume every pod is given.
					volume("kube-api-access", corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{Sources: []corev1.VolumeProjection{
						{ServiceAccountToken: &corev1.ServiceAccountTokenProjection{Path: "token"}},
						{ConfigMap: &corev1.ConfigMapProjection{}},
						{DownwardAPI: &corev1.DownwardAPIProjection{Items: []corev1.DownwardAPIVolumeFile{fileOf("namespace", "metadata.namespace")}}},
					}}}),
				}
			},
		},

		{name: "env metadata.name", change: addEnv(fromField("POD_NAME", "metadata.name")), want: []Reason{ReasonEnv}, says: []string{"POD_NAME", "metadata.name", "container app"}},
		{name: "env metadata.uid", change: addEnv(fromField("ID", "metadata.uid")), want: []Reason{ReasonEnv}},
		{name: "env status.podIP", change: addEnv(fromField("IP", "status.podIP")), want: []Reason{ReasonEnv}},
		{name: "env status.podIPs", change: addEnv(fromField("IPS", "status.podIPs")), want: []Reason{ReasonEnv}},
		{
			name:   "a variable made from one, and one made from that",
			change: addEnv(fromField("POD_NAME", "metadata.name"), corev1.EnvVar{Name: "NODE_ID", Value: "n-$(POD_NAME)"}, corev1.EnvVar{Name: "URL", Value: "http://$(NODE_ID)"}),
			want:   []Reason{ReasonEnv, ReasonEnv, ReasonEnv},
			says:   []string{"NODE_ID", "$(POD_NAME)", "URL", "$(NODE_ID)"},
		},
		{
			name:   "named before it is set, and escaped",
			change: addEnv(corev1.EnvVar{Name: "EARLY", Value: "$(POD_NAME)"}, fromField("POD_NAME", "metadata.name"), corev1.EnvVar{Name: "ESCAPED", Value: "$$(POD_NAME)"}),
			want:   []Reason{ReasonEnv},
		},
		{
			name: "in the command, the arguments and a subPathExpr",
			change: func(s *spec) {
				c := &s.Containers[0]
				c.Env = []corev1.EnvVar{fromField("POD_NAME", "metadata.name")}
				c.Command = []string{"run", "--id=$(POD_NAME)"}
				// The first text must not swallow the second.
				c.Args = []string{"$(", "--log=/log/$(POD_NAME)"}
				c.VolumeMounts = []corev1.VolumeMount{{Name: "log", MountPath: "/log", SubPathExpr: "$(POD_NAME)"}, {Name: "log", MountPath: "/all", SubPath: "$(POD_NAME)"}}
				s.Volumes = []corev1.Volume{volume("log", corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}})}
			},
			want: []Reason{ReasonEnv, ReasonCommand, ReasonCommand, ReasonSubPath},
			says: []string{"the command of", "the args of", "/log"},
		},
		{
			name: "a name given again without the identity",
			change: func(s *spec) {
				s.Containers[0].Env = []corev1.EnvVar{fromField("POD_NAME", "metadata.name"), {Name: "POD_NAME", Value: "fixed"}}
				s.Containers[0].Args = []string{"$(POD_NAME)"}
			},
			want: []Reason{ReasonEnv},
		},

		{
			name:   "downwardAPI volume with the name",
			change: addVolume(volume("info", corev1.VolumeSource{DownwardAPI: &corev1.DownwardAPIVolumeSource{Items: []corev1.DownwardAPIVolumeFile{fileOf("name", "metadata.name"), fileOf("labels", "metadata.labels")}}})),
			want:   []Reason{ReasonDownwardFile},
			says:   []string{"file name of volume info", "metadata.name"},
		},
		{
			name:   "downwardAPI volume with the uid",
			change: addVolume(volume("info", corev1.VolumeSource{DownwardAPI: &corev1.DownwardAPIVolumeSource{Items: []corev1.DownwardAPIVolumeFile{fileOf("uid", "metadata.uid")}}})),
			want:   []Reason{ReasonDownwardFile},
		},
		{
			name: "projected downwardAPI with the name",
			change: addVolume(volume("all", corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{Sources: []corev1.VolumeProjection{
				{ServiceAccountToken: &corev1.ServiceAccountTokenProjection{Path: "token"}},
				{DownwardAPI: &corev1.DownwardAPIProjection{Items: []corev1.DownwardAPIVolumeFile{fileOf("name", "metadata.name")}}},
			}}})),
			want: []Reason{ReasonDownwardFile},
		},
		{
			name:   "claim",
			change: addVolume(volume("data", corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "db"}})),
			want:   []Reason{ReasonClaim}, says: []string{"PersistentVolumeClaim db"},
		},
		{
			name:   "ephemeral volume",
			change: addVolume(volume("scratch", corev1.VolumeSource{Ephemeral: &corev1.EphemeralVolumeSource{}})),
			want:   []Reason{ReasonEphemeral}, says: []string{"scratch"},
		},
		{
			name:   "image volume",
			change: addVolume(volume("model", corev1.VolumeSource{Image: &corev1.ImageVolumeSource{Reference: "files:1"}})),
			want:   []Reason{ReasonImageVolume}, says: []string{"model", "files:1"},
		},
		{
			name:   "hostPath",
			change: addVolume(volume("host", corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: "/"}})),
			want:   []Reason{ReasonHostPath},
		},

		{name: "StatefulSet", owner: OwnerStatefulSet, want: []Reason{ReasonOwner}, says: []string{"StatefulSet"}},
		{name: "Job", owner: OwnerJob, want: []Reason{ReasonOwner}},
		{name: "DaemonSet", owner: OwnerDaemonSet, want: []Reason{ReasonOwner}},
		{name: "a kind not known here", owner: "Rollout", want: []Reason{ReasonOwner}, says: []string{"Rollout"}},
		{name: "bare pod", owner: "none", want: []Reason{ReasonOwner}, says: []string{"no owner"}},
		{
			name:   "two containers",
			change: func(s *spec) { s.Containers = append(s.Containers, corev1.Container{Name: "sidecar"}) },
			want:   []Reason{ReasonContainers}, says: []string{"2 containers"},
		},
		{name: "no container", change: func(s *spec) { s.Containers = nil }, want: []Reason{ReasonContainers}},
		{
			name:   "init container",
			change: func(s *spec) { s.InitContainers = []corev1.Container{{Name: "migrate"}} },
			want:   []Reason{ReasonInitContainers}, says: []string{"migrate"},
		},
		{name: "OnFailure", change: func(s *spec) { s.RestartPolicy = corev1.RestartPolicyOnFailure }, want: []Reason{ReasonRestartPolicy}},
		{name: "Never", change: func(s *spec) { s.RestartPolicy = corev1.RestartPolicyNever }, want: []Reason{ReasonRestartPolicy}},
		{
			name:   "a container's own policy",
			change: func(s *spec) { s.Containers[0].RestartPolicy = new(corev1.ContainerRestartPolicy("Never")) },
			want:   []Reason{ReasonRestartPolicy},
		},
		{
			name:  "everything at once",
			owner: OwnerStatefulSet,
			change: func(s *spec) {
				s.RestartPolicy = corev1.RestartPolicyNever
				s.InitContainers = []corev1.Container{{Name: "init", Env: []corev1.EnvVar{fromField("ID", "metadata.uid")}}}
				s.Containers = append(s.Containers, corev1.Container{Name: "second", Env: []corev1.EnvVar{fromField("NAME", "metadata.name")}})
				s.Volumes = []corev1.Volume{
					volume("data", corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "db"}}),
					volume("host", corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: "/"}}),
				}
			},
			want: []Reason{ReasonOwner, ReasonContainers, ReasonInitContainers, ReasonRestartPolicy, ReasonEnv, ReasonEnv, ReasonClaim, ReasonHostPath},
			says: []string{"container init", "container second"},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			template := &corev1.PodTemplateSpec{Spec: spec{
				RestartPolicy: corev1.RestartPolicyAlways,
				Containers:    []corev1.Container{{Name: "app", Image: "app:1"}},
			}}
			if c.change != nil {
				c.change(&template.Spec)
			}
			owner := c.owner
			switch owner {
			case "":
				owner = OwnerReplicaSet
			case "none":
				owner = OwnerNone
			}
			var got []Reason
			var messages []string
			for _, u := range ForkSafe(template, owner) {
				got = append(got, u.Reason)
				messages = append(messages, u.Message)
			}
			all := strings.Join(messages, "\n")
			if !slices.Equal(got, c.want) {
				t.Errorf("reasons %v, want %v\n%s", got, c.want, all)
			}
			for _, words := range c.says {
				if !strings.Contains(all, words) {
					t.Errorf("no message says %q:\n%s", words, all)
				}
			}
		})
	}
	if len(ForkSafe(nil, OwnerReplicaSet)) == 0 {
		t.Error("no template at all is safe to fork")
	}
}
