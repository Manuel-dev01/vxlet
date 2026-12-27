package mapping

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// machineOf is one that was made with a plan.
func machineOf(t *testing.T, plan *Plan) *clusterpb.Placed {
	t.Helper()
	text, err := json.Marshal(plan.Agent)
	if err != nil {
		t.Fatal(err)
	}
	return &clusterpb.Placed{Inside: &modelpb.Inside{Services: []*modelpb.UsesService{{Service: agentv1.ServiceName, Config: ptr(string(text))}}}}
}

func TestEphemeral(t *testing.T) {
	image := &modelpb.ImageSays{Command: []string{"sh"}, User: ptr("nobody")}
	of := func(change func(*corev1.Container)) *corev1.Pod {
		one := corev1.EphemeralContainer{EphemeralContainerCommon: corev1.EphemeralContainerCommon{Name: "debug", Image: "busybox", Stdin: true, TTY: true,
			Env: []corev1.EnvVar{{Name: "A", Value: "b"}}}}
		if change != nil {
			change((*corev1.Container)(&one.EphemeralContainerCommon))
		}
		return &corev1.Pod{Spec: corev1.PodSpec{EphemeralContainers: []corev1.EphemeralContainer{one}}}
	}
	has := func(mounts ...corev1.VolumeMount) func(*corev1.Container) {
		return func(k *corev1.Container) { k.VolumeMounts = mounts }
	}
	alone := func(p *corev1.Pod) { // the main container has both volumes, and no other is there
		p.Spec.InitContainers, p.Spec.Containers = nil, p.Spec.Containers[:1]
	}
	const all = agentv1.FilesDir + "/beside/app"
	for _, c := range []struct {
		name    string
		pod     func(*corev1.Pod)
		change  func(*corev1.Container)
		want    []agentv1.ConfigBind
		refused string
	}{
		{name: "plain"},
		{name: "volumes of several", change: has(corev1.VolumeMount{Name: "work", MountPath: "/w", SubPath: "x"}, corev1.VolumeMount{Name: "app", MountPath: "/a"}),
			want: []agentv1.ConfigBind{{Path: "/w", From: agentv1.VolumesDir + "/work", SubPath: "x"}, {Path: "/a", From: all, ReadOnly: true}}},
		{name: "a volume that is the main container's alone", pod: alone, change: has(corev1.VolumeMount{Name: "work", MountPath: "/w", ReadOnly: true}, corev1.VolumeMount{Name: "app", MountPath: "/a"}),
			want: []agentv1.ConfigBind{{Path: "/w", From: "/in", ReadOnly: true}, {Path: "/a", From: filesOf("/etc/app"), ReadOnly: true}}},
		{name: "a volume that no container has", pod: func(p *corev1.Pod) { alone(p); p.Spec.Containers[0].VolumeMounts = nil },
			change: has(corev1.VolumeMount{Name: "work", MountPath: "/w"}), refused: `"work" is not in the pod's machine`},
		{name: "a volume that is not the pod's", change: has(corev1.VolumeMount{Name: "none", MountPath: "/w"}), refused: "names no volume"},
		{name: "a secret", change: func(k *corev1.Container) {
			k.Env = []corev1.EnvVar{{Name: "PASSWORD", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "db"}, Key: "PASSWORD"}}}}
		}, refused: "a Secret: PASSWORD"},
	} {
		t.Run(c.name, func(t *testing.T) {
			in := several(c.pod)
			machine := machineOf(t, mustPlan(t, in))
			in.Pod.Spec.EphemeralContainers = of(c.change).Spec.EphemeralContainers
			in.Beside = map[string]Beside{"debug": {image, "debug"}}
			got, _, err := Ephemeral(in, Ephemerals(in.Pod)[0], machine)
			if c.refused != "" {
				if err == nil || !strings.Contains(err.Error(), c.refused) || strings.Contains(err.Error(), "hunter2") {
					t.Fatalf("%v, want %q", err, c.refused)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got.Env["A"] != "b" {
				t.Errorf("variables %v", got.Env)
			}
			got.Env = nil
			want := agentv1.ConfigContainer{Name: "debug", Kind: agentv1.KindEphemeral, Command: []string{"sh"}, Workdir: "/", User: "nobody",
				SecretEnv: map[string]string{}, Restart: agentv1.RestartNever, Binds: c.want, Stdin: true, TTY: true}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("got  %+v\nwant %+v", got, want)
			}
		})
	}
}
