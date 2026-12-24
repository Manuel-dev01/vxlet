package provider

import (
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func fromSecret(optional bool) func(*corev1.Pod) {
	return func(pod *corev1.Pod) {
		pod.Spec.Containers[0].Env = []corev1.EnvVar{{Name: "PASSWORD", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
			LocalObjectReference: corev1.LocalObjectReference{Name: "db"}, Key: "password", Optional: &optional,
		}}}}
	}
}

// A pod that names a Secret that is not there waits for it, and an event says so once, however often vxlet looks.
func TestMissingSecret(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	pod := podOf("web", fromSecret(false))
	r.create(pod)
	r.happened("Warning MandatorySecretNotFound")
	r.until("it waits", func() bool { return waits(r.status(pod)) == "CreateContainerConfigError" })
	for range 5 {
		r.Wake()
	}
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: pod.Namespace, Name: "db", UID: "5ec2e700-0000-4000-8000-000000000001"}, Data: map[string][]byte{"password": []byte("x")}}
	_ = r.secrets.Add(secret)
	r.Wake()
	r.ready(pod)
	for len(r.events.Events) > 0 {
		if got := <-r.events.Events; strings.Contains(got, "MandatorySecret") {
			t.Errorf("it is told again: %s", got)
		}
	}
}

// One that can do without starts, and an event says what it lacks.
func TestMissingOptionalSecret(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	pod := podOf("web", fromSecret(true))
	r.create(pod)
	r.happened("Warning OptionalSecretNotFound")
	r.ready(pod)
}

// virtax refuses to set a store to nothing.
func TestAConfigMapThatIsEmptied(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	config := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "app", UID: "c0c0c0c0-0000-4000-8000-000000000001"}, Data: map[string]string{"a": "1"}}
	_ = r.configMaps.Add(config)
	pod := podOf("web", func(p *corev1.Pod) {
		p.Spec.Volumes = append(p.Spec.Volumes, corev1.Volume{Name: "app", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
			LocalObjectReference: corev1.LocalObjectReference{Name: "app"}, Optional: proto.Bool(true)}}})
		p.Spec.Containers[0].VolumeMounts = append(p.Spec.Containers[0].VolumeMounts, corev1.VolumeMount{Name: "app", MountPath: "/app"})
	})
	r.create(pod)
	r.ready(pod)
	empty := config.DeepCopy()
	empty.Data = nil
	_ = r.configMaps.Update(empty)
	for range 2 { // the second time there is nothing left to remove
		if err := r.ConfigMapChanged(t.Context(), empty); err != nil {
			t.Fatal(err)
		}
		if err := r.adopt(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
}
