package provider

import (
	"strings"
	"testing"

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
