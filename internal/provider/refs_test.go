package provider

import (
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	secretpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/secret"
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

// The files of a volume with the pod's labels and annotations follow them, also when they changed while no
// controller ran. The other files of the pod's own store stay as they are.
func TestLabelsAndAnnotationsInFiles(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	file := func(name, of string) corev1.DownwardAPIVolumeFile {
		return corev1.DownwardAPIVolumeFile{Path: name, FieldRef: &corev1.ObjectFieldSelector{FieldPath: of}}
	}
	pod := podOf("web", func(p *corev1.Pod) {
		p.Labels = map[string]string{"tier": "one"}
		p.Spec.Volumes = []corev1.Volume{
			{Name: "about", VolumeSource: corev1.VolumeSource{DownwardAPI: &corev1.DownwardAPIVolumeSource{
				Items: []corev1.DownwardAPIVolumeFile{file("labels", "metadata.labels"), file("name", "metadata.name")}}}},
			{Name: "all", VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{Sources: []corev1.VolumeProjection{
				{DownwardAPI: &corev1.DownwardAPIProjection{Items: []corev1.DownwardAPIVolumeFile{file("note", "metadata.annotations['note']")}}}}}}},
		}
		p.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{Name: "about", MountPath: "/about"}, {Name: "all", MountPath: "/all"}}
	})
	r.create(pod)
	r.ready(pod)
	has := func(values ...string) func() bool {
		return func() bool {
			stores, _ := r.api.Secret.ListStores(t.Context(), &secretpb.ListStoresRequest{})
			if len(stores.GetStores()) != 1 {
				return false
			}
			var got []string
			for _, name := range stores.GetStores()[0].GetSecrets() {
				value, _ := r.cluster.SecretValue(stores.GetStores()[0].GetId(), name)
				got = append(got, string(value))
			}
			slices.Sort(got)
			slices.Sort(values)
			return slices.Equal(got, values)
		}
	}
	// The API server has the change as well, or the next status that it takes would bring the pod back as it was.
	change := func(pod *corev1.Pod) {
		t.Helper()
		if _, err := r.kube.CoreV1().Pods(pod.Namespace).Update(t.Context(), pod, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		_ = r.pods.Update(pod)
	}
	r.until("the files are as at first", has("", `tier="one"`, "web"))

	changed := pod.DeepCopy()
	changed.Labels["tier"], changed.Annotations = "two", map[string]string{"note": "new"}
	changed.Generation = 7
	change(changed)
	if err := r.UpdatePod(t.Context(), changed); err != nil {
		t.Fatal(err)
	}
	r.until("the files follow", has("new", `tier="two"`, "web"))
	r.until("the status is of the pod as it is now", func() bool { return r.status(pod).ObservedGeneration == 7 })

	r.stopNow()
	changed = changed.DeepCopy()
	changed.Labels["tier"] = "three"
	change(changed)
	r.restart()
	r.until("the change is made up for", has("new", `tier="three"`, "web"))
}
