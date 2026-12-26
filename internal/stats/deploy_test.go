package stats

import (
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/yaml"

	"github.com/Manuel-dev01/vxlet/internal/mapping"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

const accountPath = "/var/run/secrets/kubernetes.io/serviceaccount"

// manifest reads the one object of a kind out of deploy/metrics-server.yaml.
func manifest(t *testing.T, kind string, into any) {
	t.Helper()
	text, err := os.ReadFile("../../deploy/metrics-server.yaml")
	if err != nil {
		t.Fatal(err)
	}
	for part := range strings.SplitSeq(string(text), "\n---\n") {
		var is metav1.TypeMeta
		if err := yaml.Unmarshal([]byte(part), &is); err != nil {
			t.Fatalf("%v in\n%s", err, part)
		}
		if is.Kind != kind {
			continue
		}
		if err := yaml.UnmarshalStrict([]byte(part), into); err != nil {
			t.Fatalf("%s: %v", kind, err)
		}
		return
	}
	t.Fatalf("there is no %s", kind)
}

// metricsServerPod is the pod of the Deployment, with what the API server adds to it.
func metricsServerPod(t *testing.T) *corev1.Pod {
	t.Helper()
	var deployment appsv1.Deployment
	manifest(t, "Deployment", &deployment)
	pod := &corev1.Pod{ObjectMeta: deployment.Spec.Template.ObjectMeta, Spec: deployment.Spec.Template.Spec}
	pod.Namespace, pod.Name, pod.UID = deployment.Namespace, "metrics-server-1", "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
	pod.Spec.Volumes = append(pod.Spec.Volumes, corev1.Volume{Name: "kube-api-access", VolumeSource: corev1.VolumeSource{
		Projected: &corev1.ProjectedVolumeSource{Sources: []corev1.VolumeProjection{
			{ServiceAccountToken: &corev1.ServiceAccountTokenProjection{Path: "token"}},
			{ConfigMap: &corev1.ConfigMapProjection{
				LocalObjectReference: corev1.LocalObjectReference{Name: "kube-root-ca.crt"},
				Items:                []corev1.KeyToPath{{Key: "ca.crt", Path: "ca.crt"}},
			}},
		}},
	}})
	container := &pod.Spec.Containers[0]
	container.VolumeMounts = append(container.VolumeMounts, corev1.VolumeMount{
		Name: "kube-api-access", MountPath: accountPath, ReadOnly: true,
	})
	return pod
}

func TestMetricsServerRunsOnVxlet(t *testing.T) {
	pod := metricsServerPod(t)
	plan, err := mapping.New(mapping.Input{
		Pod: pod, RootDisk: "dsk_root", Image: &modelpb.ImageSays{Command: []string{"/metrics-server"}},
		Objects: mapping.Objects{ConfigMaps: map[string]*corev1.ConfigMap{"kube-root-ca.crt": {
			ObjectMeta: metav1.ObjectMeta{Name: "kube-root-ca.crt", Namespace: pod.Namespace, UID: "cacacaca"},
			Data:       map[string]string{"ca.crt": "CERT"},
		}}},
		Cluster: mapping.Cluster{Name: "test", NetworkID: "net_1", Domain: "cluster.local", DNS: "10.43.0.10"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Warnings) > 0 {
		t.Errorf("vxlet does not do all of it: %q", plan.Warnings)
	}
	stores := map[string]string{}
	for _, store := range plan.Stores {
		stores[store.Name] = "sto_" + store.Name
	}
	request, err := plan.Request(stores)
	if err != nil {
		t.Fatal(err)
	}
	inside := request.GetStart().GetOci().GetInside()
	if got := inside.GetRun(); got.GetUser() != "1000" ||
		!slices.Equal(got.GetArgs(), append([]string{"exec", "--cwd=/", "--", "/metrics-server"}, pod.Spec.Containers[0].Args...)) {
		t.Errorf("it runs %v", got)
	}
	ca := option(t, pod, "kubelet-certificate-authority")
	for _, bind := range plan.Agent.Binds {
		if rest, is := strings.CutPrefix(ca, bind.Path+"/"); is {
			ca = bind.From + "/" + rest
		}
	}
	if !slices.ContainsFunc(inside.GetEnvironment().GetFiles(), func(file *modelpb.SecretFile) bool { return file.GetPath() == ca }) {
		t.Error("the CA it checks the kubelet with is not in the pod")
	}
	if got := request.GetStart().GetOci().GetSize().GetMemory(); got != 512*mib {
		t.Errorf("its machine has %d bytes of memory", got)
	}
	if image := pod.Spec.Containers[0].Image; !strings.HasPrefix(image, "registry.k8s.io/metrics-server/metrics-server:v") {
		t.Errorf("the image %s is not pinned to a release", image)
	}
}

func option(t *testing.T, pod *corev1.Pod, name string) string {
	t.Helper()
	for _, arg := range pod.Spec.Containers[0].Args {
		if value, ok := strings.CutPrefix(arg, "--"+name+"="); ok {
			return value
		}
	}
	t.Fatalf("there is no --%s", name)
	return ""
}

// metrics-server checks its options when it starts, and ends if they do not go together.
func TestMetricsServerOptions(t *testing.T) {
	pod := metricsServerPod(t)
	span := func(name string) time.Duration {
		d, err := time.ParseDuration(option(t, pod, name))
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	resolution, timeout := span("metric-resolution"), span("kubelet-request-timeout")
	if resolution < 10*time.Second || timeout > resolution*9/10 {
		t.Errorf("metrics-server refuses a resolution of %v with a timeout of %v", resolution, timeout)
	}
	if roundTimeout >= timeout {
		t.Errorf("a round may take %v, and metrics-server waits %v for it", roundTimeout, timeout)
	}
	if keep >= resolution {
		t.Errorf("answers are kept for %v, so a scrape every %v can find nothing new", keep, resolution)
	}

	var service corev1.Service
	manifest(t, "Service", &service)
	var deployment appsv1.Deployment
	manifest(t, "Deployment", &deployment)
	for key, value := range service.Spec.Selector {
		if pod.Labels[key] != value || deployment.Spec.Selector.MatchLabels[key] != value {
			t.Errorf("the Service or the Deployment does not select the pod by %s=%s", key, value)
		}
	}
	if port := pod.Spec.Containers[0].Ports[0]; service.Spec.Ports[0].TargetPort.StrVal != port.Name ||
		option(t, pod, "secure-port") != "10250" || port.ContainerPort != 10250 {
		t.Errorf("the Service leads to %v, and the pod serves %v", service.Spec.Ports[0].TargetPort, port)
	}
}
