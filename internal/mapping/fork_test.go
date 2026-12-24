package mapping

import (
	"encoding/json"
	"maps"
	"reflect"
	"strings"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/internal/state"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

func readyPoint(change func(*modelpb.Point)) *modelpb.Point {
	point := &modelpb.Point{
		Id: "pnt_1", Disks: []*modelpb.PointDisk{{Name: "boot", Disk: "dsk_frozen"}},
		Labels: map[string]string{state.LabelPod: "web-0", state.LabelInputsHash: "abc"},
		Shape: &modelpb.Shape{Devices: []*modelpb.Device{
			{Kind: &modelpb.Device_Block{Block: &modelpb.BlockDevice{Name: "boot", Disk: "dsk_source"}}},
			{Kind: &modelpb.Device_Net{Net: &modelpb.NetDevice{Name: "eth0", Network: "net_1", Address: proto.String("10.0.0.2")}}},
		}},
	}
	if change != nil {
		change(point)
	}
	return point
}

func podLabels(more map[string]string) map[string]string {
	labels := map[string]string{
		"vxlet.dev/cluster": "dev", "vxlet.dev/role": "pod", "vxlet.dev/pod-uid": podUID,
		"vxlet.dev/namespace": "shop", "vxlet.dev/pod": "web-1", "vxlet.dev/run": "r7",
	}
	maps.Copy(labels, more)
	return labels
}

func inRun(pod *corev1.Pod, _ *corev1.Container) { pod.Labels[state.LabelRun] = "r7" }

func TestForkDisk(t *testing.T) {
	pod := input(inRun).Pod
	got, err := ForkDisk("dev", pod, readyPoint(nil))
	if err != nil {
		t.Fatal(err)
	}
	if got.Disk != "dsk_frozen" || got.Described.GetName() != "root-aaaaaaaaaaaa" ||
		!reflect.DeepEqual(got.Described.Labels.Labels, podLabels(map[string]string{"vxlet.dev/point": "pnt_1"})) {
		t.Errorf("got %v", got)
	}
	if _, err := ForkDisk("dev", pod, readyPoint(func(p *modelpb.Point) { p.Disks[0].Name = "data" })); err == nil {
		t.Error("a point with no boot disk was taken")
	}
}

func TestForkRequest(t *testing.T) {
	in := input(inRun)
	in.InputsHash = "changed since"
	plan := mustPlan(t, in)
	if got := plan.request.Described.Labels.Labels; !reflect.DeepEqual(got, podLabels(map[string]string{"vxlet.dev/inputs-hash": "changed since"})) {
		t.Errorf("the labels of a cold start: %v", got)
	}
	got, err := plan.ForkRequest(readyPoint(nil))
	if err != nil {
		t.Fatal(err)
	}
	want := `{"start": {"point": {"point": "pnt_1", "disk": "dsk_root"}},
		"described": {"name": "p-aaaaaaaaaaaa", "labels": {"labels": {
			"vxlet.dev/cluster": "dev", "vxlet.dev/role": "pod", "vxlet.dev/pod-uid": "` + podUID + `", "vxlet.dev/namespace": "shop",
			"vxlet.dev/pod": "web-1", "vxlet.dev/run": "r7", "vxlet.dev/forked-from": "web-0", "vxlet.dev/point": "pnt_1", "vxlet.dev/inputs-hash": "abc"}}},
		"devices": [{"net": {"name": "eth0", "network": "net_1"}}]}`
	wanted := proto.CloneOf(got)
	proto.Reset(wanted)
	if err := protojson.Unmarshal([]byte(want), wanted); err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(got, wanted) {
		t.Errorf("got %v, want %v", got, wanted)
	}
	// The plan can still be used for a cold start.
	cold, err := plan.Request(nil)
	if err != nil {
		t.Fatal(err)
	}
	if cold.GetStart().GetOci() == nil || cold.Described.Labels.Labels[state.LabelForkedFrom] != "" {
		t.Errorf("the cold request became %v", cold)
	}
	if _, there := mustPlan(t, input(nil)).request.Described.Labels.Labels[state.LabelInputsHash]; there {
		t.Error("a pod that does not scale by fork has an inputs hash")
	}
}

func TestForkRequestRefuses(t *testing.T) {
	claim := func(pod *corev1.Pod, c *corev1.Container) {
		pod.Spec.Volumes = []corev1.Volume{{Name: "data", VolumeSource: corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data"}}}}
		c.VolumeMounts = []corev1.VolumeMount{{Name: "data", MountPath: "/data"}}
	}
	for _, c := range []struct {
		name  string
		pod   func(*corev1.Pod, *corev1.Container)
		point func(*modelpb.Point)
		text  string
	}{
		{"a pod with a disk of its own", claim, nil, "vol-data"},
		{"a point with another disk", nil, func(p *modelpb.Point) {
			p.Shape.Devices = append(p.Shape.Devices, &modelpb.Device{Kind: &modelpb.Device_Block{Block: &modelpb.BlockDevice{Name: "vol-cache"}}})
		}, "vol-cache"},
		{"a point that says no source", nil, func(p *modelpb.Point) { delete(p.Labels, state.LabelPod) }, "which pod"},
		{"labels that are too long", nil, func(p *modelpb.Point) { p.Labels[state.LabelPod] = strings.Repeat("x", 256) }, "longer"},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, err := mustPlan(t, input(c.pod)).ForkRequest(readyPoint(c.point))
			if err == nil || !strings.Contains(err.Error(), c.text) {
				t.Errorf("error %v, want one about %q", err, c.text)
			}
		})
	}
}

func TestForkServices(t *testing.T) {
	plan := mustPlan(t, input(nil))
	uses := func(service, config string) *clusterpb.Placed {
		return &clusterpb.Placed{Inside: &modelpb.Inside{Services: []*modelpb.UsesService{{Service: service, Config: &config}}}}
	}
	for _, c := range []struct {
		name    string
		machine *clusterpb.Placed
		want    uint64
	}{
		{"of a cold pod", uses("vxlet-agent", `{"generation": 1, "pod": {"uid": "source"}}`), 2},
		{"of a fork", uses("vxlet-agent", `{"generation": 5, "pod": {"uid": "source"}}`), 6},
		{"that the cluster does not show", &clusterpb.Placed{}, 2},
		{"that cannot be read", uses("vxlet-agent", `{`), 2},
		{"of another service", uses("other", `{"generation": 5}`), 2},
	} {
		t.Run(c.name, func(t *testing.T) {
			services, err := plan.ForkServices(c.machine)
			if err != nil || len(services) != 1 || services[0].GetService() != "vxlet-agent" {
				t.Fatalf("got %v, %v", services, err)
			}
			var got agentv1.Config
			if err := json.Unmarshal([]byte(services[0].GetConfig()), &got); err != nil {
				t.Fatal(err)
			}
			want := plan.Agent
			want.Generation = c.want
			if !reflect.DeepEqual(got, want) || got.Token != "dG9rZW4=" || got.Pod.Name != "web-1" {
				t.Errorf("got %+v, want %+v", got, want)
			}
			// A second time, with another token, as after a restart of the controller.
			in := input(nil)
			in.AgentToken = "another"
			again, err := mustPlan(t, in).ForkServices(&clusterpb.Placed{Inside: &modelpb.Inside{Services: services}})
			if err != nil || len(again) != 1 || !proto.Equal(again[0], services[0]) {
				t.Errorf("the second time %v, %v", again, err)
			}
		})
	}
}

func TestEnvironmentIsBound(t *testing.T) {
	plan := mustPlan(t, input(func(_ *corev1.Pod, c *corev1.Container) {
		c.Env = []corev1.EnvVar{{Name: "P", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
			LocalObjectReference: corev1.LocalObjectReference{Name: "db"}, Key: "PASSWORD"}}}}
	}))
	if _, err := plan.Environment(nil); err == nil {
		t.Error("a store that was not made was let through")
	}
	got, err := plan.Environment(map[string]string{secretStore: "sto_1"})
	if err != nil || got.Env["P"].GetSecret().GetStore() != "sto_1" {
		t.Errorf("got %v, %v", got, err)
	}
	request, err := plan.Request(map[string]string{secretStore: "sto_1"})
	if err != nil || !proto.Equal(request.GetStart().GetOci().GetInside().GetEnvironment(), got) {
		t.Errorf("the request has %v, %v", request, err)
	}
}

func TestEnvSources(t *testing.T) {
	from := func(name string) corev1.LocalObjectReference { return corev1.LocalObjectReference{Name: name} }
	in := input(func(pod *corev1.Pod, c *corev1.Container) {
		c.EnvFrom = []corev1.EnvFromSource{
			{ConfigMapRef: &corev1.ConfigMapEnvSource{LocalObjectReference: from("app")}},
			{SecretRef: &corev1.SecretEnvSource{LocalObjectReference: from("db")}},
			{SecretRef: &corev1.SecretEnvSource{LocalObjectReference: from("later"), Optional: ptr(true)}},
		}
		c.Env = []corev1.EnvVar{
			{Name: "PLAIN", Value: "x"},
			{Name: "URL", Value: "db://$(USER):$(PASSWORD)@$(PLAIN)"},
			{Name: "ONE", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: from("key"), Key: "k", Optional: ptr(true)}}},
			{Name: "TWO", ValueFrom: &corev1.EnvVarSource{ConfigMapKeyRef: &corev1.ConfigMapKeySelector{LocalObjectReference: from("flags"), Key: "f", Optional: ptr(true)}}},
			{Name: "NODE", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "spec.nodeName"}}},
		}
		pod.Spec.Volumes = []corev1.Volume{{Name: "ca", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: from("kube-root-ca.crt")}}}}
	})
	in.RootDisk, in.AgentToken, in.Image = "", "", nil
	in.Objects.ConfigMaps["app"].ResourceVersion = "11"
	in.Objects.Secrets["db"].ResourceVersion = "22"
	in.Objects.ConfigMaps["flags"] = &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{ResourceVersion: "33"}}
	got, err := Env(in)
	if err != nil {
		t.Fatal(err)
	}
	want := &EnvSources{
		Values:     map[string]string{"MODE": "fast", "app.yaml": "a: 1\n", "PLAIN": "x", "NODE": "virtax-amd64"},
		ConfigMaps: map[string]string{"app": "11", "flags": "33"},
		Secrets:    map[string]string{"db": "22", "later": "", "key": ""},
	}
	for name := range got.Values {
		if strings.HasPrefix(name, "KUBERNETES_") {
			delete(got.Values, name) // of the Service default/kubernetes, as TestServiceLinks has it
		}
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %+v, want %+v", got, want)
	}

	delete(in.Objects.Secrets, "db")
	_, err = Env(in)
	wantError(t, err, ReasonConfig, `secret "db" not found`, true)
	in = input(func(pod *corev1.Pod, _ *corev1.Container) { pod.Spec.Containers = nil })
	_, err = Env(in)
	wantError(t, err, ReasonUnsupported, "no containers", false)
}
