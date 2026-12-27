package mapping

import (
	"reflect"
	"testing"

	corev1 "k8s.io/api/core/v1"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
)

func ofImage(name, reference string) corev1.Volume {
	return corev1.Volume{Name: name, VolumeSource: corev1.VolumeSource{Image: &corev1.ImageVolumeSource{Reference: reference, PullPolicy: corev1.PullAlways}}}
}

// withImages has the disks of a pod's image volumes, as the provider makes them.
func withImages(in Input) Input {
	beside := map[string]Beside{}
	for name, one := range in.Beside {
		beside[name] = one
	}
	for _, volume := range ImageVolumes(in.Pod) {
		beside[volume.Name] = Beside{Disk: "of " + volume.Image}
	}
	in.Beside = beside
	return in
}

func TestImageVolumes(t *testing.T) {
	const at = agentv1.VolumesDir
	all := func(path, volume, sub string) agentv1.ConfigBind {
		return agentv1.ConfigBind{Path: path, From: at + "/" + volume, SubPath: sub, Disk: true, Image: true, ReadOnly: true}
	}
	for _, c := range []struct {
		name    string
		volumes []corev1.Volume
		mounts  []corev1.VolumeMount
		binds   []agentv1.ConfigBind
		dirs    []agentv1.ConfigEmptyDir
		disks   map[string]string // the place to the disk's name and what it is
	}{
		{"whole", []corev1.Volume{ofImage("v", "files:1")}, []corev1.VolumeMount{{Name: "v", MountPath: "/volume/"}},
			[]agentv1.ConfigBind{all("/volume", "v", "")}, nil, map[string]string{at + "/v": "img0 of files:1"}},
		{"parts, one by an expression", []corev1.Volume{ofImage("v", "files:1")}, []corev1.VolumeMount{{Name: "v", MountPath: "/a", SubPath: "etc"}, {Name: "v", MountPath: "/b", SubPathExpr: "$(MODE)/x"}},
			[]agentv1.ConfigBind{all("/a", "v", "etc"), all("/b", "v", "prod/x")}, nil, map[string]string{at + "/v": "img0 of files:1"}},
		{"two of one image, and one that nobody mounts", []corev1.Volume{ofImage("a", "files:1"), ofImage("none", "other:1"), ofImage("b", "files:1")},
			[]corev1.VolumeMount{{Name: "b", MountPath: "/b"}, {Name: "a", MountPath: "/a"}},
			[]agentv1.ConfigBind{all("/b", "b", ""), all("/a", "a", "")}, nil, map[string]string{at + "/a": "img0 of files:1", at + "/b": "img1 of files:1"}},
		{"an emptyDir in it, which cannot be made there", []corev1.Volume{ofImage("v", "files:1"), {Name: "e", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}},
			[]corev1.VolumeMount{{Name: "e", MountPath: "/v/tmp"}, {Name: "v", MountPath: "/v"}},
			[]agentv1.ConfigBind{{Path: "/v/tmp", From: at + "/e"}, all("/v", "v", "")}, []agentv1.ConfigEmptyDir{{Path: at + "/e"}}, map[string]string{at + "/v": "img0 of files:1"}},
		{"nobody mounts it", []corev1.Volume{ofImage("v", "files:1")}, nil, nil, nil, map[string]string{}},
	} {
		t.Run(c.name, func(t *testing.T) {
			in := input(func(p *corev1.Pod, k *corev1.Container) {
				p.Spec.Volumes, k.VolumeMounts, k.Env = c.volumes, c.mounts, []corev1.EnvVar{{Name: "MODE", Value: "prod"}}
			})
			plan := mustPlan(t, withImages(in))
			if !reflect.DeepEqual(plan.Agent.Binds, c.binds) || !reflect.DeepEqual(plan.Agent.EmptyDirs, c.dirs) {
				t.Errorf("binds %+v, directories %+v", plan.Agent.Binds, plan.Agent.EmptyDirs)
			}
			// An agent of before would make a part that the image does not have.
			if images := plan.Agent.Version == agentv1.ConfigVersionImages; images != (len(c.disks) > 0) {
				t.Errorf("version %d", plan.Agent.Version)
			}
			disks := map[string]string{}
			for _, d := range plan.request.GetDevices() {
				if b := d.GetBlock(); b != nil {
					disks[b.GetMountAt()] = b.GetName() + " " + b.GetDisk()
				}
			}
			if !reflect.DeepEqual(disks, c.disks) {
				t.Errorf("disks %q", disks)
			}
			in.Beside = nil
			if _, _, err := Files(in); err != nil { // asked for a machine that runs
				t.Errorf("the pod's files: %v", err)
			}
		})
	}
}

func TestImageVolumesThatCannotBe(t *testing.T) {
	for at, text := range map[string]string{
		"/":       "would hide",
		"/etc":    "would hide",
		"/run":    "would hide",
		"/var":    "would hide",
		"/etc/..": "would hide",
	} {
		_, err := New(withImages(input(func(p *corev1.Pod, k *corev1.Container) {
			p.Spec.Volumes, k.VolumeMounts = []corev1.Volume{ofImage("v", "files:1")}, []corev1.VolumeMount{{Name: "v", MountPath: at}}
		})))
		wantError(t, err, ReasonUnsupported, text, false)
	}
	_, err := New(withImages(input(func(p *corev1.Pod, k *corev1.Container) {
		p.Spec.Volumes, k.VolumeMounts = []corev1.Volume{ofImage("v", "files:1")}, []corev1.VolumeMount{{Name: "v", MountPath: "/v", SubPath: "../x"}}
	})))
	wantError(t, err, ReasonConfig, "leaves the volume", false)
}

// Several containers have one volume, and an ephemeral one can come to have it.
func TestImageVolumeOfSeveral(t *testing.T) {
	in := withImages(several(func(p *corev1.Pod) {
		p.Spec.Volumes = append(p.Spec.Volumes, ofImage("model", "files:1"))
		mount := corev1.VolumeMount{Name: "model", MountPath: "/etc", SubPath: "x"} // no other container has init's files there
		p.Spec.InitContainers[0].VolumeMounts, p.Spec.Containers[1].VolumeMounts = []corev1.VolumeMount{mount}, []corev1.VolumeMount{mount}
	}))
	if user := UserOf(in.Pod, ImageVolumes(in.Pod)[0].Name); user != "migrate" {
		t.Errorf("the first that waits for it is %q", user)
	}
	plan := mustPlan(t, in)
	from := agentv1.VolumesDir + "/model"
	want := []agentv1.ConfigBind{{Path: "/etc", From: from, SubPath: "x", Disk: true, Image: true, ReadOnly: true}}
	for i, has := range [][]agentv1.ConfigBind{want, nil, want} {
		if got := plan.Agent.Containers[i].Binds; !reflect.DeepEqual(got, has) {
			t.Errorf("container %d has %+v", i, got)
		}
	}
	in.Pod.Spec.EphemeralContainers = []corev1.EphemeralContainer{{EphemeralContainerCommon: corev1.EphemeralContainerCommon{
		Name: "debug", Image: "busybox", Command: []string{"sh"}, VolumeMounts: []corev1.VolumeMount{{Name: "model", MountPath: "/m"}}}}}
	in.Beside["debug"] = Beside{Disk: "debug"}
	got, _, err := Ephemeral(in, Ephemerals(in.Pod)[0], machineOf(t, plan))
	if want := []agentv1.ConfigBind{{Path: "/m", From: from, Disk: true, Image: true, ReadOnly: true}}; err != nil || !reflect.DeepEqual(got.Binds, want) {
		t.Errorf("an ephemeral container has %+v, %v", got.Binds, err)
	}
}
