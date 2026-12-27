package mapping

import (
	"reflect"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// several is a pod with an init container, a sidecar, its main container and one more.
func several(change func(pod *corev1.Pod)) Input {
	in := input(func(p *corev1.Pod, k *corev1.Container) {
		always := corev1.ContainerRestartPolicyAlways
		p.Spec.RestartPolicy = corev1.RestartPolicyNever
		p.Spec.Volumes = []corev1.Volume{
			{Name: "work", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
			{Name: "app", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
				LocalObjectReference: corev1.LocalObjectReference{Name: "app"}, Items: []corev1.KeyToPath{{Key: "MODE", Path: "mode"}}}}},
		}
		p.Spec.InitContainers = []corev1.Container{
			{Name: "migrate", Image: "tools", Command: []string{"migrate", "$(PASSWORD)", "$(IP)"}, WorkingDir: "/w",
				Env: []corev1.EnvVar{
					{Name: "LIMIT", ValueFrom: &corev1.EnvVarSource{ResourceFieldRef: &corev1.ResourceFieldSelector{ContainerName: "log", Resource: "limits.memory"}}},
					{Name: "PASSWORD", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "db"}, Key: "PASSWORD"}}},
					{Name: "IP", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "status.podIP"}}},
				},
				VolumeMounts: []corev1.VolumeMount{{Name: "work", MountPath: "/out", SubPath: "a"}, {Name: "app", MountPath: "/mode", SubPath: "mode"}},
			},
			{Name: "proxy", Image: "envoy", RestartPolicy: &always, StartupProbe: &corev1.Probe{}},
		}
		k.VolumeMounts = []corev1.VolumeMount{{Name: "work", MountPath: "/in"}, {Name: "app", MountPath: "/etc/app"}}
		p.Spec.Containers = append(p.Spec.Containers, corev1.Container{Name: "log", Image: "fluent",
			Resources:    corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("64Mi"), corev1.ResourceCPU: resource.MustParse("250m")}},
			VolumeMounts: []corev1.VolumeMount{{Name: "app", MountPath: "/conf"}},
			SecurityContext: &corev1.SecurityContext{RunAsUser: ptr(int64(7)), ReadOnlyRootFilesystem: ptr(true), AllowPrivilegeEscalation: ptr(false),
				Capabilities: &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}, Add: []corev1.Capability{"NET_BIND_SERVICE"}}},
		})
	})
	image := &modelpb.ImageSays{Command: []string{"/image"}, Args: []string{"arg"}, User: ptr("nobody"), StopSignal: ptr("SIGQUIT")}
	in.Beside = map[string]Beside{"migrate": {image, "dsk_m"}, "proxy": {image, "dsk_p"}, "log": {image, "dsk_l"}}
	if change != nil {
		change(in.Pod)
	}
	return in
}

func TestSeveralContainers(t *testing.T) {
	plan := mustPlan(t, several(nil))
	const all = agentv1.FilesDir + "/beside/app"
	want := []agentv1.ConfigContainer{
		{Name: "migrate", Kind: agentv1.KindInit, Command: []string{"migrate", "hunter2", agentv1.PodIPHere}, Workdir: "/w", User: "nobody",
			Env: map[string]string{"IP": agentv1.PodIPHere, "LIMIT": "67108864"}, SecretEnv: map[string]string{"PASSWORD": agentv1.ContainersDir + "/migrate/env/v.PASSWORD"},
			StopSignal: "SIGQUIT", Restart: agentv1.RestartNever,
			Binds: []agentv1.ConfigBind{{Path: "/out", From: agentv1.VolumesDir + "/work", SubPath: "a"}, {Path: "/mode", From: all, SubPath: "mode", ReadOnly: true}}},
		{Name: "proxy", Kind: agentv1.KindSidecar, Command: []string{"/image", "arg"}, Workdir: "/", User: "nobody",
			Env: map[string]string{}, SecretEnv: map[string]string{}, StopSignal: "SIGQUIT", Restart: agentv1.RestartAlways, AwaitsStart: true},
		{Name: "log", Kind: agentv1.KindApp, Command: []string{"/image", "arg"}, Workdir: "/", User: "7",
			Env: map[string]string{}, SecretEnv: map[string]string{}, StopSignal: "SIGQUIT", Restart: agentv1.RestartNever,
			Binds:        []agentv1.ConfigBind{{Path: "/conf", From: all, ReadOnly: true}},
			ReadOnlyRoot: true, NoNewPrivileges: true, DropCapabilities: []string{"ALL"}, KeepCapabilities: []string{"NET_BIND_SERVICE"},
			MemoryBytes: 64 << 20, CPUMillis: 250},
	}
	for i, one := range plan.Agent.Containers {
		for name := range one.Env {
			if strings.HasPrefix(name, "KUBERNETES_") {
				delete(one.Env, name) // as in every container
			}
		}
		if i >= len(want) || !reflect.DeepEqual(one, want[i]) {
			t.Errorf("container %d is\n%+v", i, one)
		}
	}
	if len(plan.Agent.Containers) != len(want) || plan.Agent.Version != agentv1.ConfigVersionContainers || plan.Agent.Main != nil {
		t.Errorf("%d containers, version %d, main %v", len(plan.Agent.Containers), plan.Agent.Version, plan.Agent.Main)
	}
	if want := []agentv1.ConfigBind{{Path: "/in", From: agentv1.VolumesDir + "/work"}, {Path: "/etc/app", From: filesOf("/etc/app"), ReadOnly: true}}; !reflect.DeepEqual(plan.Agent.Binds, want) {
		t.Errorf("the main container's binds are %+v", plan.Agent.Binds)
	}
	disks, files := map[string]string{}, map[string]bool{}
	for _, d := range plan.request.GetDevices() {
		if b := d.GetBlock(); b != nil {
			disks[b.GetMountAt()] = b.GetName() + " " + b.GetDisk()
		}
	}
	if want := map[string]string{agentv1.ContainerRoot("migrate"): "ctr0 dsk_m", agentv1.ContainerRoot("proxy"): "ctr1 dsk_p", agentv1.ContainerRoot("log"): "ctr2 dsk_l"}; !reflect.DeepEqual(disks, want) {
		t.Errorf("disks %v", disks)
	}
	for _, f := range inside(plan).GetEnvironment().GetFiles() {
		files[f.GetPath()+" "+octal(f.GetMode())] = true
	}
	if want := map[string]bool{filesOf("/etc/app") + "/mode 644": true, all + "/mode 644": true, agentv1.ContainersDir + "/migrate/env/v.PASSWORD 400": true}; !reflect.DeepEqual(files, want) {
		t.Errorf("files %v", files)
	}
}

// The files of a machine that runs are where they were put when it was made, by this vxlet or by one of before.
func TestFilesOfAMachine(t *testing.T) {
	paths := func(files []*modelpb.SecretFile) (all []string) {
		for _, file := range files {
			if OfVolume(file) {
				all = append(all, file.GetPath())
			}
		}
		return all
	}
	in := several(func(p *corev1.Pod) {
		main := &p.Spec.Containers[0]
		main.VolumeMounts = append(main.VolumeMounts, corev1.VolumeMount{Name: "app", MountPath: "/in/app"}, corev1.VolumeMount{Name: "app", MountPath: "/one", SubPath: "mode"})
	})
	machineOf := func(plan *Plan) *clusterpb.Placed { return &clusterpb.Placed{Inside: inside(plan)} }
	plan := mustPlan(t, in)
	if Loose(machineOf(plan)) {
		t.Error("a new machine passes for one of before")
	}
	files, _, err := Files(in)
	if want := paths(inside(plan).GetEnvironment().GetFiles()); err != nil || !slices.Equal(paths(files), want) {
		t.Errorf("files %q, %v, want %q", paths(files), err, want)
	}

	in.Loose = true
	if !Loose(machineOf(mustPlan(t, in))) {
		t.Error("a machine of before passes for a new one")
	}
	files, _, err = Files(in)
	const at = agentv1.VolumesDir + "/app/"
	if want := []string{"/etc/app/mode", at + "1/mode", "/one", at + "all/mode"}; err != nil || !slices.Equal(paths(files), want) {
		t.Errorf("files of before %q, %v, want %q", paths(files), err, want)
	}
}

// A fork has what its source has mounted, and the volume of the token has another name in each pod.
func TestAForkHasItsFilesWhereItsSourceHas(t *testing.T) {
	binds := func(volume string) []agentv1.ConfigBind {
		return mustPlan(t, input(func(p *corev1.Pod, c *corev1.Container) {
			p.Spec.Volumes = []corev1.Volume{{Name: volume, VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{
				Sources: []corev1.VolumeProjection{{ServiceAccountToken: &corev1.ServiceAccountTokenProjection{Path: "token"}}}}}}}
			c.VolumeMounts = []corev1.VolumeMount{{Name: volume, MountPath: "/var/run/secrets/kubernetes.io/serviceaccount", ReadOnly: true}}
		})).Agent.Binds
	}
	if source, fork := binds("kube-api-access-aaaaa"), binds("kube-api-access-bbbbb"); len(source) != 1 || !reflect.DeepEqual(source, fork) {
		t.Errorf("the source has %+v, and the fork %+v", source, fork)
	}
}

// A secret variable must not be in what virtax shows of the machine.
func TestSecretsOfOtherContainers(t *testing.T) {
	plan := mustPlan(t, several(func(p *corev1.Pod) { p.Spec.InitContainers[0].Command = []string{"migrate"} }))
	for _, service := range inside(plan).GetServices() {
		if strings.Contains(service.GetConfig(), "hunter2") {
			t.Error("the agent's configuration has the password")
		}
	}
}

func TestSeveralContainersRefused(t *testing.T) {
	for _, c := range []struct {
		name   string
		change func(p *corev1.Pod)
		reason string
		text   string
	}{
		{"a subPath that is not in the volume", func(p *corev1.Pod) { p.Spec.InitContainers[0].VolumeMounts[1].SubPath = "x" }, ReasonConfig, "is not in volume"},
		{"a host port", func(p *corev1.Pod) { p.Spec.InitContainers[1].Ports = []corev1.ContainerPort{{HostPort: 80}} }, ReasonUnsupported, "hostPort"},
		{"a user that must not be root", func(p *corev1.Pod) {
			p.Spec.Containers[1].SecurityContext = &corev1.SecurityContext{RunAsNonRoot: ptr(true)}
		}, ReasonConfig, "non-numeric"},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, err := New(several(c.change))
			wantError(t, err, c.reason, c.text, false)
		})
	}
}

func TestManagedMain(t *testing.T) {
	security := func(s *corev1.SecurityContext) func(*corev1.Pod, *corev1.Container) {
		return func(_ *corev1.Pod, k *corev1.Container) { k.SecurityContext = s }
	}
	for _, c := range []struct {
		name   string
		change func(*corev1.Pod, *corev1.Container)
		want   *agentv1.ConfigContainer
	}{
		{"nothing to do", security(&corev1.SecurityContext{RunAsUser: ptr(int64(5)), AllowPrivilegeEscalation: ptr(true)}), nil},
		{"read only", security(&corev1.SecurityContext{RunAsUser: ptr(int64(5)), ReadOnlyRootFilesystem: ptr(true)}),
			&agentv1.ConfigContainer{Name: "web", User: "5", Workdir: "/", ReadOnlyRoot: true}},
		{"no new privileges", security(&corev1.SecurityContext{AllowPrivilegeEscalation: ptr(false)}),
			&agentv1.ConfigContainer{Name: "web", Workdir: "/", NoNewPrivileges: true}},
		{"capabilities dropped", security(&corev1.SecurityContext{Capabilities: &corev1.Capabilities{Drop: []corev1.Capability{"NET_RAW"}}}),
			&agentv1.ConfigContainer{Name: "web", Workdir: "/", DropCapabilities: []string{"NET_RAW"}}},
		{"capabilities added alone, which it has", security(&corev1.SecurityContext{Capabilities: &corev1.Capabilities{Add: []corev1.Capability{"NET_RAW"}}}), nil},
		{"groups", func(p *corev1.Pod, _ *corev1.Container) {
			p.Spec.SecurityContext = &corev1.PodSecurityContext{SupplementalGroups: []int64{9}, FSGroup: ptr(int64(8))}
		}, &agentv1.ConfigContainer{Name: "web", Workdir: "/", Groups: []int64{9, 8}}},
		{"an input and a terminal", func(_ *corev1.Pod, k *corev1.Container) { k.Stdin, k.StdinOnce, k.TTY = true, true, true },
			&agentv1.ConfigContainer{Name: "web", Workdir: "/", Stdin: true, StdinOnce: true, TTY: true}},
	} {
		t.Run(c.name, func(t *testing.T) {
			plan := mustPlan(t, input(c.change))
			if !reflect.DeepEqual(plan.Agent.Main, c.want) {
				t.Errorf("main is %+v, want %+v", plan.Agent.Main, c.want)
			}
			run := inside(plan).GetRun()
			if managed := strings.Contains(strings.Join(run.GetArgs(), " "), " --managed "); managed != (c.want != nil) || managed && run.GetUser() != "0:0" {
				t.Errorf("run as %q with %q", run.GetUser(), run.GetArgs())
			}
		})
	}
}

func TestResourcesOfSeveralContainers(t *testing.T) {
	always := corev1.ContainerRestartPolicyAlways
	of := func(limit, request string) corev1.Container {
		c := corev1.Container{Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{}, Requests: corev1.ResourceList{}}}
		if limit != "" {
			c.Resources.Limits[corev1.ResourceMemory] = resource.MustParse(limit)
		}
		if request != "" {
			c.Resources.Requests[corev1.ResourceMemory] = resource.MustParse(request)
		}
		return c
	}
	sidecar := func(c corev1.Container) corev1.Container { c.RestartPolicy = &always; return c }
	for _, c := range []struct {
		name  string
		inits []corev1.Container
		apps  []corev1.Container
		mib   uint64
	}{
		{"limits add up", nil, []corev1.Container{of("300Mi", ""), of("200Mi", "100Mi")}, 500},
		{"nobody says anything", nil, []corev1.Container{of("", ""), of("", ""), of("", "")}, 1024},
		{"one says nothing", nil, []corev1.Container{of("1Gi", ""), of("", "")}, 1280},
		{"one says nothing, and little is asked for", nil, []corev1.Container{of("64Mi", ""), of("", "")}, 1024},
		{"a limit and a request", nil, []corev1.Container{of("1Gi", ""), of("", "1Gi")}, 2048},
		{"a small init container", []corev1.Container{of("100Mi", "")}, []corev1.Container{of("300Mi", "")}, 300},
		{"a large init container", []corev1.Container{of("100Mi", ""), of("2Gi", "")}, []corev1.Container{of("300Mi", "")}, 2048},
		{"an init container that says nothing", []corev1.Container{of("", "")}, []corev1.Container{of("300Mi", "")}, 300},
		{"a sidecar, and an init container beside it", []corev1.Container{sidecar(of("500Mi", "")), of("600Mi", "")}, []corev1.Container{of("300Mi", "")}, 1100},
		{"a sidecar", []corev1.Container{of("600Mi", ""), sidecar(of("500Mi", ""))}, []corev1.Container{of("300Mi", "")}, 800},
	} {
		t.Run(c.name, func(t *testing.T) {
			pod := &corev1.Pod{Spec: corev1.PodSpec{InitContainers: c.inits, Containers: c.apps}}
			before := pod.DeepCopy()
			if got := Resources(pod, Worker{}).GetMemory(); got != c.mib<<20 {
				t.Errorf("%d MiB, want %d", got>>20, c.mib)
			}
			if !reflect.DeepEqual(pod, before) {
				t.Error("the pod was changed")
			}
		})
	}
}

func TestWhatIsLeftOutIsTold(t *testing.T) {
	yes, no := true, false
	pod := &corev1.Pod{Spec: corev1.PodSpec{
		SecurityContext: &corev1.PodSecurityContext{SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault}},
		HostUsers:       &yes, ShareProcessNamespace: &yes,
		InitContainers: []corev1.Container{{Name: "first", SecurityContext: &corev1.SecurityContext{SELinuxOptions: &corev1.SELinuxOptions{}}}},
		Containers: []corev1.Container{{Name: "main", TTY: true, SecurityContext: &corev1.SecurityContext{
			Privileged: &no, AllowPrivilegeEscalation: &no, Capabilities: &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
		}}},
	}}
	want := []string{
		"securityContext.seccompProfile", "shareProcessNamespace", "first: securityContext.seLinuxOptions",
	}
	if got := leftOut(pod); !slices.Equal(got, want) {
		t.Errorf("got %q, want %q", got, want)
	}
	if got := leftOut(&corev1.Pod{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main"}}}}); got != nil {
		t.Errorf("of a plain pod: %q", got)
	}
}
