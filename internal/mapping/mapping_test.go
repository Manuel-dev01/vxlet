package mapping

import (
	"encoding/json"
	"errors"
	"flag"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/yaml"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

var update = flag.Bool("update", false, "write the golden files")

const (
	podUID    = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
	secretUID = "5ec5ec5e-c5ec-45ec-85ec-5ec5ec5ec5ec"
	configUID = "c0c0c0c0-c0c0-40c0-80c0-c0c0c0c0c0c0"
	caUID     = "cacacaca-caca-4aca-8aca-cacacacacaca"

	podStore    = "sec-aaaaaaaaaaaa"
	secretStore = "sec-5ec5ec5ec5ec"
	configStore = "sec-c0c0c0c0c0c0"
)

func ptr[T any](v T) *T { return &v }

func objects() Objects {
	meta := func(name, uid string) metav1.ObjectMeta {
		return metav1.ObjectMeta{Name: name, Namespace: "shop", UID: types.UID(uid)}
	}
	return Objects{
		Secrets: map[string]*corev1.Secret{
			"db": {ObjectMeta: meta("db", secretUID), Data: map[string][]byte{"PASSWORD": []byte("hunter2"), "USER": []byte("app")}},
		},
		ConfigMaps: map[string]*corev1.ConfigMap{
			"app": {ObjectMeta: meta("app", configUID), Data: map[string]string{"MODE": "fast", "app.yaml": "a: 1\n"},
				BinaryData: map[string][]byte{"blob": {0, 255}}},
			"kube-root-ca.crt": {ObjectMeta: meta("kube-root-ca.crt", caUID), Data: map[string]string{"ca.crt": "CERT"}},
		},
		Services: []*corev1.Service{
			svc("default", "kubernetes", "10.43.0.1", corev1.ServicePort{Name: "https", Port: 443, Protocol: corev1.ProtocolTCP}),
			svc("shop", "redis-master", "10.43.17.4", corev1.ServicePort{Port: 6379}),
			svc("shop", "headless", "None", corev1.ServicePort{Port: 1}),
			svc("other", "far", "10.43.1.1", corev1.ServicePort{Port: 1}),
		},
	}
}

func svc(namespace, name, ip string, ports ...corev1.ServicePort) *corev1.Service {
	return &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name}, Spec: corev1.ServiceSpec{ClusterIP: ip, Ports: ports}}
}

func input(change func(pod *corev1.Pod, c *corev1.Container)) Input {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "web-1", Namespace: "shop", UID: podUID,
			Labels: map[string]string{"app": "web", "tier": `a"b`}, Annotations: map[string]string{"note": "n"}},
		Spec: corev1.PodSpec{
			EnableServiceLinks: ptr(false), ServiceAccountName: "robot",
			Containers: []corev1.Container{{Name: "web", Image: "nginx"}},
		},
	}
	if change != nil {
		change(pod, &pod.Spec.Containers[0])
	}
	return Input{
		Pod: pod, Objects: objects(), RootDisk: "dsk_root", AgentToken: "dG9rZW4=",
		Cluster: Cluster{Name: "dev", NetworkID: "net_1", NodeName: "virtax-amd64", HostIP: "10.64.255.250",
			Domain: "cluster.local", DNS: "10.43.0.10", ServiceCIDR: "10.43.0.0/16"},
		Image:      &modelpb.ImageSays{Command: []string{"/entry"}, Args: []string{"serve"}},
		ClaimDisks: map[string]string{"data": "dsk_data"},
	}
}

func mustPlan(t *testing.T, in Input) *Plan {
	t.Helper()
	plan, err := New(in)
	if err != nil {
		t.Fatal(err)
	}
	return plan
}

func inside(p *Plan) *modelpb.Inside { return p.request.GetStart().GetOci().GetInside() }

func wantError(t *testing.T, err error, reason, text string, waiting bool) {
	t.Helper()
	var e *Error
	if !errors.As(err, &e) {
		t.Fatalf("error = %v, want an *Error about %q", err, text)
	}
	if e.Reason != reason || !strings.Contains(e.Message, text) || e.Waiting != waiting {
		t.Errorf("error = %+v, want reason %s, text %q, waiting %v", e, reason, text, waiting)
	}
}

func TestResolveCommand(t *testing.T) {
	image := &modelpb.ImageSays{Command: []string{"/entry"}, Args: []string{"$(A)"}}
	vars := func(name string) (string, bool) { return map[string]string{"A": "1"}[name], name == "A" }
	for _, c := range []struct {
		name                  string
		command, args         []string
		wantCommand, wantArgs []string
	}{
		{"neither: the image's, not expanded", nil, nil, []string{"/entry"}, []string{"$(A)"}},
		{"command only: the image's arguments go", []string{"sh"}, nil, []string{"sh"}, nil},
		{"args only: the image's command stays", nil, []string{"x$(A)"}, []string{"/entry"}, []string{"x1"}},
		{"both", []string{"$(A)"}, []string{"$(B)"}, []string{"1"}, []string{"$(B)"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			command, args := ResolveCommand(&corev1.Container{Command: c.command, Args: c.args}, image, vars)
			if !reflect.DeepEqual(command, c.wantCommand) || !reflect.DeepEqual(args, c.wantArgs) {
				t.Errorf("got %q %q, want %q %q", command, args, c.wantCommand, c.wantArgs)
			}
		})
	}
}

// The cases are those of Kubernetes' own expansion tests, in short.
func TestExpand(t *testing.T) {
	vars := map[string]string{"A": "1", "B": "$(A)", "E": ""}
	for text, want := range map[string]string{
		"":              "",
		"plain":         "plain",
		"$(A)":          "1",
		"x$(A)y$(A)":    "x1y1",
		"$(B)":          "$(A)", // once, not again
		"[$(E)]":        "[]",
		"$(NOPE)":       "$(NOPE)",
		"$$(A)":         "$(A)",
		"$$$(A)":        "$1",
		"$$$$(A)":       "$$(A)",
		"$(A":           "$(A",
		"$":             "$",
		"cost: 5$":      "cost: 5$",
		"$A ${A}":       "$A ${A}",
		"$()":           "$()",
		"--p=$(A),$(A)": "--p=1,1",
	} {
		got := Expand(text, func(name string) (string, bool) { v, ok := vars[name]; return v, ok })
		if got != want {
			t.Errorf("Expand(%q) = %q, want %q", text, got, want)
		}
	}
}

func TestResources(t *testing.T) {
	list := func(cpu, memory string) corev1.ResourceList {
		l := corev1.ResourceList{}
		if cpu != "" {
			l[corev1.ResourceCPU] = resource.MustParse(cpu)
		}
		if memory != "" {
			l[corev1.ResourceMemory] = resource.MustParse(memory)
		}
		return l
	}
	for _, c := range []struct {
		name             string
		requests, limits corev1.ResourceList
		pod              *corev1.ResourceRequirements
		policy           []corev1.ContainerResizePolicy
		cpus             uint32
		memory           uint64
		mostCPUs         uint32
		mostMemory       uint64
	}{
		{"nothing said", nil, nil, nil, nil, 1, 1024 * mib, 1, 1024 * mib},
		{"requests only", list("1500m", "512Mi"), nil, nil, nil, 2, 512 * mib, 2, 512 * mib},
		{"limits win", list("100m", "300Mi"), list("3", "2Gi"), nil, nil, 3, 2048 * mib, 3, 2048 * mib},
		{"limit for one, request for the other", list("2", "400Mi"), list("", "500Mi"), nil, nil, 2, 500 * mib, 2, 500 * mib},
		{"a millicore is a processor", list("1m", ""), nil, nil, nil, 1, 1024 * mib, 1, 1024 * mib},
		{"exactly 2000m", list("2000m", ""), nil, nil, nil, 2, 1024 * mib, 2, 1024 * mib},
		{"memory floor", nil, list("", "64Mi"), nil, nil, 1, 256 * mib, 1, 256 * mib},
		{"memory rounds up to a MiB", nil, list("", "500M"), nil, nil, 1, 477 * mib, 1, 477 * mib},
		{"the pod's own limit", list("1", "300Mi"), nil, &corev1.ResourceRequirements{Limits: list("4", "1Gi")}, nil, 4, 1024 * mib, 4, 1024 * mib},
		{"resize policy leaves room", nil, list("2", "512Mi"), nil, []corev1.ContainerResizePolicy{
			{ResourceName: corev1.ResourceMemory, RestartPolicy: corev1.NotRequired}}, 2, 512 * mib, 2, 1024 * mib},
		{"room in whole steps", nil, list("2", "300Mi"), nil, []corev1.ContainerResizePolicy{
			{ResourceName: corev1.ResourceCPU, RestartPolicy: corev1.NotRequired}, {ResourceName: corev1.ResourceMemory, RestartPolicy: corev1.NotRequired}},
			2, 300 * mib, 4, (300 + 3*128) * mib},
		{"a limit larger than any worker", list("100m", "2Gi"), list("32", "32Gi"), nil, nil, 4, 2048 * mib, 4, 2048 * mib},
		{"the same with the request that Kubernetes adds", list("32", "32Gi"), list("32", "32Gi"), nil, nil, 4, 1024 * mib, 4, 1024 * mib},
		{"a request larger than any worker", list("8", "16Gi"), nil, nil, nil, 8, 16384 * mib, 8, 16384 * mib},
	} {
		t.Run(c.name, func(t *testing.T) {
			got := Resources(&corev1.Pod{Spec: corev1.PodSpec{Resources: c.pod, Containers: []corev1.Container{{
				Resources: corev1.ResourceRequirements{Requests: c.requests, Limits: c.limits}, ResizePolicy: c.policy,
			}}}}, Worker{CPUs: 4, Memory: 8192 * mib})
			if got.GetCpus() != c.cpus || got.GetMemory() != c.memory || got.GetMost().GetCpus() != c.mostCPUs || got.GetMost().GetMemory() != c.mostMemory {
				t.Errorf("got %v, want %d cpus, %d bytes, most %d and %d", got, c.cpus, c.memory, c.mostCPUs, c.mostMemory)
			}
		})
	}
}

func TestWhenItEnds(t *testing.T) {
	for policy, want := range map[corev1.RestartPolicy]modelpb.WhenItEnds{
		"":                            modelpb.WhenItEnds_WHEN_IT_ENDS_RESTART,
		corev1.RestartPolicyAlways:    modelpb.WhenItEnds_WHEN_IT_ENDS_RESTART,
		corev1.RestartPolicyOnFailure: modelpb.WhenItEnds_WHEN_IT_ENDS_RESTART_ON_FAILURE,
		corev1.RestartPolicyNever:     modelpb.WhenItEnds_WHEN_IT_ENDS_STOP,
	} {
		if got := WhenItEnds(policy); got != want {
			t.Errorf("WhenItEnds(%q) = %v, want %v", policy, got, want)
		}
	}
}

func TestEnv(t *testing.T) {
	field := func(path string) *corev1.EnvVarSource {
		return &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: path}}
	}
	secretKey := func(name, key string, optional *bool) *corev1.EnvVarSource {
		return &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: name}, Key: key, Optional: optional}}
	}
	configKey := func(name, key string, optional *bool) *corev1.EnvVarSource {
		return &corev1.EnvVarSource{ConfigMapKeyRef: &corev1.ConfigMapKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: name}, Key: key, Optional: optional}}
	}
	amount := func(name, divisor string) *corev1.EnvVarSource {
		return &corev1.EnvVarSource{ResourceFieldRef: &corev1.ResourceFieldSelector{Resource: name, Divisor: resource.MustParse(divisor)}}
	}
	fromSecret := corev1.EnvFromSource{SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "db"}}}
	fromConfig := corev1.EnvFromSource{ConfigMapRef: &corev1.ConfigMapEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "app"}}}
	prefixed := fromSecret
	prefixed.Prefix = "DB_"
	yes := ptr(true)

	for _, c := range []struct {
		name string
		env  []corev1.EnvVar
		from []corev1.EnvFromSource
		// want is NAME=value for a literal and NAME=@store/entry for a reference.
		want map[string]string
	}{
		{"literal", []corev1.EnvVar{{Name: "A", Value: "1"}}, nil, map[string]string{"A": "1"}},
		{"a later variable replaces an earlier one", []corev1.EnvVar{{Name: "A", Value: "1"}, {Name: "A", Value: "2"}}, nil, map[string]string{"A": "2"}},
		{"references see only what comes before", []corev1.EnvVar{{Name: "A", Value: "$(B)"}, {Name: "B", Value: "2"}, {Name: "C", Value: "$(B)$(A)"}}, nil,
			map[string]string{"A": "$(B)", "B": "2", "C": "2$(B)"}},
		{"secret key", []corev1.EnvVar{{Name: "P", ValueFrom: secretKey("db", "PASSWORD", nil)}}, nil, map[string]string{"P": "@" + secretStore + "/PASSWORD"}},
		{"optional secret not there", []corev1.EnvVar{{Name: "P", ValueFrom: secretKey("nope", "K", yes)}}, nil, map[string]string{}},
		{"optional key not there", []corev1.EnvVar{{Name: "P", ValueFrom: secretKey("db", "K", yes)}, {Name: "Q", ValueFrom: configKey("app", "K", yes)}}, nil, map[string]string{}},
		{"config map key", []corev1.EnvVar{{Name: "M", ValueFrom: configKey("app", "MODE", nil)}}, nil, map[string]string{"M": "fast"}},
		{"a value made with a secret stays secret", []corev1.EnvVar{{Name: "P", ValueFrom: secretKey("db", "PASSWORD", nil)}, {Name: "URL", Value: "pg://app:$(P)@db"}}, nil,
			map[string]string{"P": "@" + secretStore + "/PASSWORD", "URL": "@" + podStore + "/env.URL"}},
		{"envFrom a secret", nil, []corev1.EnvFromSource{fromSecret}, map[string]string{"PASSWORD": "@" + secretStore + "/PASSWORD", "USER": "@" + secretStore + "/USER"}},
		{"envFrom with a prefix", nil, []corev1.EnvFromSource{prefixed}, map[string]string{"DB_PASSWORD": "@" + secretStore + "/PASSWORD", "DB_USER": "@" + secretStore + "/USER"}},
		{"envFrom a config map leaves binary data out", nil, []corev1.EnvFromSource{fromConfig}, map[string]string{"MODE": "fast", "app.yaml": "a: 1\n"}},
		{"env wins over envFrom", []corev1.EnvVar{{Name: "USER", Value: "me"}}, []corev1.EnvFromSource{fromSecret}, map[string]string{"PASSWORD": "@" + secretStore + "/PASSWORD", "USER": "me"}},
		{"fields", []corev1.EnvVar{
			{Name: "NAME", ValueFrom: field("metadata.name")}, {Name: "NS", ValueFrom: field("metadata.namespace")},
			{Name: "UID", ValueFrom: field("metadata.uid")}, {Name: "LABEL", ValueFrom: field("metadata.labels['app']")},
			{Name: "NOTE", ValueFrom: field("metadata.annotations['note']")}, {Name: "NODE", ValueFrom: field("spec.nodeName")},
			{Name: "SA", ValueFrom: field("spec.serviceAccountName")}, {Name: "HOST", ValueFrom: field("status.hostIP")},
			{Name: "LABELS", ValueFrom: field("metadata.labels")},
		}, nil, map[string]string{
			"NAME": "web-1", "NS": "shop", "UID": podUID, "LABEL": "web", "NOTE": "n", "NODE": "virtax-amd64",
			"SA": "robot", "HOST": "10.64.255.250", "LABELS": "app=\"web\"\ntier=\"a\\\"b\"",
		}},
		{"resources, from the machine when no limit is given", []corev1.EnvVar{
			{Name: "CPU", ValueFrom: amount("limits.cpu", "1")}, {Name: "MILLI", ValueFrom: amount("limits.cpu", "1m")},
			{Name: "MEM", ValueFrom: amount("limits.memory", "1Mi")}, {Name: "REQ", ValueFrom: amount("requests.cpu", "0")},
		}, nil, map[string]string{"CPU": "1", "MILLI": "1000", "MEM": "1024", "REQ": "0"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			plan := mustPlan(t, input(func(_ *corev1.Pod, k *corev1.Container) { k.Env, k.EnvFrom = c.env, c.from }))
			got := map[string]string{}
			for name, value := range inside(plan).GetEnvironment().GetEnv() {
				if name == "KUBERNETES_SERVICE_HOST" || strings.HasPrefix(name, "KUBERNETES_") {
					continue // always there; TestServiceLinks has them
				}
				got[name] = value.GetValue()
				if ref := value.GetSecret(); ref != nil {
					got[name] = "@" + ref.GetStore() + "/" + ref.GetName()
				}
			}
			if !reflect.DeepEqual(got, c.want) {
				t.Errorf("got  %q\nwant %q", got, c.want)
			}
		})
	}

	for _, c := range []struct {
		name    string
		env     corev1.EnvVar
		reason  string
		event   string
		text    string
		waiting bool
	}{
		{"secret missing", corev1.EnvVar{Name: "P", ValueFrom: secretKey("nope", "K", nil)}, ReasonConfig, "MandatorySecretNotFound", `secret "nope" not found`, true},
		{"key missing", corev1.EnvVar{Name: "P", ValueFrom: secretKey("db", "K", nil)}, ReasonConfig, "MandatorySecretKeyNotFound", "couldn't find key K in Secret shop/db", true},
		{"config map missing", corev1.EnvVar{Name: "P", ValueFrom: configKey("nope", "K", nil)}, ReasonConfig, "MandatoryConfigMapNotFound", `configmap "nope" not found`, true},
		{"unknown field", corev1.EnvVar{Name: "P", ValueFrom: field("spec.magic")}, ReasonUnsupported, ReasonUnsupported, "spec.magic", false},
		{"unknown source", corev1.EnvVar{Name: "P", ValueFrom: &corev1.EnvVarSource{}}, ReasonUnsupported, ReasonUnsupported, "P", false},
	} {
		t.Run("refused: "+c.name, func(t *testing.T) {
			_, err := New(input(func(_ *corev1.Pod, k *corev1.Container) { k.Env = []corev1.EnvVar{c.env} }))
			wantError(t, err, c.reason, c.text, c.waiting)
			if e, _ := errors.AsType[*Error](err); e != nil && e.Event != c.event {
				t.Errorf("the event is %s, want %s", e.Event, c.event)
			}
		})
	}
}

// What an optional reference leaves out is told, in virtual-kubelet's words.
func TestSkipped(t *testing.T) {
	yes := true
	secretKey := func(name, key string) *corev1.EnvVarSource {
		return &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: name}, Key: key, Optional: &yes}}
	}
	configKey := func(name, key string) *corev1.EnvVarSource {
		return &corev1.EnvVarSource{ConfigMapKeyRef: &corev1.ConfigMapKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: name}, Key: key, Optional: &yes}}
	}
	plan := mustPlan(t, input(func(_ *corev1.Pod, c *corev1.Container) {
		c.EnvFrom = []corev1.EnvFromSource{
			{SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "nope"}, Optional: &yes}},
			{ConfigMapRef: &corev1.ConfigMapEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "nope"}, Optional: &yes}},
		}
		c.Env = []corev1.EnvVar{
			{Name: "A", ValueFrom: secretKey("nope", "K")}, {Name: "B", ValueFrom: secretKey("db", "K")},
			{Name: "C", ValueFrom: configKey("nope", "K")}, {Name: "D", ValueFrom: configKey("app", "nope")},
		}
	}))
	var events []string
	for _, one := range plan.Skipped {
		events = append(events, one.Event)
		if !strings.Contains(one.Message, "nope") && !strings.Contains(one.Message, " K") {
			t.Errorf("%s says %q, which does not name what is missing", one.Event, one.Message)
		}
	}
	want := []string{
		"OptionalSecretNotFound", "OptionalConfigMapNotFound",
		"OptionalSecretNotFound", "OptionalSecretKeyNotFound", "OptionalConfigMapNotFound", "OptionalConfigMapKeyNotFound",
	}
	if !slices.Equal(events, want) {
		t.Errorf("events %v, want %v", events, want)
	}
}

func TestPodIPWhenChosen(t *testing.T) {
	in := input(func(_ *corev1.Pod, c *corev1.Container) {
		c.Env = []corev1.EnvVar{{Name: "IP", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "status.podIP"}}}}
	})
	in.PodIP = "10.64.0.77"
	plan := mustPlan(t, in)
	if got := inside(plan).GetEnvironment().GetEnv()["IP"].GetValue(); got != "10.64.0.77" {
		t.Errorf("IP = %q", got)
	}
	if got := plan.request.GetDevices()[0].GetNet().GetAddress(); got != "10.64.0.77" {
		t.Errorf("the net's address = %q", got)
	}
}

// Virtax's init puts the machine's name in HOSTNAME, so what a pod has there itself goes to the agent beside it.
func TestOwnHostname(t *testing.T) {
	plan := mustPlan(t, input(func(_ *corev1.Pod, c *corev1.Container) {
		c.Env = []corev1.EnvVar{{Name: "HOSTNAME", Value: "mine"}}
	}))
	if env := inside(plan).GetEnvironment().GetEnv(); env["HOSTNAME"].GetValue() != "mine" || env[agentv1.OwnHostname].GetValue() != "mine" {
		t.Errorf("the variables are %v", env)
	}
	// Every pod's would differ, and no pod could start from the memory of another.
	env := inside(mustPlan(t, input(nil))).GetEnvironment().GetEnv()
	if env["HOSTNAME"] != nil || env[agentv1.OwnHostname] != nil {
		t.Errorf("a pod without a HOSTNAME has %v", env)
	}
}

// The agent leaves a file alone that the pod's first container has a volume at.
func TestOwnFiles(t *testing.T) {
	mount := func(paths ...string) func(*corev1.Pod, *corev1.Container) {
		return func(p *corev1.Pod, c *corev1.Container) {
			p.Spec.Volumes = append(p.Spec.Volumes, corev1.Volume{Name: "own", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
				LocalObjectReference: corev1.LocalObjectReference{Name: "own"}}}})
			for _, at := range paths {
				c.VolumeMounts = append(c.VolumeMounts, corev1.VolumeMount{Name: "own", MountPath: at, SubPath: "file"})
			}
		}
	}
	for _, c := range []struct{ at, want []string }{
		{nil, nil},
		{[]string{"/etc/hosts.allow", "/srv/hosts"}, nil},
		{[]string{"/etc/hosts", "/etc//resolv.conf"}, []string{"/etc/hosts", "/etc/resolv.conf"}},
		{[]string{"/etc/hostname"}, []string{"/etc/hostname"}},
	} {
		in := input(mount(c.at...))
		in.Objects.ConfigMaps["own"] = &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "own", UID: "own"}, Data: map[string]string{"file": "x"}}
		plan := mustPlan(t, in)
		if !slices.Equal(plan.Agent.OwnFiles, c.want) {
			t.Errorf("%v: its own files are %v", c.at, plan.Agent.OwnFiles)
		}
		// Init replaces them when a fork gets its name, which it could not with a mount there.
		for _, at := range c.want {
			if !slices.ContainsFunc(inside(plan).GetEnvironment().GetFiles(), func(file *modelpb.SecretFile) bool { return file.GetPath() == at }) {
				t.Errorf("init does not write %s", at)
			}
		}
	}
}

// A pod's address is not known when its machine is asked for. The agent puts it there.
func TestPodIPLater(t *testing.T) {
	plan := mustPlan(t, input(func(_ *corev1.Pod, c *corev1.Container) {
		c.Env = []corev1.EnvVar{
			{Name: "IP", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "status.podIP"}}},
			{Name: "URL", Value: "http://$(IP):80"},
		}
		c.Args = []string{"--at=$(IP)"}
	}))
	env := inside(plan).GetEnvironment().GetEnv()
	if ip, url := env["IP"].GetValue(), env["URL"].GetValue(); ip != agentv1.PodIPHere || url != "http://"+agentv1.PodIPHere+":80" {
		t.Errorf("IP = %q, URL = %q", ip, url)
	}
	if args := inside(plan).GetRun().GetArgs(); args[len(args)-1] != "--at="+agentv1.PodIPHere {
		t.Errorf("args = %q", args)
	}
}

func TestServiceLinks(t *testing.T) {
	pod := input(nil).Pod
	links := ServiceLinks(pod, objects().Services)
	if links["KUBERNETES_SERVICE_HOST"] != "10.43.0.1" || links["KUBERNETES_SERVICE_PORT_HTTPS"] != "443" {
		t.Errorf("default/kubernetes is not there without service links: %v", links)
	}
	if _, there := links["REDIS_MASTER_SERVICE_HOST"]; there {
		t.Error("a service link is there with enableServiceLinks false")
	}
	pod.Spec.EnableServiceLinks = nil
	links = ServiceLinks(pod, objects().Services)
	for name, want := range map[string]string{
		"REDIS_MASTER_SERVICE_HOST": "10.43.17.4", "REDIS_MASTER_SERVICE_PORT": "6379",
		"REDIS_MASTER_PORT": "tcp://10.43.17.4:6379", "REDIS_MASTER_PORT_6379_TCP": "tcp://10.43.17.4:6379",
		"REDIS_MASTER_PORT_6379_TCP_PROTO": "tcp", "REDIS_MASTER_PORT_6379_TCP_PORT": "6379", "REDIS_MASTER_PORT_6379_TCP_ADDR": "10.43.17.4",
	} {
		if links[name] != want {
			t.Errorf("%s = %q, want %q", name, links[name], want)
		}
	}
	for name := range links {
		if strings.HasPrefix(name, "FAR_") || strings.HasPrefix(name, "HEADLESS_") {
			t.Errorf("%s is there", name)
		}
	}
}

func TestTheCommandRunsThroughTheAgent(t *testing.T) {
	image := []string{"serve"}
	for _, c := range []struct {
		command, args []string
		policy        corev1.RestartPolicy
		messages      string
		want          []string
	}{
		{[]string{"sleep", "300"}, nil, "", "", []string{"exec", "--cwd=/", "--", "sleep", "300"}},
		{[]string{"/app"}, nil, corev1.RestartPolicyAlways, "", []string{"exec", "--cwd=/", "--", "/app"}}, // without the image's arguments
		{[]string{"/app", "-v"}, []string{"x"}, corev1.RestartPolicyNever, "/dev/termination-log", []string{"exec", "--cwd=/", "--hold=ended", "--message=/dev/termination-log", "--", "/app", "-v", "x"}},
		{nil, nil, corev1.RestartPolicyOnFailure, "", []string{"exec", "--cwd=/", "--hold=succeeded", "--", "/entry", "serve"}},
	} {
		in := input(func(pod *corev1.Pod, container *corev1.Container) {
			pod.Spec.RestartPolicy, container.Command, container.Args = c.policy, c.command, c.args
			container.TerminationMessagePath = c.messages
		})
		in.Image = &modelpb.ImageSays{Command: []string{"/entry"}, Args: image}
		run := inside(mustPlan(t, in)).GetRun()
		if !slices.Equal(run.GetCommand(), []string{AgentPath}) || !slices.Equal(run.GetArgs(), c.want) {
			t.Errorf("command %q args %q: got %q %q, want the agent with %q", c.command, c.args, run.GetCommand(), run.GetArgs(), c.want)
		}
	}
}

func TestWorkdir(t *testing.T) {
	for _, c := range []struct{ own, image, want string }{
		{"", "", "/"}, {"", "/data", "/data"}, {"/srv/", "/data", "/srv"}, {"app", "", "/app"},
	} {
		in := input(func(_ *corev1.Pod, container *corev1.Container) { container.WorkingDir = c.own })
		in.Image = &modelpb.ImageSays{Command: []string{"/entry", "--cwd=/no"}, Workdir: &c.image}
		machine := inside(mustPlan(t, in))
		if run := machine.GetRun(); run.GetWorkdir() != "/" || Workdir(run) != c.want {
			t.Errorf("%+v: init goes to %q and the agent to %q", c, run.GetWorkdir(), Workdir(run))
		}
		if config, ok := AgentConfig(&clusterpb.Placed{Inside: machine}); !ok || config.Workdir != c.want {
			t.Errorf("%+v: the agent makes %q", c, config.Workdir)
		}
	}
	old := &modelpb.Run{Command: []string{"/entry"}, Args: []string{"--cwd=/no"}, Workdir: proto.String("/srv")}
	if got := Workdir(old); got != "/srv" {
		t.Errorf("a command that does not run through the agent is in %q", got)
	}
}

func TestSecretInTheCommandIsWarnedOf(t *testing.T) {
	plan := mustPlan(t, input(func(_ *corev1.Pod, c *corev1.Container) {
		c.EnvFrom = []corev1.EnvFromSource{{SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "db"}}}}
		c.Args = []string{"--password=$(PASSWORD)"}
	}))
	if got := inside(plan).GetRun().GetArgs(); !reflect.DeepEqual(got, []string{"exec", "--cwd=/", "--", "/entry", "--password=hunter2"}) {
		t.Errorf("args = %q", got)
	}
	if text := strings.Join(plan.Warnings, "\n"); !strings.Contains(text, "PASSWORD") || strings.Contains(text, "hunter2") {
		t.Errorf("warnings = %q: want the variable's name, and not its value", text)
	}
}

// A volume in parts, at several places or only to be read is mounted out of sight and bound to its places.
func TestVolumesThatAreBound(t *testing.T) {
	empty := corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumMemory, SizeLimit: ptr(resource.MustParse("1Mi"))}}
	claim := corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data"}}
	app := corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: "app"}, Items: []corev1.KeyToPath{{Key: "MODE", Path: "mode"}}}}
	const at = agentv1.VolumesDir
	whole := agentv1.ConfigEmptyDir{Path: at + "/v", Memory: true, SizeBytes: 1 << 20}
	for _, c := range []struct {
		name   string
		source corev1.VolumeSource
		mounts []corev1.VolumeMount // of v, which has the source, and of app
		dirs   []agentv1.ConfigEmptyDir
		binds  []agentv1.ConfigBind
		disk   string // where the disk is
		file   string // where the file of app is
	}{
		{"whole, once and to write", empty, []corev1.VolumeMount{{Name: "v", MountPath: "/a/"}},
			[]agentv1.ConfigEmptyDir{{Path: "/a", Memory: true, SizeBytes: 1 << 20}}, nil, "", ""},
		{"at two places", empty, []corev1.VolumeMount{{Name: "v", MountPath: "/a/"}, {Name: "v", MountPath: "/b", SubPath: "x/y"}},
			[]agentv1.ConfigEmptyDir{whole}, []agentv1.ConfigBind{{Path: "/a", From: at + "/v"}, {Path: "/b", From: at + "/v", SubPath: "x/y"}}, "", ""},
		{"a part", empty, []corev1.VolumeMount{{Name: "v", MountPath: "/a", SubPathExpr: "$(MODE)-1"}},
			[]agentv1.ConfigEmptyDir{whole}, []agentv1.ConfigBind{{Path: "/a", From: at + "/v", SubPath: "prod-1"}}, "", ""},
		{"a subPath that is all of it", empty, []corev1.VolumeMount{{Name: "v", MountPath: "/a", SubPath: "./"}},
			[]agentv1.ConfigEmptyDir{{Path: "/a", Memory: true, SizeBytes: 1 << 20}}, nil, "", ""},
		{"a part of a disk", claim, []corev1.VolumeMount{{Name: "v", MountPath: "/var/lib/postgresql/data", SubPath: "pg"}},
			nil, []agentv1.ConfigBind{{Path: "/var/lib/postgresql/data", From: at + "/v", SubPath: "pg", Disk: true}}, at + "/v", ""},
		{"a disk to read", claim, []corev1.VolumeMount{{Name: "v", MountPath: "/d", ReadOnly: true}},
			nil, []agentv1.ConfigBind{{Path: "/d", From: at + "/v", Disk: true, ReadOnly: true}}, at + "/v", ""},
		{"files inside another volume", claim, []corev1.VolumeMount{{Name: "app", MountPath: "/d/conf"}, {Name: "v", MountPath: "/d"}},
			nil, []agentv1.ConfigBind{{Path: "/d/conf", From: filesOf("/d/conf"), ReadOnly: true}}, "/d", filesOf("/d/conf") + "/mode"},
		{"one file inside another volume", claim, []corev1.VolumeMount{{Name: "v", MountPath: "/d"}, {Name: "app", MountPath: "/d/mode.txt", SubPath: "mode"}},
			nil, []agentv1.ConfigBind{{Path: "/d/mode.txt", From: filesOf("/d/mode.txt"), SubPath: "file", ReadOnly: true}}, "/d", filesOf("/d/mode.txt") + "/file"},
		{"files beside another volume", claim, []corev1.VolumeMount{{Name: "app", MountPath: "/data"}, {Name: "v", MountPath: "/d"}},
			nil, []agentv1.ConfigBind{{Path: "/data", From: filesOf("/data"), ReadOnly: true}}, "/d", filesOf("/data") + "/mode"},
		{"a disk inside files", claim, []corev1.VolumeMount{{Name: "app", MountPath: "/etc/app"}, {Name: "v", MountPath: "/etc/app/d"}},
			nil, []agentv1.ConfigBind{{Path: "/etc/app", From: filesOf("/etc/app"), ReadOnly: true}, {Path: "/etc/app/d", From: at + "/v", Disk: true}}, at + "/v", filesOf("/etc/app") + "/mode"},
		{"an emptyDir inside files, by another name", empty, []corev1.VolumeMount{{Name: "app", MountPath: "/run/app"}, {Name: "v", MountPath: "/var/run/app/d"}},
			[]agentv1.ConfigEmptyDir{whole}, []agentv1.ConfigBind{{Path: "/run/app", From: filesOf("/run/app"), ReadOnly: true}, {Path: "/var/run/app/d", From: at + "/v"}}, "", filesOf("/run/app") + "/mode"},
		{"files over what the machine needs", empty, []corev1.VolumeMount{{Name: "app", MountPath: "/etc"}}, nil, nil, "", "/etc/mode"},
		{"one file over the image's", empty, []corev1.VolumeMount{{Name: "app", MountPath: "/etc/app/mode", SubPath: "mode"}}, nil, nil, "", "/etc/app/mode"},
	} {
		t.Run(c.name, func(t *testing.T) {
			plan := mustPlan(t, input(func(p *corev1.Pod, k *corev1.Container) {
				p.Spec.Volumes, k.VolumeMounts = []corev1.Volume{{Name: "v", VolumeSource: c.source}, {Name: "app", VolumeSource: app}}, c.mounts
				k.Env = []corev1.EnvVar{{Name: "MODE", Value: "prod"}}
			}))
			if !reflect.DeepEqual(plan.Agent.EmptyDirs, c.dirs) {
				t.Errorf("dirs %+v, want %+v", plan.Agent.EmptyDirs, c.dirs)
			}
			if !reflect.DeepEqual(plan.Agent.Binds, c.binds) {
				t.Errorf("binds %+v, want %+v", plan.Agent.Binds, c.binds)
			}
			version := agentv1.ConfigVersion
			if len(c.binds) > 0 {
				version = agentv1.ConfigVersionBinds
			}
			if plan.Agent.Version != version {
				t.Errorf("version %d, want %d", plan.Agent.Version, version)
			}
			disk, file := "", ""
			for _, d := range plan.request.GetDevices() {
				if b := d.GetBlock(); b != nil {
					disk = b.GetMountAt()
				}
			}
			for _, f := range inside(plan).GetEnvironment().GetFiles() {
				file = f.GetPath()
			}
			if disk != c.disk || file != c.file {
				t.Errorf("the disk is at %q and the file at %q, want %q and %q", disk, file, c.disk, c.file)
			}
		})
	}
}

func TestVolumes(t *testing.T) {
	db := corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "db", DefaultMode: ptr(int32(0o400))}}
	app := func(items ...corev1.KeyToPath) corev1.VolumeSource {
		return corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: "app"}, Items: items}}
	}
	claim := corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data"}}
	empty := corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}
	mount := func(at string) []corev1.VolumeMount { return []corev1.VolumeMount{{Name: "v", MountPath: at}} }
	sub := func(at, sub string) []corev1.VolumeMount {
		return []corev1.VolumeMount{{Name: "v", MountPath: at, SubPath: sub}}
	}

	for _, c := range []struct {
		name   string
		source corev1.VolumeSource
		mounts []corev1.VolumeMount
		files  map[string]string // path to store/entry:mode
		disks  map[string]string // path to disk
		dirs   []string
	}{
		{"secret", db, mount("/etc/db/"), map[string]string{filesOf("/etc/db") + "/PASSWORD": secretStore + "/PASSWORD:400", filesOf("/etc/db") + "/USER": secretStore + "/USER:400"}, nil, nil},
		{"config map, binary data too", app(), mount("/etc/app"), map[string]string{
			filesOf("/etc/app") + "/MODE": configStore + "/MODE:644", filesOf("/etc/app") + "/app.yaml": configStore + "/app.yaml:644", filesOf("/etc/app") + "/blob": configStore + "/blob:644"}, nil, nil},
		{"items and their modes", app(corev1.KeyToPath{Key: "MODE", Path: "a/b/mode", Mode: ptr(int32(0o600))}), mount("/c"), map[string]string{filesOf("/c") + "/a/b/mode": configStore + "/MODE:600"}, nil, nil},
		{"subPath of one file", app(), sub("/etc/app.yaml", "app.yaml"), map[string]string{"/etc/app.yaml": configStore + "/app.yaml:644"}, nil, nil},
		{"subPath of a directory", app(corev1.KeyToPath{Key: "MODE", Path: "a/b/mode"}, corev1.KeyToPath{Key: "blob", Path: "ax"}), sub("/c", "a"), map[string]string{"/c/b/mode": configStore + "/MODE:644"}, nil, nil},
		{"mounted twice", db, []corev1.VolumeMount{{Name: "v", MountPath: "/a", SubPath: "USER"}, {Name: "v", MountPath: "/b", SubPath: "USER"}}, map[string]string{"/a": secretStore + "/USER:400", "/b": secretStore + "/USER:400"}, nil, nil},
		{"optional and not there", corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "nope", Optional: ptr(true)}}, mount("/s"), nil, nil, nil},
		{"claim", claim, mount("/data"), nil, map[string]string{"/data": "dsk_data"}, nil},
		{"emptyDir", empty, mount("/cache"), nil, nil, []string{"/cache"}},
		{"not mounted", db, nil, nil, nil, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			plan := mustPlan(t, input(func(p *corev1.Pod, k *corev1.Container) {
				p.Spec.Volumes, k.VolumeMounts = []corev1.Volume{{Name: "v", VolumeSource: c.source}}, c.mounts
			}))
			files := map[string]string{}
			for _, f := range inside(plan).GetEnvironment().GetFiles() {
				files[f.GetPath()] = f.GetSecret().GetStore() + "/" + f.GetSecret().GetName() + ":" + octal(f.GetMode())
			}
			disks := map[string]string{}
			for _, d := range plan.request.GetDevices() {
				if b := d.GetBlock(); b != nil {
					disks[b.GetMountAt()] = b.GetDisk()
				}
			}
			var dirs []string
			for _, d := range plan.Agent.EmptyDirs {
				dirs = append(dirs, d.Path)
			}
			if len(files)+len(c.files) > 0 && !reflect.DeepEqual(files, c.files) {
				t.Errorf("files %q, want %q", files, c.files)
			}
			if len(disks)+len(c.disks) > 0 && !reflect.DeepEqual(disks, c.disks) {
				t.Errorf("disks %q, want %q", disks, c.disks)
			}
			if !reflect.DeepEqual(dirs, c.dirs) {
				t.Errorf("dirs %q, want %q", dirs, c.dirs)
			}
		})
	}

	for _, c := range []struct {
		name    string
		source  corev1.VolumeSource
		mounts  []corev1.VolumeMount
		reason  string
		text    string
		waiting bool
	}{
		{"hostPath", corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: "/"}}, nil, ReasonHostPath, "hostPath", false},
		{"nfs", corev1.VolumeSource{NFS: &corev1.NFSVolumeSource{}}, nil, ReasonUnsupported, "kind", false},
		{"secret not there, even when not mounted", corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "nope"}}, nil, ReasonConfig, `secret "nope" not found`, true},
		{"key not there", app(corev1.KeyToPath{Key: "K", Path: "k"}), mount("/c"), ReasonConfig, "non-existent key K", true},
		{"emptyDir at /run in part", empty, sub("/run", "x"), ReasonUnsupported, "only be mounted whole", false},
		{"claim with a subPath out of it", claim, sub("/d", "a/../../x"), ReasonConfig, "leaves the volume", false},
		{"claim with no disk", corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "new"}}, mount("/d"), ReasonConfig, "no disk yet", true},
		{"subPath not in the volume", app(), sub("/d", "x"), ReasonConfig, "is not in volume", false},
		{"subPath out of the volume", app(), sub("/d", "../x"), ReasonConfig, "leaves the volume", false},
		{"relative mount path", app(), mount("etc"), ReasonUnsupported, "not absolute", false},
	} {
		t.Run("refused: "+c.name, func(t *testing.T) {
			_, err := New(input(func(p *corev1.Pod, k *corev1.Container) {
				p.Spec.Volumes, k.VolumeMounts = []corev1.Volume{{Name: "v", VolumeSource: c.source}}, c.mounts
			}))
			wantError(t, err, c.reason, c.text, c.waiting)
		})
	}
}

func octal(mode uint32) string {
	digits := ""
	for ; mode > 0; mode /= 8 {
		digits = string(rune('0'+mode%8)) + digits
	}
	return digits
}

func TestUser(t *testing.T) {
	for _, c := range []struct {
		name      string
		image     string
		pod       *corev1.PodSecurityContext
		container *corev1.SecurityContext
		want      string
		refused   string
	}{
		{"the image's", "nginx", nil, nil, "nginx", ""},
		{"nobody says", "", nil, nil, "", ""},
		{"the pod's", "nginx", &corev1.PodSecurityContext{RunAsUser: ptr(int64(1000))}, nil, "1000", ""},
		{"the container's wins", "", &corev1.PodSecurityContext{RunAsUser: ptr(int64(1000)), RunAsGroup: ptr(int64(5))}, &corev1.SecurityContext{RunAsUser: ptr(int64(7))}, "7:5", ""},
		{"a group alone", "", nil, &corev1.SecurityContext{RunAsGroup: ptr(int64(5))}, "0:5", ""},
		{"not root, and is not", "101", nil, &corev1.SecurityContext{RunAsNonRoot: ptr(true)}, "101", ""},
		{"not root, and nobody says", "", nil, &corev1.SecurityContext{RunAsNonRoot: ptr(true)}, "", "run as root"},
		{"not root, and is 0", "0:0", nil, &corev1.SecurityContext{RunAsNonRoot: ptr(true)}, "", "run as root"},
		{"not root, and is a name", "nginx", nil, &corev1.SecurityContext{RunAsNonRoot: ptr(true)}, "", "non-numeric"},
	} {
		t.Run(c.name, func(t *testing.T) {
			pod := &corev1.Pod{Spec: corev1.PodSpec{SecurityContext: c.pod, Containers: []corev1.Container{{SecurityContext: c.container}}}}
			got, err := User(pod, &pod.Spec.Containers[0], &modelpb.ImageSays{User: &c.image})
			if c.refused != "" {
				wantError(t, err, ReasonConfig, c.refused, false)
			} else if err != nil || got != c.want {
				t.Errorf("User = %q, %v; want %q", got, err, c.want)
			}
		})
	}
}

func TestSupported(t *testing.T) {
	for name, change := range map[string]func(p *corev1.Pod, c *corev1.Container){
		"host network": func(p *corev1.Pod, _ *corev1.Container) { p.Spec.HostNetwork = true },
		"host pid":     func(p *corev1.Pod, _ *corev1.Container) { p.Spec.HostPID = true },
		"windows":      func(p *corev1.Pod, _ *corev1.Container) { p.Spec.OS = &corev1.PodOS{Name: corev1.Windows} },
		"host port":    func(_ *corev1.Pod, c *corev1.Container) { c.Ports = []corev1.ContainerPort{{HostPort: 80}} },
		"raw block":    func(_ *corev1.Pod, c *corev1.Container) { c.VolumeDevices = make([]corev1.VolumeDevice, 1) },
	} {
		t.Run(name, func(t *testing.T) {
			_, err := New(input(change))
			wantError(t, err, ReasonUnsupported, "", false)
		})
	}
}

func TestDNS(t *testing.T) {
	cluster := input(nil).Cluster
	for _, c := range []struct {
		name   string
		policy corev1.DNSPolicy
		config *corev1.PodDNSConfig
		want   string
	}{
		{"ClusterFirst", "", nil, `{"nameservers":["10.43.0.10"],"search":["shop.svc.cluster.local","svc.cluster.local","cluster.local"],"options":["ndots:5"]}`},
		{"Default", corev1.DNSDefault, nil, `{"useMachine":true}`},
		{"None", corev1.DNSNone, &corev1.PodDNSConfig{Nameservers: []string{"1.1.1.1"}, Options: []corev1.PodDNSConfigOption{{Name: "rotate"}}}, `{"nameservers":["1.1.1.1"],"options":["rotate"]}`},
		{"an option replaces its like", corev1.DNSClusterFirst, &corev1.PodDNSConfig{Searches: []string{"cluster.local", "corp"}, Options: []corev1.PodDNSConfigOption{{Name: "ndots", Value: ptr("2")}}},
			`{"nameservers":["10.43.0.10"],"search":["shop.svc.cluster.local","svc.cluster.local","cluster.local","corp"],"options":["ndots:2"]}`},
	} {
		t.Run(c.name, func(t *testing.T) {
			pod := input(func(p *corev1.Pod, _ *corev1.Container) { p.Spec.DNSPolicy, p.Spec.DNSConfig = c.policy, c.config }).Pod
			got, _ := json.Marshal(DNS(pod, cluster))
			if string(got) != c.want {
				t.Errorf("got  %s\nwant %s", got, c.want)
			}
		})
	}
}

func TestRequestNeedsEveryStore(t *testing.T) {
	plan := mustPlan(t, input(func(p *corev1.Pod, c *corev1.Container) {
		c.EnvFrom = []corev1.EnvFromSource{{SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "db"}}}}
	}))
	if _, err := plan.Request(nil); err == nil || !strings.Contains(err.Error(), secretStore) {
		t.Errorf("error = %v, want one that names %s", err, secretStore)
	}
	ids := map[string]string{secretStore: "sto_1"}
	for range 2 { // the plan is not used up
		request, err := plan.Request(ids)
		if err != nil {
			t.Fatal(err)
		}
		if got := request.GetStart().GetOci().GetInside().GetEnvironment().GetEnv()["USER"].GetSecret().GetStore(); got != "sto_1" {
			t.Errorf("store = %q", got)
		}
	}
}

// Each testdata/*.pod.yaml is a pod as the API server hands it over; the golden file beside it is
// all the plan says.
func TestCreateRequestGolden(t *testing.T) {
	pods, err := filepath.Glob("testdata/*.pod.yaml")
	if err != nil || len(pods) == 0 {
		t.Fatalf("no pods: %v", err)
	}
	for _, file := range pods {
		name := strings.TrimSuffix(filepath.Base(file), ".pod.yaml")
		t.Run(name, func(t *testing.T) {
			text, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			in := input(nil)
			in.Pod = &corev1.Pod{}
			if err := yaml.UnmarshalStrict(text, in.Pod); err != nil {
				t.Fatal(err)
			}
			plan := mustPlan(t, in)
			ids := map[string]string{}
			stores := map[string][]string{}
			for _, s := range plan.Stores {
				ids[s.Name] = "sto_of_" + s.Name
				for key := range s.Data {
					stores[s.Name] = append(stores[s.Name], key)
				}
				if err := s.Labels.Validate(); err != nil {
					t.Error(err)
				}
			}
			request, err := plan.Request(ids)
			if err != nil {
				t.Fatal(err)
			}
			raw, err := protojson.Marshal(request)
			if err != nil {
				t.Fatal(err)
			}
			// protojson varies its spaces on purpose, so the text goes through encoding/json.
			var plain any
			if err := json.Unmarshal(raw, &plain); err != nil {
				t.Fatal(err)
			}
			for _, keys := range stores {
				slices.Sort(keys)
			}
			got, err := json.MarshalIndent(map[string]any{"request": plain, "stores": stores, "tokens": plan.Tokens, "warnings": plan.Warnings}, "", "  ")
			if err != nil {
				t.Fatal(err)
			}
			got = append(got, '\n')
			golden := filepath.Join("testdata", name+".request.json")
			if *update {
				if err := os.WriteFile(golden, got, 0o644); err != nil {
					t.Fatal(err)
				}
			}
			want, err := os.ReadFile(golden)
			if err != nil {
				t.Fatal(err)
			}
			if string(got) != string(want) {
				t.Errorf("differs from %s; run with -update and look at the diff\n%s", golden, got)
			}
		})
	}
}

// The agent ends the container's run when a probe fails, so it is told the stop signal also in a pod with one container,
// and what in /tmp and /run is a volume's although nothing is mounted there.
func TestWhatARestartInTheMachineNeeds(t *testing.T) {
	file := func(name string) corev1.Volume {
		return corev1.Volume{Name: name, VolumeSource: corev1.VolumeSource{DownwardAPI: &corev1.DownwardAPIVolumeSource{
			Items: []corev1.DownwardAPIVolumeFile{{Path: "labels", FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.labels"}}}}}}
	}
	for _, c := range []struct {
		name   string
		change func(*corev1.Pod)
		signal string
	}{
		{"the image's", nil, "SIGWINCH"},
		{"the container's", func(p *corev1.Pod) {
			p.Spec.OS = &corev1.PodOS{Name: corev1.Linux}
			p.Spec.Containers[0].Lifecycle = &corev1.Lifecycle{StopSignal: ptr(corev1.SIGQUIT)}
		}, "SIGQUIT"},
	} {
		in := input(func(p *corev1.Pod, k *corev1.Container) {
			p.Spec.Volumes = []corev1.Volume{file("about")}
			for _, at := range []string{"/tmp/labels", "/var/run/labels", "/etc/labels"} {
				k.VolumeMounts = append(k.VolumeMounts, corev1.VolumeMount{Name: "about", MountPath: at, SubPath: "labels"})
			}
			if c.change != nil {
				c.change(p)
			}
		})
		in.Image.StopSignal = ptr("SIGWINCH")
		plan := mustPlan(t, in)
		if plan.Agent.StopSignal != c.signal {
			t.Errorf("%s: the agent is told %q", c.name, plan.Agent.StopSignal)
		}
		if want := []string{"/tmp/labels", "/var/run/labels"}; !slices.Equal(plan.Agent.Loose, want) {
			t.Errorf("the agent is told that %q are volumes', want %q", plan.Agent.Loose, want)
		}
	}
}

// A volume over all of /run is written there as well, among what the machine needs.
func TestAVolumeOverRunIsNotEmptied(t *testing.T) {
	plan := mustPlan(t, input(func(p *corev1.Pod, k *corev1.Container) {
		p.Spec.Volumes = []corev1.Volume{{Name: "app", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: "app"}}}}}
		k.VolumeMounts = []corev1.VolumeMount{{Name: "app", MountPath: "/run"}}
	}))
	if !slices.Equal(plan.Agent.Loose, []string{"/run"}) {
		t.Errorf("the agent is told of %q", plan.Agent.Loose)
	}
}
