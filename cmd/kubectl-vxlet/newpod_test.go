package main

import (
	"maps"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/yaml"

	"github.com/Manuel-dev01/vxlet/internal/mapping"
	"github.com/Manuel-dev01/vxlet/internal/state"
)

func fromYAML[T any](t *testing.T, text string) *T {
	t.Helper()
	into := new(T)
	if err := yaml.UnmarshalStrict([]byte(text), into); err != nil {
		t.Fatal(err)
	}
	return into
}

// source has all that must not get into a fork, and of each kind something that must.
const source = `
metadata:
  name: db-0
  generateName: db-
  namespace: shop
  uid: 0b5e6f0a-7a35-4e1a-9d7f-0a4b6f1c2d3e
  resourceVersion: "812"
  generation: 3
  creationTimestamp: "2026-12-23T10:00:00Z"
  finalizers: [batch.kubernetes.io/job-tracking]
  ownerReferences:
  - {apiVersion: apps/v1, kind: StatefulSet, name: db, uid: 11111111-2222-3333-4444-555555555555, controller: true, blockOwnerDeletion: true}
  managedFields:
  - {manager: kube-controller-manager, operation: Update, apiVersion: v1}
  labels: {app: db}
  annotations:
    example.com/team: shop
    vxlet.dev/on-fork: /reconnect
    vxlet.dev/scale: fork
    vxlet.dev/warmup: /warm
    vxlet.dev/idle-after: 10m
    vxlet.dev/move-to: worker-1
    vxlet.dev/forked-from: db-9
    vxlet.dev/fork-of: db-9
    batch.kubernetes.io/job-completion-index: "0"
    kubectl.kubernetes.io/last-applied-configuration: '{}'
spec:
  nodeName: virtax-amd64
  hostname: db-0
  subdomain: db
  hostnameOverride: db-0
  priority: 1000
  priorityClassName: high
  preemptionPolicy: PreemptLowerPriority
  runtimeClassName: vm
  overhead: {memory: 10Mi}
  schedulingGroup: {podGroupName: gang}
  evictionResponders: [{name: example.com/drain}]
  serviceAccountName: db
  serviceAccount: db
  restartPolicy: Always
  tolerations:
  - {key: node.kubernetes.io/not-ready, operator: Exists, effect: NoExecute, tolerationSeconds: 300}
  containers:
  - name: db
    image: postgres:18
    env: [{name: PGDATA, value: /data}]
    volumeMounts:
    - {name: scratch, mountPath: /tmp}
    - {name: kube-api-access-x7k2p, mountPath: /var/run/secrets/kubernetes.io/serviceaccount, readOnly: true}
    - {name: kube-api-access-notes, mountPath: /notes}
  ephemeralContainers:
  - {name: debugger, image: busybox}
  volumes:
  - {name: scratch, emptyDir: {}}
  - name: kube-api-access-x7k2p
    projected:
      sources: [{serviceAccountToken: {path: token, expirationSeconds: 3607}}]
  - {name: kube-api-access-notes, configMap: {name: notes}}
status:
  phase: Running
  podIP: 10.64.0.9
`

const forked = `
metadata:
  name: probe
  namespace: shop
  labels: {tier: data}
  annotations:
    example.com/team: shop
    vxlet.dev/on-fork: /reconnect
    vxlet.dev/fork-of: db-0
spec:
  nodeName: virtax-amd64
  priorityClassName: high
  runtimeClassName: vm
  serviceAccountName: db
  serviceAccount: db
  restartPolicy: Always
  tolerations:
  - {key: node.kubernetes.io/not-ready, operator: Exists, effect: NoExecute, tolerationSeconds: 300}
  containers:
  - name: db
    image: postgres:18
    env: [{name: PGDATA, value: /data}]
    volumeMounts:
    - {name: scratch, mountPath: /tmp}
    - {name: kube-api-access-notes, mountPath: /notes}
  volumes:
  - {name: scratch, emptyDir: {}}
  - {name: kube-api-access-notes, configMap: {name: notes}}
`

func TestForkOf(t *testing.T) {
	of, want := fromYAML[corev1.Pod](t, source), fromYAML[corev1.Pod](t, forked)
	before := of.DeepCopy()
	got := forkOf(of, "probe", map[string]string{"tier": "data"})
	if !equality.Semantic.DeepEqual(got, want) {
		text, _ := yaml.Marshal(got)
		t.Errorf("the fork is\n%s\nand should be\n%s", text, forked)
	}
	if !equality.Semantic.DeepEqual(of, before) {
		t.Error("the source itself is changed")
	}
}

// The plugin does not import mapping, which brings all of virtax's API with it.
func TestOnForkIsTheAgents(t *testing.T) {
	if annotationOnFork != mapping.AnnotationOnFork {
		t.Errorf("the plugin keeps %s, and vxlet reads %s", annotationOnFork, mapping.AnnotationOnFork)
	}
}

func by(t *testing.T, kind, text string) selector {
	t.Helper()
	is, err := metav1.ParseToLabelSelector(text)
	if err != nil {
		t.Fatal(err)
	}
	s, err := metav1.LabelSelectorAsSelector(is)
	if err != nil {
		t.Fatal(err)
	}
	return selector{kind, "one", s}
}

func TestForkLabels(t *testing.T) {
	type set = map[string]string
	for _, c := range []struct {
		name      string
		source    set
		selectors []selector
		want      set
		note, err string
	}{
		{"no labels", nil, nil, nil, "", ""},
		{"nothing selects", set{"app": "web", "vxlet.dev/run": "r1"}, nil, set{"app": "web", "vxlet.dev/run": "r1"}, "", ""},
		{"a Service", set{"app": "web", "team": "shop"}, []selector{by(t, "service", "app=web")}, set{"team": "shop"}, "", ""},
		{"a Service by several labels", set{"app": "web", "tier": "front", "team": "shop"},
			[]selector{by(t, "service", "app=web,tier=front")}, set{"team": "shop"}, "", ""},
		{"several Services", set{"app": "web", "tier": "front", "team": "shop"},
			[]selector{by(t, "service", "app=web"), by(t, "service", "tier=front")}, set{"team": "shop"}, "", ""},
		{"a Service that selects others by the same label", set{"app": "web", "team": "shop"},
			[]selector{by(t, "service", "app=db")}, set{"team": "shop"}, "", ""},
		{"a Service without a selector", set{"app": "web"}, []selector{{"service", "one", labels.Nothing()}}, set{"app": "web"}, "", ""},
		{"a ReplicaSet by expressions", set{"app": "web", "canary": "yes", "team": "shop"},
			[]selector{by(t, "replicaset", "app in (web,api),canary")}, set{"team": "shop"}, "", ""},
		{"a label that keeps the pod out stays", set{"app": "web", "team": "shop"},
			[]selector{by(t, "replicaset", "app=web,team notin (ops)")}, set{"team": "shop"}, "", ""},
		{"the controllers' own", set{
			"pod-template-hash": "7d9f", "controller-revision-hash": "db-5", "pod-template-generation": "2",
			"statefulset.kubernetes.io/pod-name": "db-0", "apps.kubernetes.io/pod-index": "0",
			"batch.kubernetes.io/job-name": "j", "batch.kubernetes.io/controller-uid": "u", "job-name": "j", "controller-uid": "u",
			"app.kubernetes.io/name": "db",
		}, nil, set{"app.kubernetes.io/name": "db"}, "", ""},
		{"a workload that selects what has no label", set{"app": "web"},
			[]selector{by(t, "replicaset", "!stable")}, nil, "", "replicaset/one selects the pods with \"!stable\""},
		{"one that matches since a Service's label went", set{"app": "web", "stable": "yes"},
			[]selector{by(t, "replicaset", "stable notin (yes)"), by(t, "service", "stable=yes")}, nil, "", "replicaset/one"},
		{"a budget by a label", set{"app": "web", "team": "shop"}, []selector{by(t, kindBudget, "app=web")}, set{"team": "shop"}, "", ""},
		{"a budget for all pods", set{"app": "web"}, []selector{{kindBudget, "one", labels.Everything()}},
			set{"app": "web"}, "poddisruptionbudget/one selects every pod", ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			before := maps.Clone(c.source)
			got, notes, err := forkLabels(c.source, c.selectors)
			if c.err != "" {
				if err == nil || !strings.Contains(err.Error(), c.err) {
					t.Errorf("the error is %v, want one with %q", err, c.err)
				}
				return
			}
			if err != nil || !maps.Equal(got, c.want) {
				t.Errorf("got %v, %v, want %v", got, err, c.want)
			}
			if note := strings.Join(notes, "\n"); (note != "") != (c.note != "") || !strings.Contains(note, c.note) {
				t.Errorf("the notes are %q, want %q", note, c.note)
			}
			if !maps.Equal(c.source, before) {
				t.Error("the source's labels are changed")
			}
		})
	}
}

func TestForkable(t *testing.T) {
	for _, c := range []struct {
		name   string
		change func(*corev1.Pod)
		err    string // empty when it can be forked
	}{
		{"as it is", func(*corev1.Pod) {}, ""},
		{"arm64", func(p *corev1.Pod) { p.Spec.NodeName = "virtax-arm64" }, ""},
		{"not on a node", func(p *corev1.Pod) { p.Spec.NodeName, p.Status.Phase = "", corev1.PodPending }, "is Pending, and has to be Running"},
		{"new", func(p *corev1.Pod) { p.Spec.NodeName, p.Status.Phase = "", "" }, "is Pending"},
		{"starting", func(p *corev1.Pod) { p.Status.Phase = corev1.PodPending }, "is Pending"},
		{"over", func(p *corev1.Pod) { p.Status.Phase = corev1.PodSucceeded }, "is Succeeded"},
		{"going", func(p *corev1.Pod) { p.DeletionTimestamp = &metav1.Time{} }, "is being deleted"},
		{"on another node", func(p *corev1.Pod) { p.Spec.NodeName = "kind-worker" }, "kind-worker, which is not vxlet's"},
		{"crashing", func(p *corev1.Pod) {
			p.Status.ContainerStatuses[0].State = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}}
		}, "does not run now (CrashLoopBackOff)"},
		{"with a claim", func(p *corev1.Pod) {
			p.Spec.Volumes = append(p.Spec.Volumes, corev1.Volume{Name: "data", VolumeSource: corev1.VolumeSource{
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data-db-0"}}})
		}, "PersistentVolumeClaim data-db-0"},
		{"with an ephemeral volume", func(p *corev1.Pod) {
			p.Spec.Volumes = append(p.Spec.Volumes, corev1.Volume{Name: "work", VolumeSource: corev1.VolumeSource{Ephemeral: &corev1.EphemeralVolumeSource{}}})
		}, "ephemeral volume work"},
		{"with an image volume", func(p *corev1.Pod) {
			p.Spec.Volumes = append(p.Spec.Volumes, corev1.Volume{Name: "model", VolumeSource: corev1.VolumeSource{Image: &corev1.ImageVolumeSource{Reference: "files:1"}}})
		}, "image volume model"},
	} {
		t.Run(c.name, func(t *testing.T) {
			pod := fromYAML[corev1.Pod](t, source)
			pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "db", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}}
			c.change(pod)
			err := forkable(pod)
			if (err != nil) != (c.err != "") || err != nil && !strings.Contains(err.Error(), c.err) {
				t.Errorf("got %v, want %q", err, c.err)
			}
		})
	}
}

func TestForkName(t *testing.T) {
	for _, c := range []struct{ source, begins string }{
		{"web-0", "web-0-fork-"},
		{strings.Repeat("a", 52), strings.Repeat("a", 52) + "-fork-"},
		{strings.Repeat("a", 53), strings.Repeat("a", 52) + "-fork-"},
		{strings.Repeat("a", 51) + "-b", strings.Repeat("a", 51) + "-fork-"}, // not two dashes
		{strings.Repeat("a", 50) + ".-b", strings.Repeat("a", 50) + "-fork-"},
		{strings.Repeat("a", 253), strings.Repeat("a", 52) + "-fork-"},
	} {
		name := forkName(c.source)
		if !strings.HasPrefix(name, c.begins) || len(name) != len(c.begins)+5 || len(name) > maxHostname {
			t.Errorf("a fork of %s is %s, want %s and 5 more", c.source, name, c.begins)
		}
		if wrong := validation.IsDNS1123Subdomain(name); len(wrong) > 0 {
			t.Errorf("%s: %q", name, wrong)
		}
	}
	if one, other := forkName("web"), forkName("web"); one == other {
		t.Error("two forks have one name")
	}
}

func TestNotReady(t *testing.T) {
	waiting := func(reason, message string) corev1.PodStatus {
		return corev1.PodStatus{Phase: corev1.PodPending, ContainerStatuses: []corev1.ContainerStatus{
			{State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: reason, Message: message}}}}}
	}
	for _, c := range []struct {
		status corev1.PodStatus
		want   string
	}{
		{corev1.PodStatus{}, "Pending"},
		{waiting("ErrImagePull", "no such image"), "ErrImagePull: no such image"},
		{waiting("ContainerCreating", ""), "ContainerCreating"},
		{waiting("", ""), "Pending"},
		{corev1.PodStatus{Phase: corev1.PodFailed, Reason: "Evicted", Message: "out of memory"}, "Evicted: out of memory"},
		{corev1.PodStatus{Phase: corev1.PodFailed, ContainerStatuses: []corev1.ContainerStatus{
			{State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 3}}}}}, "Terminated: exit code 3"},
		{corev1.PodStatus{Phase: corev1.PodRunning, ContainerStatuses: []corev1.ContainerStatus{
			{Started: ptr.To(true), State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}}}, "it runs, and its readiness probe has not succeeded"},
	} {
		if got := notReady(&corev1.Pod{Status: c.status}); got != c.want {
			t.Errorf("got %q, want %q", got, c.want)
		}
	}
}

// What the plugin asks with is what vxlet reads.
func TestForkIsAsked(t *testing.T) {
	fork := forkOf(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "web-0"}}, "x", nil)
	if fork.Annotations[state.AnnotationForkOf] != "web-0" {
		t.Errorf("the annotations are %v", fork.Annotations)
	}
}
