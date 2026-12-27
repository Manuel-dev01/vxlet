package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	kubetesting "k8s.io/client-go/testing"

	"github.com/Manuel-dev01/vxlet/internal/report"
	"github.com/Manuel-dev01/vxlet/internal/state"
)

// rig runs command lines against a fake Kubernetes API. The kubeconfig's context has the namespace shop.
type rig struct {
	t              *testing.T
	kube           *fake.Clientset
	stdout, stderr string
}

func newRig(t *testing.T, objects ...runtime.Object) *rig {
	return &rig{t: t, kube: fake.NewClientset(objects...)}
}

func (r *rig) run(line ...string) int {
	var stdout, stderr bytes.Buffer
	code := run(context.Background(), line, func(string, string) (kubernetes.Interface, string, error) { return r.kube, "shop", nil }, &stdout, &stderr)
	r.stdout, r.stderr = stdout.String(), stderr.String()
	return code
}

// want runs a command line and checks how it ends, and that each text is in what it says.
func (r *rig) want(code int, stdout, stderr string, line ...string) {
	r.t.Helper()
	if got := r.run(line...); got != code || !strings.Contains(r.stdout, stdout) || !strings.Contains(r.stderr, stderr) {
		r.t.Errorf("%q ended with %d, want %d\nstdout %q, want %q\nstderr %q, want %q", line, got, code, r.stdout, stdout, r.stderr, stderr)
	}
}

func (r *rig) pods() []corev1.Pod {
	r.t.Helper()
	list, err := r.kube.CoreV1().Pods("shop").List(context.Background(), metav1.ListOptions{})
	if err != nil {
		r.t.Fatal(err)
	}
	return list.Items
}

// web is a pod of a Deployment, on vxlet and ready.
func web() *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "shop", Name: "web-0", UID: "uid-web-0", ResourceVersion: "7",
			Labels: map[string]string{"app": "web", "tier": "front", "part": "job", "guard": "yes", "team": "shop", "pod-template-hash": "7d9f"},
		},
		Spec: corev1.PodSpec{NodeName: "virtax-amd64", Containers: []corev1.Container{{Name: "web", Image: "nginx"}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, ContainerStatuses: []corev1.ContainerStatus{
			{Name: "web", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}}},
	}
}

func TestCommandLine(t *testing.T) {
	broken := func(string, string) (kubernetes.Interface, string, error) {
		return nil, "", errors.New("no cluster was to be asked")
	}
	for _, c := range []struct {
		name           string
		args           []string
		code           int
		stdout, stderr string
	}{
		{"nothing", nil, 2, "", "points"},
		{"help", []string{"help"}, 0, "points", ""},
		{"--help", []string{"--help"}, 0, "points", ""},
		{"help of a command", []string{"help", "move"}, 0, "", "kubectl vxlet move pod/<name> --to <worker> [flags]"},
		{"a command's help", []string{"fork", "--help"}, 0, "", "-timeout"},
		{"unknown command", []string{"forks"}, 2, "", `no command "forks"`},
		{"flags first", []string{"-n", "shop", "status"}, 2, "", "the command comes before its flags"},
		{"version", []string{"version"}, 0, "kubectl-vxlet dev", ""},
		{"version of what", []string{"version", "x"}, 2, "", "takes no arguments"},
		{"unknown flag", []string{"status", "--wide"}, 2, "", "-wide"},
		{"no pod", []string{"fork"}, 2, "", "takes one pod"},
		{"two pods", []string{"fork", "a", "b"}, 2, "", "was given 2"},
		{"no name", []string{"fork", "pod/"}, 2, "", "names no pod"},
		{"another kind", []string{"fork", "deploy/web"}, 2, "", "deploy/web is not a pod"},
		{"a name no pod can have", []string{"fork", "web-0", "--name", "Web"}, 2, "", "--name"},
		{"a move to nowhere", []string{"move", "web-0"}, 2, "", "--to is missing"},
		{"a table of what", []string{"points", "web"}, 2, "", "takes no arguments"},
		{"another format", []string{"status", "-o", "yaml"}, 2, "", "yaml is not known"},
		{"no cluster", []string{"status"}, 1, "", "error: no cluster was to be asked"},
	} {
		t.Run(c.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			if code := run(context.Background(), c.args, broken, &stdout, &stderr); code != c.code {
				t.Errorf("exit code %d, want %d", code, c.code)
			}
			if !strings.Contains(stdout.String(), c.stdout) || !strings.Contains(stderr.String(), c.stderr) {
				t.Errorf("stdout %q\nstderr %q", &stdout, &stderr)
			}
		})
	}
}

func TestConnect(t *testing.T) {
	file := filepath.Join(t.TempDir(), "config")
	if err := os.WriteFile(file, []byte(`
apiVersion: v1
kind: Config
clusters: [{name: c, cluster: {server: "https://192.0.2.1:6443"}}]
users: [{name: u, user: {}}]
contexts:
- {name: plain, context: {cluster: c, user: u}}
- {name: shop, context: {cluster: c, user: u, namespace: shop}}
current-context: plain
`), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct{ context, namespace string }{{"", "default"}, {"shop", "shop"}} {
		kube, namespace, err := connect(file, c.context)
		if err != nil || kube == nil || namespace != c.namespace {
			t.Errorf("context %q: namespace %q, %v; want %q", c.context, namespace, err, c.namespace)
		}
	}
	for _, c := range [][2]string{{file, "elsewhere"}, {file + "x", ""}} {
		if _, _, err := connect(c[0], c[1]); err == nil || !strings.Contains(err.Error(), "the kubeconfig") {
			t.Errorf("%q: %v", c, err)
		}
	}
}

// Flags may stand anywhere, and the pod may be written in the ways of kubectl.
func TestPodArgument(t *testing.T) {
	other := web()
	other.Namespace = "lab"
	for _, line := range [][]string{
		{"fork", "pod/web-0", "-n", "lab", "--name=x"},
		{"fork", "-n=lab", "web-0", "--name", "x"},
		{"fork", "--namespace", "lab", "--name", "x", "pods/web-0"},
		{"fork", "--name", "x", "po/web-0", "--namespace=lab"},
	} {
		r := newRig(t, other.DeepCopy())
		r.want(0, "pod/x created\n", "kubectl exec -it -n lab x -- sh", line...)
		if _, err := r.kube.CoreV1().Pods("lab").Get(context.Background(), "x", metav1.GetOptions{}); err != nil {
			t.Errorf("%q: %v", line, err)
		}
	}
}

func TestFork(t *testing.T) {
	meta := func(name string) metav1.ObjectMeta { return metav1.ObjectMeta{Namespace: "shop", Name: name} }
	label := func(key, value string) *metav1.LabelSelector {
		return &metav1.LabelSelector{MatchLabels: map[string]string{key: value}}
	}
	elsewhere := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: "lab", Name: "all"}, Spec: corev1.ServiceSpec{Selector: map[string]string{"team": "shop"}}}
	r := newRig(t, web(), elsewhere,
		&corev1.Service{ObjectMeta: meta("web"), Spec: corev1.ServiceSpec{Selector: map[string]string{"app": "web"}}},
		&corev1.Service{ObjectMeta: meta("outside")},
		&corev1.ReplicationController{ObjectMeta: meta("rc"), Spec: corev1.ReplicationControllerSpec{Selector: map[string]string{"rc": "1"}}},
		&appsv1.ReplicaSet{ObjectMeta: meta("rs"), Spec: appsv1.ReplicaSetSpec{Selector: label("rs", "1")}},
		&appsv1.StatefulSet{ObjectMeta: meta("sts"), Spec: appsv1.StatefulSetSpec{Selector: label("tier", "front")}},
		&appsv1.DaemonSet{ObjectMeta: meta("ds"), Spec: appsv1.DaemonSetSpec{Selector: label("ds", "1")}},
		&batchv1.Job{ObjectMeta: meta("job"), Spec: batchv1.JobSpec{Selector: label("part", "job")}},
		&policyv1.PodDisruptionBudget{ObjectMeta: meta("pdb"), Spec: policyv1.PodDisruptionBudgetSpec{Selector: label("guard", "yes")}},
	)
	of := web()
	maps.Copy(of.Labels, map[string]string{"rc": "1", "rs": "1", "ds": "1"})
	if _, err := r.kube.CoreV1().Pods("shop").Update(context.Background(), of, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	r.want(0, "created", "kubectl exec", "fork", "pod/web-0")
	name := regexp.MustCompile(`^pod/(web-0-fork-[a-z0-9]{5}) created\n$`).FindStringSubmatch(r.stdout)
	if name == nil {
		t.Fatalf("stdout is %q", r.stdout)
	}
	fork, err := r.kube.CoreV1().Pods("shop").Get(context.Background(), name[1], metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if want := map[string]string{"team": "shop"}; !maps.Equal(fork.Labels, want) {
		t.Errorf("the fork has the labels %v, want %v", fork.Labels, want)
	}
	if fork.Annotations[state.AnnotationForkOf] != "web-0" || fork.UID != "" || fork.Spec.NodeName != "virtax-amd64" || fork.Status.Phase != "" {
		t.Errorf("the fork is %+v", fork)
	}
}

// A fork whose labels cannot be judged is not made.
func TestForkIsRefused(t *testing.T) {
	forbidden := errors.New("jobs.batch is forbidden")
	for _, c := range []struct {
		name, err string
		prepare   func(*rig)
	}{
		{"a source that is not there", `"web-0" not found`, func(r *rig) {
			_ = r.kube.Tracker().Delete(corev1.SchemeGroupVersion.WithResource("pods"), "shop", "web-0")
		}},
		{"a list that may not be read", "nothing was made", func(r *rig) {
			r.kube.PrependReactor("list", "jobs", func(kubetesting.Action) (bool, runtime.Object, error) { return true, nil, forbidden })
		}},
		{"a workload that takes everything in", "replicaset/greedy", func(r *rig) {
			_ = r.kube.Tracker().Add(&appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Namespace: "shop", Name: "greedy"}, Spec: appsv1.ReplicaSetSpec{
				Selector: &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "stable", Operator: metav1.LabelSelectorOpDoesNotExist}}}}})
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newRig(t, web())
			c.prepare(r)
			r.want(1, "", c.err, "fork", "web-0")
			for _, action := range r.kube.Actions() {
				if action.GetVerb() == "create" {
					t.Error("a pod was made all the same")
				}
			}
		})
	}
}

// later changes a pod after some time, as vxlet would.
func (r *rig) later(after time.Duration, name string, change func(*corev1.Pod)) {
	go func() {
		time.Sleep(after)
		pods := r.kube.CoreV1().Pods("shop")
		pod, err := pods.Get(context.Background(), name, metav1.GetOptions{})
		if err != nil {
			r.t.Error(err)
			return
		}
		change(pod)
		if _, err := pods.Update(context.Background(), pod, metav1.UpdateOptions{}); err != nil {
			r.t.Error(err)
		}
	}()
}

func TestForkWaits(t *testing.T) {
	waits := func(reason, message string) func(*corev1.Pod) {
		return func(p *corev1.Pod) {
			p.Status = corev1.PodStatus{Phase: corev1.PodPending, ContainerStatuses: []corev1.ContainerStatus{
				{State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: reason, Message: message}}}}}
		}
	}
	for _, c := range []struct {
		name           string
		then           func(*rig)
		code           int
		stdout, stderr string
		took           time.Duration
	}{
		{"until it is ready", func(r *rig) {
			r.later(time.Second, "x", waits("ContainerCreating", "it starts from the memory of web-0"))
			r.later(3*time.Second, "x", func(p *corev1.Pod) {
				p.Status = corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}}
			})
		}, 0, "pod/x created\npod/x is ready\n", "not ready yet: ContainerCreating: it starts from the memory of web-0", 3 * time.Second},
		{"in vain", func(r *rig) {
			r.later(time.Second, "x", waits("CreateContainerError", "the source is too deep a fork"))
		},
			1, "pod/x created\n", "pod/x is not ready after 1m0s: CreateContainerError: the source is too deep a fork", time.Minute},
		{"until it fails", func(r *rig) {
			r.later(time.Second, "x", func(p *corev1.Pod) { p.Status = corev1.PodStatus{Phase: corev1.PodFailed, Reason: "Lost"} })
		}, 1, "", "ended before it was ready: Lost", time.Second},
		{"until it is deleted", func(r *rig) {
			go func() {
				time.Sleep(time.Second)
				_ = r.kube.CoreV1().Pods("shop").Delete(context.Background(), "x", metav1.DeleteOptions{})
			}()
		}, 1, "", "was deleted", time.Second},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newRig(t, web())
				c.then(r)
				began := time.Now()
				r.want(c.code, c.stdout, c.stderr, "fork", "web-0", "--name=x", "--wait", "--timeout=1m")
				if took := time.Since(began); took < c.took || took > c.took+pollEvery {
					t.Errorf("it took %s, want %s", took, c.took)
				}
			})
		})
	}
}

// event is what vxlet says of a move of web-0.
func event(name, version, reason, message string) *corev1.Event {
	return &corev1.Event{
		ObjectMeta: metav1.ObjectMeta{Namespace: "shop", Name: name, ResourceVersion: version}, InvolvedObject: corev1.ObjectReference{UID: "uid-web-0"},
		Reason: reason, Message: message,
	}
}

func (r *rig) post(after time.Duration, event *corev1.Event) {
	go func() {
		time.Sleep(after)
		if _, err := r.kube.CoreV1().Events("shop").Create(context.Background(), event, metav1.CreateOptions{}); err != nil {
			r.t.Error(err)
		}
	}()
}

func takeOff(p *corev1.Pod) { delete(p.Annotations, state.AnnotationMoveTo) }

func TestMove(t *testing.T) {
	const line = "worker-0 → worker-1, held still 31 ms"
	for _, c := range []struct {
		name           string
		before         []runtime.Object
		then           func(*rig)
		code           int
		stdout, stderr string
		took           time.Duration
	}{
		{"moved", nil, func(r *rig) { r.post(3*time.Second, event("e", "2", "Moved", line)) }, 0, "pod/web-0 moved: " + line, "", 3 * time.Second},
		{"not moved", nil, func(r *rig) {
			r.post(time.Second, event("e", "2", "MoveFailed", "Not moved from worker-0 to worker-1: no worker has that name"))
		},
			1, "", "error: pod/web-0 was not moved: Not moved from worker-0 to worker-1: no worker has that name", time.Second},
		{"an Event of an earlier move does not count", []runtime.Object{event("old", "1", "Moved", "worker-2 → worker-1")},
			func(r *rig) {
				r.post(2*time.Second, event("e", "2", "MoveFailed", "Not moved from worker-0 to worker-1: full"))
			}, 1, "", "full", 2 * time.Second},
		// An Event with the text of an earlier one is that one, counted once more.
		{"the same as before happens again", []runtime.Object{event("old", "1", "Moved", line)}, func(r *rig) {
			go func() {
				time.Sleep(2 * time.Second)
				_, _ = r.kube.CoreV1().Events("shop").Update(context.Background(), event("old", "2", "Moved", line), metav1.UpdateOptions{})
			}()
		}, 0, line, "", 2 * time.Second},
		{"Events of others", nil, func(r *rig) {
			other := event("other", "2", "Moved", "web-1 went")
			other.InvolvedObject.UID = "uid-web-1"
			r.post(time.Second, other)
			r.post(time.Second, event("pulled", "2", "Pulled", "an image"))
			r.post(4*time.Second, event("e", "2", "Moved", line))
		}, 0, line, "", 4 * time.Second},
		{"the Event comes after the request is off", nil, func(r *rig) {
			r.later(time.Second, "web-0", takeOff)
			r.post(4*time.Second, event("e", "2", "Moved", line))
		}, 0, line, "", 4 * time.Second},
		{"no Event at all", nil, func(r *rig) { r.later(time.Second, "web-0", takeOff) }, 1, "", "no Event says how the move ended", 6 * time.Second},
		{"nobody does it", nil, func(*rig) {}, 1, "", "not known to be moved after 20s: vxlet has not said how it went. The request stands", 20 * time.Second},
		{"the pod goes", nil, func(r *rig) {
			go func() {
				time.Sleep(time.Second)
				_ = r.kube.CoreV1().Pods("shop").Delete(context.Background(), "web-0", metav1.DeleteOptions{})
			}()
		}, 1, "", "was deleted before it was moved", time.Second},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newRig(t, append(c.before, web(), written(t, time.Now()))...)
				c.then(r)
				began := time.Now()
				r.want(c.code, c.stdout, c.stderr, "move", "pod/web-0", "--to", "worker-1", "--timeout=20s")
				if took := time.Since(began); took < c.took || took > c.took+pollEvery {
					t.Errorf("it took %s, want %s", took, c.took)
				}
			})
		})
	}
}

func TestMoveAsks(t *testing.T) {
	r := newRig(t, web(), written(t, time.Now()))
	r.want(0, "pod/web-0 is to be moved to worker-1\n", "", "move", "web-0", "--to=worker-1", "--wait=false")
	if to := r.pods()[0].Annotations[state.AnnotationMoveTo]; to != "worker-1" {
		t.Errorf("the request is to move to %q", to)
	}
	for _, action := range r.kube.Actions() {
		if patch, ok := action.(kubetesting.PatchAction); ok && !strings.Contains(string(patch.GetPatch()), `"uid":"uid-web-0"`) {
			t.Errorf("the patch %s could reach another pod of the name", patch.GetPatch())
		}
	}
}

func TestMoveIsRefused(t *testing.T) {
	under := web()
	under.Annotations = map[string]string{state.AnnotationMoveTo: "worker-2"}
	elsewhere := web()
	elsewhere.Spec.NodeName = "kind-worker"
	for _, c := range []struct {
		name string
		pod  *corev1.Pod
		to   string
		err  string
	}{
		{"another move is under way", under, "worker-1", "to be moved to worker-2 already"},
		{"not on vxlet", elsewhere, "worker-1", "not vxlet's"},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newRig(t, c.pod, written(t, time.Now()))
			r.want(1, "", c.err, "move", "web-0", "--to", c.to, "--wait=false")
			for _, action := range r.kube.Actions() {
				if action.GetVerb() == "patch" {
					t.Error("the move was asked for all the same")
				}
			}
		})
	}
}

// Where the pod is cannot be known, so the move is asked for, and the user is told why it may not happen.
func TestMoveWithoutAGoodStatus(t *testing.T) {
	for _, c := range []struct {
		name, warning string
		status        []runtime.Object
	}{
		{"none", "has written no status", nil},
		{"old", "is 10m old", []runtime.Object{written(t, time.Now().Add(-10*time.Minute))}},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newRig(t, append(c.status, web())...)
			r.want(0, "is to be moved", c.warning, "move", "web-0", "--to=worker-0", "--wait=false")
		})
	}
}

// written is the ConfigMap with the status of two nodes, of which amd64's was written at the given time.
func written(t *testing.T, at time.Time) *corev1.ConfigMap {
	t.Helper()
	data := map[string]string{}
	for _, node := range []report.Status{
		{
			Node: "virtax-amd64", Cluster: "dev", Version: "v0.1.0", WrittenAt: at,
			Pods: []report.Pod{
				{Namespace: "lab", Name: "trial", UID: "uid-trial", Machine: "mch_3", Worker: "worker-1", Phase: "running"},
				{Namespace: "shop", Name: "web-0", UID: "uid-web-0", Machine: "mch_1", Worker: "worker-0", Phase: "running"},
				{Namespace: "shop", Name: "web-1", UID: "uid-web-1", ForkedFrom: "web-0"},
			},
			Points: []report.Point{
				{ID: "pnt_1", Name: "rp-1-7d9f", Namespace: "shop", ReplicaSet: "web-7d9f", State: "pinned", MemoryBytes: 3 << 29, PinnedOn: []string{"worker-0", "worker-1"}, Workers: 2, Forks: 49, MadeAt: at.Add(-5 * time.Minute)},
				{ID: "pnt_2", Name: "rp-2-abcd", Namespace: "lab", ReplicaSet: "trial-abcd", State: "invalid", MemoryBytes: 256 << 20, Workers: 2, MadeAt: at.Add(-26 * time.Hour), Why: "the capture failed:\n\tno room"},
			},
			Moves: []report.Move{
				{Namespace: "shop", Pod: "web-0", From: "worker-1", To: "worker-0", HeldStillMS: new(int64(31)), At: at.Add(-90 * time.Second)},
				{Namespace: "shop", Pod: "web-1", From: "worker-1", To: "worker-9", At: at.Add(-3 * time.Hour), Error: "no such worker"},
			},
			PodsLeftOut: 4,
		},
		{Node: "virtax-arm64", Cluster: "dev", Version: "v0.1.0", WrittenAt: time.Now(), Pods: []report.Pod{}, Points: []report.Point{}, Moves: []report.Move{}},
	} {
		text, err := json.Marshal(node)
		if err != nil {
			t.Fatal(err)
		}
		data[node.Node+".json"] = string(text)
	}
	return &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: report.Namespace, Name: report.Name, UID: types.UID("cm")}, Data: data}
}

func TestTables(t *testing.T) {
	synctest.Test(t, func(t *testing.T) { // so that the ages are exact
		for _, c := range []struct{ line, want string }{
			{"points", `
NAME        REPLICASET   STATE    MEMORY   PINNED   FORKS   AGE   NODE           WHY
rp-1-7d9f   web-7d9f     pinned   1.5Gi    2/2      49      5m    virtax-amd64
`},
			{"points -A", `
NAMESPACE   NAME        REPLICASET   STATE     MEMORY   PINNED   FORKS   AGE   NODE           WHY
shop        rp-1-7d9f   web-7d9f     pinned    1.5Gi    2/2      49      5m    virtax-amd64
lab         rp-2-abcd   trial-abcd   invalid   256Mi    0/2      0       26h   virtax-amd64   the capture failed: no room
`},
			{"status", `
NODE           CLUSTER   VERSION   WRITTEN
virtax-amd64   dev       v0.1.0    0s ago
virtax-arm64   dev       v0.1.0    0s ago

NAME    PHASE     WORKER     MACHINE   FORKED FROM
web-0   running   worker-0   mch_1
web-1   <none>    <none>     <none>    web-0

MOVED POD   FROM       TO         HELD STILL   AGE   ERROR
web-0       worker-1   worker-0   31 ms        90s
web-1       worker-1   worker-9   <none>       3h    no such worker
`},
			{"status --namespace lab", `
NODE           CLUSTER   VERSION   WRITTEN
virtax-amd64   dev       v0.1.0    0s ago
virtax-arm64   dev       v0.1.0    0s ago

NAME    PHASE     WORKER     MACHINE   FORKED FROM
trial   running   worker-1   mch_3
`},
		} {
			r := newRig(t, written(t, time.Now()))
			r.want(0, "", "4 more pods of the node virtax-amd64", strings.Fields(c.line)...)
			// The column before an empty one is filled up with spaces.
			got := regexp.MustCompile(` +\n`).ReplaceAllString(r.stdout, "\n")
			if want := strings.TrimPrefix(c.want, "\n"); got != want {
				t.Errorf("%s gives\n%s\nand should give\n%s", c.line, got, want)
			}
		}
	})
}

// The column is there only when some pod has a prime command.
func TestStatusOfPrimes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		at := time.Now()
		text, err := json.Marshal(report.Status{Node: "virtax-amd64", Cluster: "dev", Version: "v0.1.0", WrittenAt: at, Pods: []report.Pod{
			{Namespace: "shop", Name: "web-0", Machine: "mch_1", Worker: "worker-0", Phase: "running"},
			{Namespace: "shop", Name: "web-1", Machine: "mch_2", Worker: "worker-0", Phase: "running", ForkedFrom: "web-0", Prime: "ok", PrimeAt: at.Add(-90 * time.Second)},
			{Namespace: "shop", Name: "web-2", Machine: "mch_3", Worker: "worker-0", Phase: "running", ForkedFrom: "web-0", Prime: "waiting", PrimeAt: at},
		}})
		if err != nil {
			t.Fatal(err)
		}
		r := newRig(t, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: report.Namespace, Name: report.Name}, Data: map[string]string{"virtax-amd64.json": string(text)}})
		r.want(0, `
NAME    PHASE     WORKER     MACHINE   FORKED FROM   PRIMED
web-0   running   worker-0   mch_1     <none>        
web-1   running   worker-0   mch_2     web-0         ok, 90s ago
web-2   running   worker-0   mch_3     web-0         waiting
`, "", "status")
	})
}

func TestTablesAsJSON(t *testing.T) {
	r := newRig(t, written(t, time.Now()))
	r.want(0, "", "", "points", "-o", "json")
	var points struct {
		Items []struct{ Node, ID, ReplicaSet string }
	}
	if err := json.Unmarshal([]byte(r.stdout), &points); err != nil {
		t.Fatal(err)
	}
	if len(points.Items) != 1 || points.Items[0].ID != "pnt_1" || points.Items[0].Node != "virtax-amd64" {
		t.Errorf("the points are %+v", points)
	}

	r.want(0, "", "", "status", "--output=json", "-A")
	var status report.Report
	if err := json.Unmarshal([]byte(r.stdout), &status); err != nil {
		t.Fatal(err)
	}
	if len(status.Nodes) != 2 || len(status.Nodes[0].Pods) != 3 || status.Nodes[0].Pods[1].Machine != "mch_1" {
		t.Errorf("the status is %+v", status)
	}

	r.want(0, `"items": []`, "", "points", "-o", "json", "-n", "empty")
}

func TestStatusIsNotGood(t *testing.T) {
	cut := written(t, time.Now())
	cut.Data["virtax-arm64.json"] = `{"node":"virtax-ar`
	none := written(t, time.Now())
	none.Data = nil
	for _, c := range []struct {
		name           string
		objects        []runtime.Object
		code           int
		stdout, stderr string
	}{
		{"missing", nil, 1, "", "the ConfigMap vxlet-system/vxlet-status is not there"},
		{"without a node", []runtime.Object{none}, 1, "", "has the status of no node"},
		{"old", []runtime.Object{written(t, time.Now().Add(-7*time.Minute))}, 0, "web-0", "the status of the node virtax-amd64 is 7m old"},
		{"one key is cut off", []runtime.Object{cut}, 0, "web-0", "virtax-arm64.json in the ConfigMap"},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newRig(t, c.objects...)
			r.want(c.code, c.stdout, c.stderr, "status")
		})
	}
	newRig(t, written(t, time.Now())).want(0, "", "No ready-points found in empty namespace.", "points", "-n", "empty")
	newRig(t, written(t, time.Now())).want(0, "NODE", "No pods found in empty namespace.", "status", "-n", "empty")
}

func TestMemory(t *testing.T) {
	for bytes, want := range map[uint64]string{0: "0Mi", 256 << 20: "256Mi", 1 << 30: "1Gi", 3 << 29: "1.5Gi", 1<<30 - 1: "1023Mi"} {
		if got := memory(bytes); got != want {
			t.Errorf("%d bytes are %s, want %s", bytes, got, want)
		}
	}
}

func TestAge(t *testing.T) {
	now := time.Unix(1e9, 0)
	for _, c := range []struct {
		since time.Time
		want  string
	}{{now.Add(-time.Hour), "60m"}, {now.Add(time.Second), "0s"}, {time.Time{}, "<unknown>"}} {
		if got := age(c.since, now); got != c.want {
			t.Errorf("since %s: %s, want %s", c.since, got, c.want)
		}
	}
}

// A drain moves the pod to another worker than the one that was asked for, and the request still stands.
func TestAnotherMoveIsNotThisOne(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, web(), written(t, time.Now()))
		r.post(time.Second, event("drain", "2", "Moved", "worker-0 → worker-3, held still 12 ms"))
		code := r.run("move", "pod/web-0", "--to", "worker-1", "--timeout=20s")
		if to := r.pods()[0].Annotations[state.AnnotationMoveTo]; code == 0 && to == "worker-1" {
			t.Errorf("it ended with 0 and said %q, while the request to move to %s stands", r.stdout, to)
		}
	})
}

// A move that takes long is warned of, and is not over.
func TestWarningIsNotTheEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, web(), written(t, time.Now()))
		r.post(time.Second, event("w", "2", state.ReasonMoveStuck, "The machine mch_1 is between two workers: worker-1 does not say that it runs there. "+
			"If it does not come to it, bring it back with: vx machine back mch_1"))
		r.post(3*time.Second, event("e", "3", "Moved", "worker-0 → worker-1"))
		r.want(0, "moved", "", "move", "pod/web-0", "--to", "worker-1", "--timeout=20s")
		time.Sleep(5 * time.Second) // the events are all posted
	})
}

// The status is written every 5 s. The pod left worker-0 just now, and is to go back.
func TestMoveBackAtOnce(t *testing.T) {
	r := newRig(t, web(), written(t, time.Now().Add(-4*time.Second)), event("e", "2", "Moved", "worker-0 → worker-1, held still 31 ms"))
	r.want(0, "is to be moved to worker-0", "", "move", "web-0", "--to=worker-0", "--wait=false")
}
