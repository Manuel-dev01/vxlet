package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	appsv1 "k8s.io/api/apps/v1"
	autoscalingv1 "k8s.io/api/autoscaling/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/Manuel-dev01/vxlet/internal/provider"
	"github.com/Manuel-dev01/vxlet/internal/state"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	pointpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/point"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

// world is a cluster that does as a Deployment says. Its times and sizes are made up: they test the bench, and
// are no figures.
type world struct {
	*bench
	fork    bool
	tracker clienttesting.ObjectTracker // the client itself is locked while it is asked to scale
	takes   time.Duration               // for each replica to be ready, one after another

	mu     sync.Mutex
	next   int
	pods   []*corev1.Pod
	worked map[string]int
	broken string // a pod that has the host name of another
	cold   string // a pod that started cold whatever was asked
	silent string // a pod that answers fewer requests than it is sent
	// started is what vxlet says of the pods, but for unknown.
	started []provider.Start
	unknown string
}

func newWorld(t *testing.T, fork bool) *world {
	of := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "model"},
		Spec: appsv1.DeploymentSpec{
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "model"}},
			Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "model:1"}}}},
		},
	}
	if fork {
		of.Spec.Template.Annotations = map[string]string{"vxlet.dev/scale": "fork"}
	}
	kube, control := fake.NewClientset(of), fakecontrol.New(t)
	w := &world{fork: fork, tracker: kube.Tracker(), takes: 30 * time.Millisecond, worked: map[string]int{}}
	w.bench = &bench{
		kube: kube, virtax: control.Dial(), log: slog.New(slog.DiscardHandler), exec: w.answer,
		namespace: "default", deployment: "model", cluster: "test", from: 1, to: 4, runs: 2, work: 20,
		out: t.TempDir(), limit: 5 * time.Second, quiet: time.Millisecond, settle: time.Millisecond,
		hostMemory: func() (uint64, error) {
			w.mu.Lock()
			defer w.mu.Unlock()
			each := uint64(100 * mib)
			if w.fork {
				each = 20 * mib
			}
			return 1<<34 - uint64(len(w.pods))*each - uint64(len(w.worked))*10*mib, nil
		},
	}
	server := httptest.NewServer(http.HandlerFunc(w.starts))
	t.Cleanup(server.Close)
	w.timeline = server.URL
	kube.PrependReactor("*", "deployments", func(action clienttesting.Action) (bool, runtime.Object, error) {
		if action.GetSubresource() != "scale" {
			return false, nil, nil
		}
		if update, ok := action.(clienttesting.UpdateAction); ok {
			w.want(int(update.GetObject().(*autoscalingv1.Scale).Spec.Replicas))
		}
		return true, &autoscalingv1.Scale{}, nil
	})
	control.Override("Machine.List", func(context.Context, proto.Message) (proto.Message, error) {
		w.mu.Lock()
		defer w.mu.Unlock()
		list := &machinepb.ListAnswer{}
		for i, pod := range w.pods {
			labels := map[string]string{state.LabelPodUID: string(pod.UID)}
			if w.fork && i > 0 && pod.Name != w.cold {
				labels[state.LabelForkedFrom] = w.pods[0].Name
			}
			list.Machines = append(list.Machines, &clusterpb.Placed{Id: pod.Name, Labels: labels})
		}
		return list, nil
	})
	control.Override("Point.List", func(_ context.Context, r proto.Message) (proto.Message, error) {
		if r.(*pointpb.ListRequest).GetMatching().GetLabels()[state.LabelRSUID] != "rs" {
			return &pointpb.ListAnswer{}, nil
		}
		return &pointpb.ListAnswer{Points: []*modelpb.Point{{Ready: true, Pinned: &modelpb.Pinned{On: []string{"w"}, Workers: 1}}}}, nil
	})
	return w
}

// want has that many pods be there, each ready some time after the one before.
func (w *world) want(n int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	kind := corev1.SchemeGroupVersion.WithResource("pods")
	for len(w.pods) > n {
		first := w.pods[0] // Kubernetes may keep any of them, also a new one
		w.pods = w.pods[1:]
		delete(w.worked, first.Name)
		_ = w.tracker.Delete(kind, "default", first.Name)
	}
	for i := 1; len(w.pods) < n; i++ {
		w.next++
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: "default", Name: fmt.Sprint("model-", w.next), UID: types.UID(fmt.Sprint("uid-", w.next)), Labels: map[string]string{"app": "model"},
				CreationTimestamp: metav1.NewTime(time.Unix(int64(w.next), 0)),
				OwnerReferences:   []metav1.OwnerReference{{Kind: "ReplicaSet", Name: "model-1", UID: "rs", Controller: proto.Bool(true)}},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main"}}},
		}
		w.pods = append(w.pods, pod)
		_ = w.tracker.Create(kind, pod.DeepCopy(), "default")
		pod.Status.PodIP = fmt.Sprint("10.0.0.", w.next)
		pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
		ready := pod.DeepCopy()
		began := time.Now()
		time.AfterFunc(time.Duration(i)*w.takes, func() {
			at := func(ms int) time.Time { return began.Add(time.Duration(ms) * time.Millisecond) }
			start := provider.Start{
				Pod: pod.Name, UID: string(pod.UID), Forked: w.fork, Taken: at(1), Copying: at(3), Copied: at(6), Creating: at(7), Created: at(8), Running: at(10),
				Ready: at(21), Told: at(22),
			}
			if w.fork {
				start.Identified = at(15)
			}
			w.mu.Lock()
			w.started = append(w.started, start)
			w.mu.Unlock()
			_ = w.tracker.Update(kind, ready, "default")
		})
	}
}

// starts is vxlet's timeline.
func (w *world) starts(to http.ResponseWriter, _ *http.Request) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, one := range w.started {
		if one.Pod != w.unknown {
			_ = json.NewEncoder(to).Encode(one)
		}
	}
}

func (w *world) answer(_ context.Context, pod *corev1.Pod, command ...string) ([]byte, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if command[0] == "sh" {
		w.worked[pod.Name]++
		if pod.Name == w.silent {
			return []byte("0.5\n"), nil
		}
		return []byte("0.5\n" + strings.Repeat("0.01\n", w.work-1)), nil
	}
	is := said{Marker: "cold " + pod.Name, Hostname: pod.Name, IP: pod.Status.PodIP, Counter: 1}
	if w.fork && pod.Name != w.cold {
		is.Marker = "the first's"
	}
	if pod.Name == w.broken {
		is.Hostname = w.pods[0].Name
	}
	return json.Marshal(is)
}

func TestScale(t *testing.T) {
	forked, cold := newWorld(t, true), newWorld(t, false)
	cold.takes *= 5
	for _, w := range []*world{forked, cold} {
		if err := w.scale(t.Context()); err != nil {
			t.Fatal(err)
		}
		if len(w.pods) != 1 {
			t.Errorf("%d replicas are left", len(w.pods))
		}
		all, err := readSamples([]string{w.out})
		if err != nil {
			t.Fatal(err)
		}
		of := map[string][]float64{}
		for _, one := range all {
			of[one.Figure] = append(of[one.Figure], one.Value)
			if one.N != 4 || one.From != 1 || one.T.IsZero() {
				t.Errorf("sample %+v", one)
			}
		}
		if len(of[figureAllReady]) != 2 || len(of[figurePodReady]) != 6 {
			t.Fatalf("samples %v", of)
		}
		// The third replica takes three times as long as one, and a timer is never early.
		for _, seconds := range of[figureAllReady] {
			if least := (3 * w.takes).Seconds(); seconds < least || seconds > least+1 {
				t.Errorf("all ready after %v s, want a little more than %v", seconds, least)
			}
		}
		each, forks := 100.0, 0.0
		if w.fork {
			each, forks = 20, 3
		}
		if of[figureHostIdle][0] != each || of[figureHostWork][0] != each+10 || of[figureForked][1] != forks {
			t.Errorf("samples %v", of)
		}
		for i, want := range []float64{0, 0.002, 0.003, 0.004, 0, 0.011} {
			if w.fork {
				want = []float64{0, 0.002, 0.003, 0.004, 0.005, 0.006}[i]
			}
			got := of[stages[i].figure]
			if stages[i].figure == "stage.identify" && !w.fork {
				if len(got) > 0 {
					t.Errorf("replicas that started cold took on an identity in %v s", got)
				}
				continue
			}
			if len(got) != 6 || i > 0 && math.Abs(got[4]-want) > 1e-6 {
				t.Errorf("%s: %v, want %v", stages[i].name, got, want)
			}
		}
		for i, whole := range of[figurePodReady] { // the stages leave nothing out
			sum := 0.0
			for _, s := range stages {
				if times := of[s.figure]; len(times) > 0 {
					sum += times[i]
				}
			}
			if math.Abs(sum-whole) > 1e-6 {
				t.Errorf("the stages take %v s, and the replica took %v", sum, whole)
			}
		}
		events, err := os.ReadFile(filepath.Join(w.out, "events.jsonl"))
		if err != nil || strings.Count(string(events), `"copied":`) != 6 || strings.Count(string(events), `"seen":`) != 6 {
			t.Errorf("events %s, %v", events, err)
		}
		meta, err := os.ReadFile(filepath.Join(w.out, "meta.jsonl"))
		if err != nil || !strings.Contains(string(meta), `"image":"model:1"`) || !strings.Contains(string(meta), `"virtax":"fake"`) {
			t.Errorf("meta %s, %v", meta, err)
		}
	}
	var table bytes.Buffer
	if err := printFigures(&table, []string{forked.out, cold.out}); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"| 1 → 4 | fork | 2 |", "| 6 of 6 |", "| 1 → 4 | cold | 2 |", "| 0 of 6 | – |", "| 51.2 | 5.0× |", "| 20 (0) | 30 (0) |",
		"| 1 → 4 | fork | Variables, files and identity | 0.005 s | 0.005 s |", "| 1 → 4 | cold | Disk copied | 0.003 s | 0.003 s |",
		"| 1 → 4 | fork | 6 | 0.500 s | 0.500 s | 0.010 s |"} {
		if !strings.Contains(table.String(), want) {
			t.Errorf("no %q in\n%s", want, table.String())
		}
	}
}

// A run whose replicas are not what they are measured as gives an error, and keeps its samples.
func TestScaleThatIsNotWhatItSays(t *testing.T) {
	for name, test := range map[string]struct {
		change func(*world)
		want   string
	}{
		"a fork with the name of its source": {func(w *world) { w.broken = "model-3" }, "model-3: its host name is model-1"},
		"one started cold":                   {func(w *world) { w.cold = "model-2" }, "model-2 was not forked"},
		"vxlet does not know one":            {func(w *world) { w.unknown = "model-3" }, "vxlet's timeline does not have the pod model-3"},
		"one answers too few requests":       {func(w *world) { w.silent = "model-3" }, "model-3: 1 of 20 requests gave their time"},
		"they are never ready":               {func(w *world) { w.takes, w.limit = time.Second, 1500*time.Millisecond }, "only 1 of 3 new replicas"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			w := newWorld(t, true)
			test.change(w)
			if err := w.scale(t.Context()); err == nil || !strings.Contains(err.Error(), test.want) {
				t.Errorf("error %v, want %q", err, test.want)
			}
			if len(w.pods) != 1 {
				t.Errorf("%d replicas are left", len(w.pods))
			}
		})
	}
}

func TestMarkerCheck(t *testing.T) {
	w := newWorld(t, true)
	w.want(3)
	w.cold = "model-3"
	var out bytes.Buffer
	time.Sleep(4 * w.takes)
	if err := w.markerCheck(t.Context(), &out); err == nil || !strings.Contains(err.Error(), "model-3 was not forked") || strings.Contains(err.Error(), "model-2") {
		t.Errorf("error %v\n%s", err, out.String())
	}
	if !strings.Contains(out.String(), "started cold") {
		t.Errorf("printed\n%s", out.String())
	}
}

func TestArguments(t *testing.T) {
	for _, args := range [][]string{{}, {"what"}, {"scale", "--out", "x"}, {"scale", "--deploy", "x"}, {"scale", "--deploy", "x", "--out", "x", "--to", "1"}, {"figures"}, {"markercheck", "--deploy", "x", "y"}} {
		if err := run(t.Context(), args, &bytes.Buffer{}, &bytes.Buffer{}); err == nil {
			t.Errorf("%q was taken", args)
		}
	}
}
