package report

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	kubetesting "k8s.io/client-go/testing"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// start runs a Writer until the test's bubble ends.
func start(t *testing.T, kube kubernetes.Interface, node string, status func(context.Context) (Status, error), log *slog.Logger) {
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan error)
	go func() { done <- NewWriter(kube, node, status, log).Run(ctx) }()
	t.Cleanup(func() {
		stop()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Errorf("Run gave %v", err)
		}
	})
}

func read(t *testing.T, kube kubernetes.Interface) Report {
	t.Helper()
	report, err := Read(context.Background(), kube)
	if err != nil {
		t.Fatal(err)
	}
	return report
}

func TestWriterWritesOnlyWhatChanged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		began := time.Now()
		kube := fake.NewClientset()
		pods := []Pod{{Namespace: "a", Name: "web-1", Stores: []string{"sec-2", "sec-1"}}, {Namespace: "a", Name: "web-0"}}
		start(t, kube, "virtax-amd64", func(context.Context) (Status, error) {
			slices.Reverse(pods) // as from a map: another order is no change
			slices.Reverse(pods[slices.IndexFunc(pods, func(p Pod) bool { return p.Stores != nil })].Stores)
			return Status{Cluster: "dev", Version: "v1", Pods: slices.Clone(pods)}, nil
		}, quiet)

		written := func(after, want time.Duration) {
			t.Helper()
			time.Sleep(time.Until(began.Add(after)))
			synctest.Wait()
			node := read(t, kube).Nodes[0]
			if at := node.WrittenAt.Sub(began); at != want {
				t.Errorf("after %s the status is of %s, want %s", after, at, want)
			}
			if node.Stale(time.Now()) {
				t.Errorf("after %s the status counts as old", after)
			}
		}
		written(0, 0)
		written(59*time.Second, 0)
		written(61*time.Second, time.Minute)
		pods[0].Worker = "worker-1"
		written(66*time.Second, 65*time.Second)
		written(124*time.Second, 65*time.Second)
		written(126*time.Second, 125*time.Second)

		got := read(t, kube).Nodes[0]
		if got.Node != "virtax-amd64" || got.Cluster != "dev" || len(got.Pods) != 2 || got.Pods[0].Name != "web-0" {
			t.Errorf("the status is %+v", got)
		}
	})
}

// The API server is without the namespace at first, which the fake one does not mind by itself.
func strict(kube *fake.Clientset) {
	kube.PrependReactor("create", "configmaps", func(action kubetesting.Action) (bool, runtime.Object, error) {
		_, err := kube.Tracker().Get(corev1.SchemeGroupVersion.WithResource("namespaces"), "", action.GetNamespace())
		return err != nil, nil, err
	})
}

func TestWriterKeepsOtherKeys(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		kube := fake.NewClientset()
		strict(kube)
		for _, node := range []string{"virtax-amd64", "virtax-arm64"} {
			i := 0
			start(t, kube, node, func(context.Context) (Status, error) {
				i++
				return Status{Version: fmt.Sprint(node, " ", i)}, nil
			}, quiet)
		}
		time.Sleep(11 * time.Second)
		synctest.Wait()
		var got []string
		for _, node := range read(t, kube).Nodes {
			got = append(got, node.Version)
		}
		if want := []string{"virtax-amd64 3", "virtax-arm64 3"}; !slices.Equal(got, want) {
			t.Errorf("the nodes say %q, want %q", got, want)
		}
	})
}

// Between this controller's look and its create, the other one makes the ConfigMap.
func TestWriterLosesTheRace(t *testing.T) {
	kube := fake.NewClientset()
	kube.PrependReactor("create", "configmaps", func(kubetesting.Action) (bool, runtime.Object, error) {
		_ = kube.Tracker().Add(&corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: Namespace, Name: Name}, Data: map[string]string{"virtax-arm64.json": `{"node":"virtax-arm64"}`},
		})
		return false, nil, nil
	})
	w := NewWriter(kube, "virtax-amd64", func(context.Context) (Status, error) { return Status{}, nil }, quiet)
	if err := w.write(context.Background()); err != nil {
		t.Fatal(err)
	}
	if nodes := read(t, kube).Nodes; len(nodes) != 2 {
		t.Errorf("there are %+v", nodes)
	}
}

func TestWriterGoesOnAfterFailures(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		kube := fake.NewClientset()
		var log bytes.Buffer
		var trouble error
		start(t, kube, "virtax-amd64", func(context.Context) (Status, error) { return Status{}, trouble }, slog.New(slog.NewTextHandler(&log, nil)))
		synctest.Wait()

		away := true
		kube.PrependReactor("patch", "configmaps", func(kubetesting.Action) (bool, runtime.Object, error) {
			return away, nil, errors.New("the API server is away")
		})
		trouble = errors.New("virtax is away")
		time.Sleep(4 * time.Minute)
		synctest.Wait()
		if node := read(t, kube).Nodes[0]; !node.Stale(time.Now()) {
			t.Error("a status that virtax has not confirmed for minutes does not count as old")
		}
		trouble = nil
		time.Sleep(time.Minute)
		away = false
		time.Sleep(6 * time.Second)
		synctest.Wait()
		if node := read(t, kube).Nodes[0]; time.Since(node.WrittenAt) > 6*time.Second {
			t.Errorf("the status is of %s ago", time.Since(node.WrittenAt))
		}
		if warnings := strings.Count(log.String(), "level=WARN"); warnings != 1 {
			t.Errorf("one trouble was logged %d times:\n%s", warnings, &log)
		}
	})
}

func TestTrim(t *testing.T) {
	long := strings.Repeat("é", maxText)
	var in Status
	for i := range 5000 {
		in.Pods = append(in.Pods, Pod{
			Namespace: "default", Name: fmt.Sprintf("web-%04d", 4999-i), UID: "0b5e6f0a-7a35-4e1a-9d7f-0a4b6f1c2d3e", Machine: "mch_0123456789abcdef",
			Worker: "worker-0", Phase: "running", ForkedFrom: "web-0000", Stores: []string{"sec-0123456789ab", "sec-ba9876543210"},
		})
	}
	for i := range 50 {
		in.Moves = append(in.Moves, Move{Pod: fmt.Sprint(i), At: time.Unix(int64(i), 0), Error: long})
	}
	in.Points = []Point{{ID: "2", ReplicaSet: "b", Why: long}, {ID: "1", ReplicaSet: "a", PinnedOn: []string{"w2", "w1"}}}
	before := in
	before.Pods, before.Points, before.Moves = slices.Clone(in.Pods), slices.Clone(in.Points), slices.Clone(in.Moves)

	out := trim(in)
	if !reflect.DeepEqual(in, before) || in.Points[1].PinnedOn[0] != "w2" {
		t.Error("what was given is changed")
	}
	if len(out.Pods) == 0 || out.PodsLeftOut == 0 || len(out.Pods)+out.PodsLeftOut != len(in.Pods) {
		t.Errorf("%d pods and %d left out, of %d", len(out.Pods), out.PodsLeftOut, len(in.Pods))
	}
	if out.Pods[0].Name != "web-0000" || out.Pods[1].Name != "web-0001" {
		t.Errorf("the first pods are %s and %s", out.Pods[0].Name, out.Pods[1].Name)
	}
	if len(out.Points) != 2 || out.PointsLeftOut != 0 || out.Points[0].ID != "1" || !slices.Equal(out.Points[0].PinnedOn, []string{"w1", "w2"}) {
		t.Errorf("the points are %+v", out.Points)
	}
	if why := out.Points[1].Why; len(why) > maxText+len("…") || !utf8.ValidString(why) || !strings.HasSuffix(why, "é…") {
		t.Errorf("a long text became %d bytes: …%q", len(why), why[len(why)-8:])
	}
	if len(out.Moves) != maxMoves || out.Moves[0].Pod != "49" || len(out.Moves[0].Error) > maxText+len("…") {
		t.Errorf("%d moves, the first of pod %s", len(out.Moves), out.Moves[0].Pod)
	}
	text, err := json.Marshal(out)
	if err != nil {
		t.Fatal(err)
	}
	// Two nodes, and what else the object has.
	if most := 1<<20 - 64<<10; 2*len(text) > most {
		t.Errorf("the status of two nodes would be %d bytes, more than %d", 2*len(text), most)
	}

	empty, err := json.Marshal(trim(Status{}))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(empty), "null") {
		t.Errorf("an empty status has null lists: %s", empty)
	}
}

func TestPointsLeftOut(t *testing.T) {
	var in Status
	for i := range 2000 {
		in.Points = append(in.Points, Point{ID: fmt.Sprint(i), Why: strings.Repeat("x", maxText)})
	}
	in.Pods = []Pod{{Name: "web-0"}}
	out := trim(in)
	if out.PointsLeftOut == 0 || len(out.Points)+out.PointsLeftOut != 2000 || out.PodsLeftOut != 1 {
		t.Errorf("%d points, %d left out, and %d pods left out", len(out.Points), out.PointsLeftOut, out.PodsLeftOut)
	}
}

func TestParse(t *testing.T) {
	for _, c := range []struct {
		name       string
		data       map[string]string
		nodes      []string
		unreadable []string
	}{
		{"nothing", nil, nil, nil},
		{"in the order of the nodes", map[string]string{"b.json": `{"node":"b"}`, "a.json": `{"node":"a"}`}, []string{"a", "b"}, nil},
		{"a later vxlet tells more", map[string]string{"a.json": `{"node":"a","weather":"fine"}`}, []string{"a"}, nil},
		{"one is cut off", map[string]string{"a.json": `{"node":"a"}`, "b.json": `{"node":"b","po`}, []string{"a"}, []string{"b.json"}},
		{"one is of another form", map[string]string{"a.json": `{"node":"a","pods":3}`, "b.json": `{"node":"b"}`}, []string{"b"}, []string{"a.json"}},
		{"one is no status", map[string]string{"a.json": `{}`}, nil, []string{"a.json"}},
		{"one is empty", map[string]string{"a.json": ``}, nil, []string{"a.json"}},
		{"another's key", map[string]string{"README": "do not edit"}, nil, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			report := parse(c.data)
			var nodes, unreadable []string
			for _, node := range report.Nodes {
				nodes = append(nodes, node.Node)
			}
			for key, why := range report.Unreadable {
				unreadable = append(unreadable, key)
				if why == "" {
					t.Errorf("%s is unreadable for no reason", key)
				}
			}
			if !slices.Equal(nodes, c.nodes) || !slices.Equal(unreadable, c.unreadable) {
				t.Errorf("nodes %q, unreadable %q", nodes, unreadable)
			}
		})
	}
}

func TestReadWithoutAStatus(t *testing.T) {
	if _, err := Read(context.Background(), fake.NewClientset()); !apierrors.IsNotFound(err) {
		t.Errorf("got %v, want NotFound", err)
	}
}
