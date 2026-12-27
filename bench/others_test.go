package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/Manuel-dev01/vxlet/bench/load"
	"github.com/Manuel-dev01/vxlet/internal/report"
	"github.com/Manuel-dev01/vxlet/internal/state"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	clusterapi "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/cluster"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	pointpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/point"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

// withLoad has a pod with the load generator, which sends nothing and tells of 1000 requests.
func (w *world) withLoad(kube *fake.Clientset, failed int) (began *atomic.Pointer[time.Time]) {
	began = &atomic.Pointer[time.Time]{}
	kube.PrependReactor("create", "pods", func(action clienttesting.Action) (bool, runtime.Object, error) {
		pod := action.(clienttesting.CreateAction).GetObject().(*corev1.Pod)
		if pod.Name == "" {
			pod.Name = pod.GenerateName + "x"
		}
		pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
		return false, nil, nil
	})
	kube.PrependWatchReactor("pods", func(action clienttesting.Action) (bool, watch.Interface, error) {
		all, err := w.tracker.Watch(action.GetResource(), action.GetNamespace())
		if err != nil {
			return true, nil, err
		}
		return true, watch.Filter(all, func(event watch.Event) (watch.Event, bool) { // the fake takes no notice of the selector
			pod, ok := event.Object.(*corev1.Pod)
			return event, ok && pod.Labels["app"] == "model"
		}), nil
	})
	w.url, w.rate, w.toolbox, w.around = "http://model/", 200, "busybox", 20*time.Millisecond
	w.loadgen = func() ([]byte, error) { return []byte("ELF"), nil }
	w.stream = func(_ context.Context, pod *corev1.Pod, stdin io.Reader, stdout io.Writer, command ...string) error {
		if !strings.HasPrefix(pod.Name, "bench-load-") {
			return fmt.Errorf("the load comes from %s", pod.Name)
		}
		now := time.Now()
		if command[0] == generatorAt {
			began.Store(&now)
		}
		sent, err := io.ReadAll(stdin)
		if err != nil {
			return err
		}
		if command[0] == "sh" {
			if string(sent) != "ELF" {
				return fmt.Errorf("the load generator arrives as %q", sent)
			}
			return nil
		}
		return json.NewEncoder(stdout).Encode(load.Report{Sent: 1000, Failed: failed, WorstMS: 31})
	}
	return began
}

func (w *world) samplesOf(t *testing.T) map[string][]float64 {
	t.Helper()
	all, err := readSamples([]string{w.out})
	if err != nil {
		t.Fatal(err)
	}
	of := map[string][]float64{}
	for _, one := range all {
		of[one.Figure] = append(of[one.Figure], one.Value)
	}
	return of
}

func (w *world) prints(t *testing.T, want ...string) {
	t.Helper()
	var table bytes.Buffer
	if err := printFigures(&table, []string{w.out}); err != nil {
		t.Fatal(err)
	}
	for _, one := range want {
		if !strings.Contains(table.String(), one) {
			t.Errorf("no %q in\n%s", one, table.String())
		}
	}
	if strings.Contains(table.String(), "| Scale |") {
		t.Errorf("there is a table of a scenario that was not run:\n%s", table.String())
	}
}

// left fails when a pod that the bench made is still there.
func (w *world) left(t *testing.T) {
	t.Helper()
	pods, err := w.kube.CoreV1().Pods("default").List(t.Context(), metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for _, pod := range pods.Items {
		if strings.HasPrefix(pod.Name, "bench-") {
			t.Errorf("the pod %s is left", pod.Name)
		}
	}
}

// movable is a world of one pod on two workers, which vxlet moves when it is asked to.
func movable(t *testing.T, end func(*report.Move)) *world {
	w := newWorld(t, false)
	control := fakecontrol.New(t)
	kube := w.kube.(*fake.Clientset)
	w.virtax, w.runs = control.Dial(), 3
	w.withLoad(kube, 1)
	w.want(1)
	on := &atomic.Pointer[string]{}
	on.Store(proto.String("worker-1"))
	control.Override("Machine.List", func(context.Context, proto.Message) (proto.Message, error) {
		w.mu.Lock()
		defer w.mu.Unlock()
		return &machinepb.ListAnswer{Machines: []*clusterpb.Placed{{Id: "mch_1", On: on.Load(), Labels: map[string]string{state.LabelPodUID: string(w.pods[0].UID)}}}}, nil
	})
	control.Override("Cluster.Nodes", func(context.Context, proto.Message) (proto.Message, error) {
		answer := &clusterapi.NodesAnswer{}
		for name, is := range map[string]clusterpb.Membership{"worker-0": clusterpb.Membership_MEMBERSHIP_DRAINING, "worker-1": clusterpb.Membership_MEMBERSHIP_SERVING, "worker-2": clusterpb.Membership_MEMBERSHIP_SERVING} {
			answer.Members = append(answer.Members, &clusterpb.Member{Health: clusterpb.Health_HEALTH_ALIVE, Membership: is,
				Node: &clusterpb.Learner{Kind: &clusterpb.Learner_Worker{Worker: &clusterpb.Worker{Name: name}}}})
		}
		return answer, nil
	})
	var moves []report.Move
	kube.PrependReactor("patch", "pods", func(action clienttesting.Action) (bool, runtime.Object, error) {
		var patch corev1.Pod
		if err := json.Unmarshal(action.(clienttesting.PatchAction).GetPatch(), &patch); err != nil {
			return true, nil, err
		}
		to := patch.Annotations[state.AnnotationMoveTo]
		go func() {
			time.Sleep(50 * time.Millisecond)
			move := report.Move{Namespace: "default", Pod: action.(clienttesting.PatchAction).GetName(), From: *on.Load(), To: to, HeldStillMS: new(int64(12)), At: time.Now()}
			end(&move)
			on.Store(&move.To)
			moves = append(moves, move)
			text, _ := json.Marshal(report.Status{Node: "virtax-amd64", Moves: moves})
			_ = w.tracker.Delete(corev1.SchemeGroupVersion.WithResource("configmaps"), report.Namespace, report.Name)
			_ = w.tracker.Create(corev1.SchemeGroupVersion.WithResource("configmaps"), &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Namespace: report.Namespace, Name: report.Name}, Data: map[string]string{"virtax-amd64.json": string(text)},
			}, report.Namespace)
		}()
		return true, &corev1.Pod{}, nil
	})
	return w
}

func TestMoves(t *testing.T) {
	unheard := 0
	w := movable(t, func(m *report.Move) {
		if unheard++; unheard == 2 {
			m.HeldStillMS = nil
		}
	})
	if err := w.moves(t.Context()); err != nil {
		t.Fatal(err)
	}
	of := w.samplesOf(t)
	if len(of[figureMoved]) != 3 || len(of[figurePause]) != 2 || of[figurePause][0] != 12 || !slices.Equal(of[figureFailed], []float64{1, 1, 1}) || !slices.Equal(of[figureSame], []float64{1, 1, 1}) {
		t.Errorf("samples %v", of)
	}
	for _, took := range of[figureMoved] {
		if took < 0.05 || took > 1 {
			t.Errorf("a move took %v s, and 0.05 s went by", took)
		}
	}
	w.prints(t, "| 3 | 12 ms | 12 ms |", "| 3 of 3000 | 31 ms | 3 of 3 |", "The pause was heard of 2 of the 3 moves")
	w.left(t)
}

func TestMovesThatAreCalledOff(t *testing.T) {
	n := 0
	w := movable(t, func(m *report.Move) {
		if n++; n == 2 {
			m.Error, m.To = "worker-2 did not take the last of the machine", m.From
		}
	})
	if err := w.moves(t.Context()); err != nil {
		t.Fatal(err)
	}
	if of := w.samplesOf(t); len(of[figureMoved]) != 2 || len(of[figureStayed]) != 1 || len(of[figureRequests]) != 3 {
		t.Errorf("samples %v", of)
	}
	w.prints(t, "| 2 | 12 ms | 12 ms |", "| 3 of 3000 | 31 ms | 2 of 2 |", "going on where it was: 1 more moves")
	w.left(t)
}

func TestMovesThatFail(t *testing.T) {
	for name, c := range map[string]struct {
		end  func(*report.Move)
		want string
	}{
		"it is not moved":    {func(m *report.Move) { m.Error = "no worker has room" }, "vxlet did not move it: no worker has room"},
		"it goes elsewhere":  {func(m *report.Move) { m.To = "worker-7" }, "it went to worker-7 and not to worker-2"},
		"nobody tells of it": {func(m *report.Move) { m.Pod = "other" }, "never: vxlet tells of the move"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			w := movable(t, c.end)
			w.limit = time.Second
			if err := w.moves(t.Context()); err == nil || !strings.Contains(err.Error(), c.want) {
				t.Errorf("error %v, want %q", err, c.want)
			}
			w.left(t)
		})
	}
}

func TestHPA(t *testing.T) {
	w := newWorld(t, true)
	kube := w.kube.(*fake.Clientset)
	began := w.withLoad(kube, 0)
	w.to, w.deployment = 5, "model"
	w.want(1)
	// It sees the load after 300 ms and asks for three, and for five some time later.
	kube.PrependReactor("get", "horizontalpodautoscalers", func(action clienttesting.Action) (bool, runtime.Object, error) {
		object, err := w.tracker.Get(action.GetResource(), "default", action.(clienttesting.GetAction).GetName())
		if err != nil {
			return true, nil, err
		}
		is := object.(*autoscalingv2.HorizontalPodAutoscaler).DeepCopy()
		is.Status = autoscalingv2.HorizontalPodAutoscalerStatus{DesiredReplicas: 1, CurrentMetrics: []autoscalingv2.MetricStatus{{}}}
		if at := began.Load(); at != nil {
			if since := time.Since(*at); since > 300*time.Millisecond {
				is.Status.DesiredReplicas = 3
				w.want(3)
			}
		}
		return true, is, nil
	})
	kube.PrependReactor("delete", "horizontalpodautoscalers", func(clienttesting.Action) (bool, runtime.Object, error) {
		began.Store(nil)
		return false, nil, nil
	})
	if err := w.hpa(t.Context()); err != nil {
		t.Fatal(err)
	}
	of := w.samplesOf(t)
	if len(of[figureTotal]) != 2 || !slices.Equal(of[figureWanted], []float64{3, 3}) {
		t.Fatalf("samples %v", of)
	}
	for i, total := range of[figureTotal] {
		detect, actuate := of[figureDetect][i], of[figureActuate][i]
		if detect < 0.3 || detect > 1 || actuate < 0 || total < detect-0.001 && actuate > 0 {
			t.Errorf("detect %v, actuate %v, total %v", detect, actuate, total)
		}
	}
	w.prints(t, "| fork | 2 | 0.")
	w.left(t)
	if len(w.pods) != 1 {
		t.Errorf("%d replicas are left", len(w.pods))
	}
	if all, err := kube.AutoscalingV2().HorizontalPodAutoscalers("default").List(t.Context(), metav1.ListOptions{}); err != nil || len(all.Items) > 0 {
		t.Errorf("the autoscaler is left: %v, %v", all, err)
	}
}

// postgres is a world of a pod with a volume, of which snapshots are taken.
func postgres(t *testing.T) *world {
	w := newWorld(t, false)
	kube := w.kube.(*fake.Clientset)
	w.pod, w.check = "db-0", "count"
	class := "vxlet"
	size := corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")}
	for _, object := range []runtime.Object{
		&corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "data-db-0"},
			Spec:   corev1.PersistentVolumeClaimSpec{StorageClassName: &class, AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOncePod}, Resources: corev1.VolumeResourceRequirements{Requests: size}},
			Status: corev1.PersistentVolumeClaimStatus{Capacity: size}},
		&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "db-0", Labels: map[string]string{"app": "db"}}, Spec: corev1.PodSpec{
			NodeName: "virtax-amd64", Hostname: "db-0", Subdomain: "db",
			Containers: []corev1.Container{{Name: "main", Image: "postgres", VolumeMounts: []corev1.VolumeMount{{Name: "data", MountPath: "/d"}, {Name: "kube-api-access-1", MountPath: "/t"}}}},
			Volumes: []corev1.Volume{{Name: "data", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data-db-0"}}},
				{Name: "kube-api-access-1", VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{}}}},
		}},
	} {
		if err := w.tracker.Add(object); err != nil {
			t.Fatal(err)
		}
	}
	objects := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{snapshots: "VolumeSnapshotList"})
	objects.PrependReactor("create", "volumesnapshots", func(action clienttesting.Action) (bool, runtime.Object, error) {
		made := action.(clienttesting.CreateAction).GetObject().(*unstructured.Unstructured)
		if of, _, _ := unstructured.NestedString(made.Object, "spec", "source", "persistentVolumeClaimName"); of != "data-db-0" {
			return true, nil, fmt.Errorf("a snapshot of %q", of)
		}
		time.AfterFunc(100*time.Millisecond, func() {
			ready := made.DeepCopy()
			_ = unstructured.SetNestedField(ready.Object, true, "status", "readyToUse")
			_ = objects.Tracker().Update(snapshots, ready, "default")
		})
		return false, nil, nil
	})
	w.objects = objects
	kube.PrependReactor("create", "pods", func(action clienttesting.Action) (bool, runtime.Object, error) {
		pod := action.(clienttesting.CreateAction).GetObject().(*corev1.Pod).DeepCopy()
		if spec := pod.Spec; spec.NodeName != "" || spec.Hostname != "" || len(spec.Volumes) != 1 || spec.Volumes[0].PersistentVolumeClaim.ClaimName != pod.Name || len(spec.Containers[0].VolumeMounts) != 1 || len(pod.Labels) > 0 {
			return true, nil, fmt.Errorf("the pod with the copy is %+v", pod)
		}
		time.AfterFunc(150*time.Millisecond, func() {
			pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
			_ = w.tracker.Update(corev1.SchemeGroupVersion.WithResource("pods"), pod, "default")
		})
		return false, nil, nil
	})
	w.exec = func(context.Context, *corev1.Pod, ...string) ([]byte, error) { return []byte("5000000\n"), nil }
	return w
}

func TestSnapshot(t *testing.T) {
	w := postgres(t)
	if err := w.snapshot(t.Context()); err != nil {
		t.Fatal(err)
	}
	of := w.samplesOf(t)
	for i := range 2 {
		if len(of[figureSnapshot]) != 2 || of[figureSnapshot][i] < 0.1 || of[figureSnapshot][i] > 0.5 || len(of[figureRestore]) != 2 || of[figureRestore][i] < 0.15 || of[figureRestore][i] > 0.6 {
			t.Fatalf("samples %v", of)
		}
	}
	w.prints(t, "| VolumeSnapshot until it can be used | 2 | 0.1", "| Claim of the snapshot until a pod with it is ready | 2 | 0.")
	w.left(t)
	claims, err := w.kube.CoreV1().PersistentVolumeClaims("default").List(t.Context(), metav1.ListOptions{})
	taken, err2 := w.objects.Resource(snapshots).Namespace("default").List(t.Context(), metav1.ListOptions{})
	if err := errors.Join(err, err2); err != nil || len(claims.Items) != 1 || len(taken.Items) != 0 {
		t.Errorf("%d claims and %d snapshots are left, %v", len(claims.Items), len(taken.Items), err)
	}
}

func TestSnapshotOfOtherData(t *testing.T) {
	w := postgres(t)
	w.exec = func(_ context.Context, pod *corev1.Pod, _ ...string) ([]byte, error) {
		return []byte("rows of " + pod.Name), nil
	}
	if err := w.snapshot(t.Context()); err == nil || !strings.Contains(err.Error(), `"rows of bench-db-0-0" in the copy, and "rows of db-0" in the source`) {
		t.Errorf("error %v", err)
	}
	w.left(t)
}

func TestPrimitives(t *testing.T) {
	w := newWorld(t, false)
	control := fakecontrol.New(t, fakecontrol.PointsReadyAtOnce())
	w.virtax, w.image = control.Dial(), "docker.io/library/alpine"
	control.OnExec(func(context.Context, fakecontrol.Command) (fakecontrol.Ran, error) { return fakecontrol.Ran{}, nil })
	if err := w.primitives(t.Context()); err == nil || !strings.Contains(err.Error(), "start a pod of it first") {
		t.Errorf("without a disk of the image: %v", err)
	}
	ours := state.ForCluster("test", state.RolePod).With(state.LabelPodUID, "u")
	made, err := w.virtax.Disk.FromImage(t.Context(), &diskpb.FromImageRequest{Image: "alpine", Described: &modelpb.Described{Labels: &modelpb.Labels{
		Labels: state.ForCluster("test", state.RoleImage).With(state.LabelImage, w.image)}}})
	if err == nil {
		_, err = w.virtax.DiskReady(t.Context(), made.GetId())
	}
	if err == nil {
		_, err = w.virtax.Disk.Copy(t.Context(), &diskpb.CopyRequest{Disk: made.GetId(), Described: &modelpb.Described{Labels: &modelpb.Labels{Labels: ours}}})
	}
	if err != nil {
		t.Fatal(err)
	}
	if err := w.primitives(t.Context()); err != nil {
		t.Fatal(err)
	}
	of := w.samplesOf(t)
	for _, one := range docsSay {
		if len(of[one.figure]) != 2 {
			t.Errorf("%s: %v", one.figure, of[one.figure])
		}
	}
	w.prints(t, "| 0.685 s |", "| Start from a point, until it answers a command | 2 |")

	all := &modelpb.Matching{Labels: map[string]string{state.LabelCluster: "test"}}
	machines, err := w.virtax.Machine.List(t.Context(), &machinepb.ListRequest{Matching: all})
	points, err2 := w.virtax.Point.List(t.Context(), &pointpb.ListRequest{Matching: all})
	disks, err3 := w.virtax.Disk.List(t.Context(), &diskpb.ListRequest{Matching: all, Frozen: proto.Bool(false)})
	if err := errors.Join(err, err2, err3); err != nil {
		t.Fatal(err)
	}
	if len(machines.GetMachines()) > 0 || len(points.GetPoints()) > 0 || len(disks.GetDisks()) != 2 || slices.ContainsFunc(disks.GetDisks(), func(d *modelpb.Disk) bool { return d.GetLabels()[state.LabelRole] == string(roleBench) }) {
		t.Errorf("left are %v, %v, %v, want only the disks of the image and the pod", machines, points, disks)
	}
}

func TestPauseOfManyMoves(t *testing.T) {
	k := kind{1, 1, modeMove}
	values := map[string]map[kind][]float64{figureMoved: {}, figurePause: {}}
	for i := range 100 {
		values[figureMoved][k] = append(values[figureMoved][k], 1)
		values[figurePause][k] = append(values[figurePause][k], float64(100+i))
	}
	var out bytes.Buffer
	printOthers(&out, values, []kind{k})
	if want := "| 100 | 150 ms | 189 ms | 198 ms | 199 ms | 1.00 s |"; !strings.Contains(out.String(), want) {
		t.Errorf("no %q in\n%s", want, out.String())
	}
}
