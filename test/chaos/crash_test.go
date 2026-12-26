package chaos

import (
	"context"
	"fmt"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/Manuel-dev01/vxlet/internal/chaos"
	driver "github.com/Manuel-dev01/vxlet/internal/csi"
	"github.com/Manuel-dev01/vxlet/internal/mapping"
	"github.com/Manuel-dev01/vxlet/internal/state"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	pointpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/point"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

// crash is one way to die: vxlet runs with a crash point, something brings it there, and it is started again.
type crash struct {
	with   []fakecontrol.Option // for the virtax cluster
	at     string               // as VXLET_CRASH_AT has it
	first  func(*world)         // what is there before, made by a vxlet with no crash point
	drive  func(*world)         // brings vxlet to the crash point
	away   func(*world)         // happens while no vxlet runs
	after  func(*world)         // is to be so once the invariants hold
	called string               // the test's name, when at does not tell it from the others
}

func runPod(w *world)    { w.pod("web") }
func removePod(w *world) { w.remove("web") }

// readyThenRemoved waits first, so that it is a whole pod that goes.
func readyThenRemoved(w *world) {
	w.pod("web")
	w.ready("web")
	w.remove("web")
}

func deployOne(w *world) { w.deploy("api", 1) }

func oneToTen(w *world) {
	w.deploy("api", 1)
	w.converges()
	w.scale("api", 10)
}

func tenToOne(w *world) {
	w.deploy("api", 1)
	w.converges()
	w.scale("api", 10)
	w.converges()
	w.scale("api", 1)
}

func podRuns(w *world) {
	w.Helper()
	if pod := w.get("web"); pod == nil || pod.Status.Phase != corev1.PodRunning || pod.Status.ContainerStatuses[0].RestartCount != 0 {
		w.Errorf("the pod is %+v", pod)
	}
}

func nothingIsLeft(w *world) {
	w.Helper()
	if pod, machines := w.get("web"), w.machines(); pod != nil || len(machines) != 0 {
		w.Errorf("there still are the pod %v and the machines %v", pod, machines)
	}
}

// onePoint wants one ready-point, of the first pod and pinned.
func onePoint(w *world) {
	w.Helper()
	point := func() *modelpb.Point {
		list, err := w.virtax.Point.List(w.Context(), &pointpb.ListRequest{Matching: &modelpb.Matching{Labels: state.ForCluster(clusterName, state.RoleReadyPoint)}})
		if err != nil {
			w.Fatal(err)
		}
		if len(list.GetPoints()) != 1 {
			w.Fatalf("there are %d points, want 1: %v", len(list.GetPoints()), list.GetPoints())
		}
		return list.GetPoints()[0]
	}
	w.until("the point is ready and pinned", func() bool { now := point(); return now.GetReady() && now.GetPinned() != nil })
}

// nineForks wants the first pod as it was, and all the others out of its memory.
func nineForks(w *world) {
	w.Helper()
	if forks := w.forks(); forks != 9 {
		w.Errorf("%d of 10 replicas were forked, want 9", forks)
	}
	onePoint(w)
}

// forkWeb has a second pod start from the memory of the first.
func forkWeb(w *world) {
	w.pod("web")
	w.ready("web")
	w.pod("copy", func(pod *corev1.Pod) { pod.Annotations = map[string]string{state.AnnotationForkOf: "web"} })
}

func webWasForked(w *world) {
	w.Helper()
	if from := w.machineOf("copy").GetLabels()[state.LabelForkedFrom]; from != "web" {
		w.Errorf("the pod copy was forked from %q", from)
	}
	w.until("the pod says what it was forked from", func() bool { return w.get("copy").Annotations[state.AnnotationForkedFrom] == "web" })
	noPointIsLeft(w)
}

func noPointIsLeft(w *world) {
	w.Helper()
	points, err := w.virtax.Point.List(w.Context(), &pointpb.ListRequest{})
	if err != nil || len(points.GetPoints()) != 0 {
		w.Errorf("the points %v are left, %v", points, err)
	}
	podRuns(w)
}

// showsSettings runs a pod with the files of a ConfigMap that has the keys old and stays.
func showsSettings(w *world) {
	if _, err := w.kube.CoreV1().ConfigMaps(w.namespace).Create(w.Context(), &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "settings"}, Data: map[string]string{"old": "1", "stays": "2"},
	}, metav1.CreateOptions{}); err != nil {
		w.Fatal(err)
	}
	w.pod("web", func(pod *corev1.Pod) {
		pod.Spec.Volumes = []corev1.Volume{{Name: "settings", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
			LocalObjectReference: corev1.LocalObjectReference{Name: "settings"}}}}}
		pod.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{Name: "settings", MountPath: "/settings"}}
	})
	w.ready("web")
	w.converges()
}

func otherKeys(w *world) {
	patch := []byte(`{"data":{"old":null,"new":"3"}}`)
	if _, err := w.kube.CoreV1().ConfigMaps(w.namespace).Patch(w.Context(), "settings", types.MergePatchType, patch, metav1.PatchOptions{}); err != nil {
		w.Fatal(err)
	}
}

func hasOtherFiles(w *world) {
	w.Helper()
	w.until("the pod has the files of the new keys only", func() bool {
		machine := w.machineOf("web")
		config, _ := mapping.AgentConfig(machine)
		files := map[string]string{} // by the path at which the container has them mounted
		for path, text := range w.fake.Files(machine.GetId()) {
			for _, bind := range config.Binds {
				if rest, is := strings.CutPrefix(path, bind.From+"/"); is {
					files[bind.Path+"/"+rest] = text
				}
			}
		}
		_, old := files["/settings/old"]
		return !old && files["/settings/stays"] == "2" && files["/settings/new"] == "3"
	})
	podRuns(w)
}

var twoWorkers = []fakecontrol.Option{fakecontrol.Workers("worker-1", "worker-2")}

// elsewhere is the worker of the two that the pod web is asked to go to.
func elsewhere(w *world) string { return w.get("web").Labels["elsewhere"] }

// moveWeb asks for a move that takes long enough for a controller to find it under way when it comes back.
func moveWeb(w *world) {
	w.fake.MovesTake(4 * time.Second)
	w.pod("web")
	w.ready("web")
	to := "worker-1"
	if w.machineOf("web").GetOn() == to {
		to = "worker-2"
	}
	patch := fmt.Sprintf(`{"metadata":{"labels":{"elsewhere":%q},"annotations":{%q:%q}}}`, to, state.AnnotationMoveTo, to)
	if _, err := w.kube.CoreV1().Pods(w.namespace).Patch(w.Context(), "web", types.MergePatchType, []byte(patch), metav1.PatchOptions{}); err != nil {
		w.Fatal(err)
	}
}

func webHasMoved(w *world) {
	w.Helper()
	w.until("the request for the move is taken off", func() bool { return w.get("web").Annotations[state.AnnotationMoveTo] == "" })
	if machine := w.machineOf("web"); machine.GetOn() != elsewhere(w) || machine.Moving != nil || machine.Arriving != nil {
		w.Errorf("the machine is %v, want it on %s", machine, elsewhere(w))
	}
	w.until("an event tells of the move", func() bool {
		events, err := w.kube.CoreV1().Events(w.namespace).List(w.Context(), metav1.ListOptions{FieldSelector: "involvedObject.name=web,reason=" + state.ReasonMoved})
		return err == nil && len(events.Items) == 1
	})
	if moves := w.fake.Calls("Machine.Move"); len(moves) != 1 {
		w.Errorf("the move was asked for %d times, want once", len(moves))
	}
	podRuns(w)
}

var crashes = []crash{
	{at: "create.after-root-copy", drive: runPod, after: podRuns},
	{at: "create.after-machine-create", drive: runPod, after: podRuns},
	{at: "create.before-status", drive: runPod, after: podRuns},
	{at: "delete.after-stop", drive: readyThenRemoved, after: nothingIsLeft},
	{at: "delete.after-remove", drive: readyThenRemoved, after: nothingIsLeft},
	{at: "delete.after-remove:4", drive: tenToOne, after: onePoint},
	{at: "capture.after-capture", drive: deployOne, after: onePoint},
	{at: "capture.before-pin", drive: deployOne, after: onePoint},
	{at: "fork.after-create", drive: oneToTen, after: nineForks},
	{at: "fork.after-create:6", drive: oneToTen, after: nineForks},
	{at: "fork.after-services", drive: oneToTen, after: nineForks},
	{at: "fork.after-services:6", drive: oneToTen, after: nineForks},

	// The world does not wait for vxlet. What was half made is not wanted any more when it comes back.
	{at: "create.after-root-copy", called: "removed meanwhile", drive: runPod, away: removePod, after: nothingIsLeft},
	{at: "create.after-machine-create", called: "removed meanwhile", drive: runPod, away: removePod, after: nothingIsLeft},
	{at: "capture.after-capture", called: "scaled to none meanwhile", drive: deployOne, away: func(w *world) { w.scale("api", 0) }},
	{at: "fork.after-create:3", called: "scaled down meanwhile", drive: oneToTen, away: func(w *world) { w.scale("api", 2) }, after: onePoint},

	{at: "podfork.after-capture", drive: forkWeb, after: webWasForked},
	{at: "podfork.after-capture", called: "removed meanwhile", drive: forkWeb, away: func(w *world) { w.remove("copy") }, after: noPointIsLeft},
	{at: "move.after-move-call", with: twoWorkers, drive: moveWeb, after: webHasMoved},
	{at: "move.after-move-call", called: "over meanwhile", with: twoWorkers, drive: moveWeb, away: func(w *world) {
		for machine := w.machineOf("web"); machine.Moving != nil || machine.GetOn() != elsewhere(w); machine = w.machineOf("web") {
			time.Sleep(50 * time.Millisecond)
		}
	}, after: webHasMoved},

	{at: "files.before-set", first: showsSettings, drive: otherKeys, after: hasOtherFiles},

	// Each of the five agents gets the table when vxlet starts, and then again when the endpoint is there. It dies
	// after two of them have that one.
	{at: "table.mid-push:7", first: func(w *world) {
		w.service("api")
		w.deploy("api", 5)
		w.converges()
	}, drive: func(w *world) {
		if err := w.checker.Hold(w.Context(), convergeTime); err != nil {
			w.Fatal(err)
		}
		w.endpoint("api", "10.44.0.200")
	}},

	{at: "csi.after-disk-create", drive: func(w *world) {
		if id, err := w.volume("data"); err == nil {
			w.Fatalf("the driver made the disk %s and answered, so it did not die", id)
		}
	}, after: volumeIsUsed},
}

func TestCrashes(t *testing.T) {
	for _, one := range crashes {
		name := one.at
		if one.called != "" {
			name += " " + one.called
		}
		t.Run(name, func(t *testing.T) {
			w := newWorld(t, one.with...)
			if one.first != nil {
				vxlet := w.start()
				one.first(w)
				vxlet.kill()
			}
			dying := w.begin(one.at)
			one.drive(w)
			want, _, _ := strings.Cut(one.at, ":")
			if at := w.killedAt(dying); at != want {
				t.Fatalf("vxlet was killed at %s, want %s", at, want)
			}
			if one.away != nil {
				one.away(w)
			}
			w.start()
			w.converges()
			if one.after != nil {
				one.after(w)
			}
		})
	}
}

// TestCrashesAreAll sees to it that a new crash point gets a case.
func TestCrashesAreAll(t *testing.T) {
	for _, point := range chaos.Points {
		if !slices.ContainsFunc(crashes, func(one crash) bool { name, _, _ := strings.Cut(one.at, ":"); return name == point }) {
			t.Errorf("no test has vxlet die at %s", point)
		}
	}
}

// service makes a Service of the pods with the label app, with no endpoint: nothing here plays the controller of
// EndpointSlices. Make it before the pods. Its variables go into every pod that starts later, so the ready-point of a
// ReplicaSet that is there does not do any more, and the next controller keeps it beside the new one for two minutes.
func (w *world) service(name string) {
	w.Helper()
	var before uint64
	if w.vxlet != nil {
		before = w.vxlet.table.Load()
	}
	if _, err := w.kube.CoreV1().Services(w.namespace).Create(w.Context(), &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       corev1.ServiceSpec{Selector: map[string]string{"app": name}, Ports: []corev1.ServicePort{{Port: 80}}},
	}, metav1.CreateOptions{}); err != nil {
		w.Fatal(err)
	}
	if w.vxlet != nil {
		w.until("vxlet knows of the Service "+name, func() bool { return w.vxlet.table.Load() > before })
	}
}

func (w *world) endpoint(service, address string) {
	w.Helper()
	yes, port, protocol := true, int32(80), corev1.ProtocolTCP
	if _, err := w.kube.DiscoveryV1().EndpointSlices(w.namespace).Create(w.Context(), &discoveryv1.EndpointSlice{
		ObjectMeta:  metav1.ObjectMeta{GenerateName: service + "-", Labels: map[string]string{discoveryv1.LabelServiceName: service}},
		AddressType: discoveryv1.AddressTypeIPv4,
		Endpoints:   []discoveryv1.Endpoint{{Addresses: []string{address}, Conditions: discoveryv1.EndpointConditions{Ready: &yes}}},
		Ports:       []discoveryv1.EndpointPort{{Port: &port, Protocol: &protocol}},
	}, metav1.CreateOptions{}); err != nil {
		w.Fatal(err)
	}
}

// volume asks the CSI driver for a volume, as Kubernetes' provisioner does, which asks again with the same name
// until it has an answer.
func (w *world) volume(claim string) (id string, err error) {
	w.Helper()
	made, err := w.kube.CoreV1().PersistentVolumeClaims(w.namespace).Get(w.Context(), claim, metav1.GetOptions{})
	if err != nil {
		class := "vxlet"
		if made, err = w.kube.CoreV1().PersistentVolumeClaims(w.namespace).Create(w.Context(), &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: claim},
			Spec: corev1.PersistentVolumeClaimSpec{
				StorageClassName: &class, AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				Resources: corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}},
			},
		}, metav1.CreateOptions{}); err != nil {
			w.Fatal(err)
		}
	}
	conn, err := grpc.NewClient("passthrough:csi", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return new(net.Dialer).DialContext(ctx, "unix", w.socket)
		}))
	if err != nil {
		w.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	identity := csi.NewIdentityClient(conn)
	w.until("the CSI driver answers", func() bool {
		_, err := identity.Probe(w.Context(), &csi.ProbeRequest{})
		return err == nil
	})
	answer, err := csi.NewControllerClient(conn).CreateVolume(w.Context(), &csi.CreateVolumeRequest{
		Name: "pvc-" + string(made.UID), CapacityRange: &csi.CapacityRange{RequiredBytes: 1 << 30},
		VolumeCapabilities: []*csi.VolumeCapability{{
			AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{}},
			AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
		}},
	})
	return answer.GetVolume().GetVolumeId(), err
}

// volumeIsUsed asks for the volume again, binds it as the provisioner would, and has a pod use it.
func volumeIsUsed(w *world) {
	w.Helper()
	id, err := w.volume("data")
	if err != nil {
		w.Fatal(err)
	}
	disks, err := w.virtax.Disk.List(w.Context(), &diskpb.ListRequest{Matching: &modelpb.Matching{Labels: state.ForCluster(clusterName, state.RoleVolume)}})
	if err != nil {
		w.Fatal(err)
	}
	if len(disks.GetDisks()) != 1 || disks.GetDisks()[0].GetId() != id {
		w.Fatalf("the volume is the disk %s, and there are %v", id, disks.GetDisks())
	}

	claims := w.kube.CoreV1().PersistentVolumeClaims(w.namespace)
	claim, err := claims.Get(w.Context(), "data", metav1.GetOptions{})
	if err != nil {
		w.Fatal(err)
	}
	volume, err := w.kube.CoreV1().PersistentVolumes().Create(w.Context(), &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-" + string(claim.UID)},
		Spec: corev1.PersistentVolumeSpec{
			Capacity: claim.Spec.Resources.Requests, AccessModes: claim.Spec.AccessModes, StorageClassName: "vxlet",
			PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimRetain,
			ClaimRef:                      &corev1.ObjectReference{Kind: "PersistentVolumeClaim", Namespace: claim.Namespace, Name: claim.Name, UID: claim.UID},
			PersistentVolumeSource: corev1.PersistentVolumeSource{CSI: &corev1.CSIPersistentVolumeSource{
				Driver: driver.DriverName, VolumeHandle: id, FSType: "ext4",
			}},
		},
	}, metav1.CreateOptions{})
	if err != nil {
		w.Fatal(err)
	}
	claim.Spec.VolumeName = volume.Name
	if claim, err = claims.Update(w.Context(), claim, metav1.UpdateOptions{}); err != nil {
		w.Fatal(err)
	}
	claim.Status = corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound, AccessModes: claim.Spec.AccessModes, Capacity: claim.Spec.Resources.Requests}
	if _, err = claims.UpdateStatus(w.Context(), claim, metav1.UpdateOptions{}); err != nil {
		w.Fatal(err)
	}
	w.pod("web", func(pod *corev1.Pod) {
		pod.Spec.Volumes = []corev1.Volume{{Name: "data", VolumeSource: corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data"}}}}
		pod.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{Name: "data", MountPath: "/data"}}
	})
	w.ready("web")
	w.converges()
	for _, device := range w.machineOf("web").GetShape().GetDevices() {
		if device.GetBlock().GetDisk() == id {
			return
		}
	}
	w.Errorf("the machine of the pod does not have the volume's disk %s", id)
}
