package provider

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	authv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	appsv1listers "k8s.io/client-go/listers/apps/v1"
	certificateslisters "k8s.io/client-go/listers/certificates/v1"
	corev1listers "k8s.io/client-go/listers/core/v1"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/record"

	"github.com/Manuel-dev01/vxlet/agent/guest/guesttest"
	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/internal/forkscale"
	"github.com/Manuel-dev01/vxlet/internal/mapping"
	"github.com/Manuel-dev01/vxlet/internal/state"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	secretpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/secret"
	initpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/init"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

// inGuest is the agent in a fake machine, which a test can have hang.
type inGuest struct {
	*guesttest.Machine
	r *rig
}

// Register has the calls come here, and not to the Server at once.
func (g inGuest) Register(to grpc.ServiceRegistrar) {
	initpb.RegisterGuestServer(to, g.Machine)
	agentv1.RegisterAgentServer(to, g)
}

func (g inGuest) Status(ctx context.Context, r *agentv1.StatusRequest) (*agentv1.PodStatus, error) {
	if g.r.hangs.Load() {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	status, err := g.Machine.Status(ctx, r)
	if g.r.script != nil && err == nil {
		g.r.script.tell(status)
	}
	if err == nil && g.r.oldAgents.Load() {
		status.Ephemeral = false
	}
	return status, err
}

func (g inGuest) Probe(ctx context.Context, r *agentv1.ProbeRequest) (*agentv1.ProbeResult, error) {
	if g.r.hangs.Load() || g.r.probeHangs.Load() {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if answer := g.probesNap(ctx, r); answer != nil { // sleep_test.go
		return answer, nil
	}
	return &agentv1.ProbeResult{Success: true}, nil
}

func (g inGuest) Reidentify(ctx context.Context, to *agentv1.Identity) (*agentv1.Reidentified, error) {
	if instead := g.r.reidentify.Load(); instead != nil {
		if answer, err := (*instead)(to); answer != nil || err != nil {
			return answer, err
		}
	}
	return g.Machine.Reidentify(ctx, to)
}

// rig is a fake cluster with a provider.
type rig struct {
	*Provider
	t          *testing.T
	cluster    *fakecontrol.Control
	api        *client.Client
	kube       *fake.Clientset
	pods       cache.Indexer
	configMaps cache.Indexer
	secrets    cache.Indexer
	sets       cache.Indexer
	claims     cache.Indexer
	volumes    cache.Indexer
	bundles    cache.Indexer
	table      atomic.Pointer[agentv1.ServiceTable]
	image      *modelpb.Disk
	events     *record.FakeRecorder
	// keepUnready is for the next controller: how long a pod may wait for its capture before it is Ready.
	keepUnready time.Duration
	stopNow     context.CancelFunc
	// hangs has every agent answer nothing, and probeHangs only no probe.
	hangs, probeHangs atomic.Bool
	// oldAgents has them not know ephemeral containers.
	oldAgents atomic.Bool
	// guestMemory is what every guest says it has, when that is not 0.
	guestMemory atomic.Uint64
	agents      sync.Map // inGuest by machine
	logs        string
	// script is what the agents say of the containers of a pod with several.
	script *script
	// reidentify answers in the place of the agents, when it is set and gives something.
	reidentify atomic.Pointer[func(*agentv1.Identity) (*agentv1.Reidentified, error)]
	nap        atomic.Pointer[nap]      // sleep_test.go
	boots      func(*guesttest.Machine) // beside_real_test.go
	endFails   atomic.Int32             // so many calls to End fail
	killFails  atomic.Int32             // and so many to Kill

	mu   sync.Mutex
	told []*corev1.Pod
}

func newRig(t *testing.T, options ...fakecontrol.Option) *rig {
	t.Helper()
	boot := guesttest.Boots(t)
	index := func() cache.Indexer {
		return cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	}
	r := &rig{
		t: t, kube: fake.NewClientset(), pods: index(), configMaps: index(), secrets: index(), sets: index(), claims: index(), volumes: index(), bundles: index(), events: record.NewFakeRecorder(1000),
		keepUnready: 300 * time.Millisecond, // most tests are not about it, and let no point be ready
	}
	r.logs = t.TempDir()
	r.cluster = fakecontrol.New(t, append(options, fakecontrol.GuestService(agentv1.ServiceName, func(host fakecontrol.Host, from any) fakecontrol.Guest {
		in := inGuest{boot(host, from), r}
		if r.boots != nil && from == nil {
			r.boots(in.Machine)
		}
		r.agents.Store(host.Machine(), in)
		return in
	}))...)
	r.api = r.cluster.Dial()
	r.kube.PrependReactor("create", "serviceaccounts", func(action clienttesting.Action) (bool, runtime.Object, error) {
		if action.GetSubresource() != "token" {
			return false, nil, nil
		}
		request := action.(clienttesting.CreateAction).GetObject().(*authv1.TokenRequest)
		return true, &authv1.TokenRequest{Status: authv1.TokenRequestStatus{Token: "token for " + request.Spec.BoundObjectRef.Name}}, nil
	})
	r.table.Store(&agentv1.ServiceTable{Version: 5})
	made, err := r.api.Disk.FromImage(t.Context(), &diskpb.FromImageRequest{Image: "nginx", Described: &modelpb.Described{
		Name: proto.String("img-0"), Labels: &modelpb.Labels{Labels: state.ForCluster("test", state.RoleImage).
			With(state.LabelImage, "docker.io/library/nginx").With(state.LabelImageDigest, "sha256:0a1b")}}})
	if err != nil {
		t.Fatal(err)
	}
	if r.image, err = r.api.DiskReady(t.Context(), made.Id); err != nil {
		t.Fatal(err)
	}
	r.restart()
	return r
}

// restart is a controller that ends, and another that starts with nothing in memory.
func (r *rig) restart() {
	r.t.Helper()
	if r.stopNow != nil {
		r.stopNow()
		r.workers.Wait() // two controllers never run at once
	}
	ctx, stop := context.WithCancel(r.t.Context())
	r.stopNow = stop
	network, err := EnsureNetwork(ctx, r.api, "test")
	if err != nil {
		r.t.Fatal(err)
	}
	services := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	var p *Provider // the one that these forks are for, also after another restart
	forks := forkscale.New(ctx, forkscale.Config{
		Virtax: r.api, Cluster: "test", Node: "virtax-amd64", Pods: corev1listers.NewPodLister(r.pods), ReplicaSets: appsv1listers.NewReplicaSetLister(r.sets),
		KeepUnready: r.keepUnready,
		Changed:     func(rs types.UID) { p.ForksChanged(rs) },
	})
	p = New(ctx, Config{
		Virtax: r.api, Kube: r.kube,
		Cluster: mapping.Cluster{Name: "test", NetworkID: network, NodeName: "virtax-amd64", HostIP: "10.64.255.250",
			Domain: "cluster.local", DNS: "10.43.0.10", ServiceCIDR: "10.43.0.0/16"},
		Pods: corev1listers.NewPodLister(r.pods), ConfigMaps: corev1listers.NewConfigMapLister(r.configMaps),
		Secrets: corev1listers.NewSecretLister(r.secrets), Services: corev1listers.NewServiceLister(services),
		Image:        func(context.Context, *corev1.Pod, *corev1.Container) (*modelpb.Disk, error) { return r.image, nil },
		TrustBundles: certificateslisters.NewClusterTrustBundleLister(r.bundles),
		Table:        r.table.Load, Events: r.events, Forks: forks, AgentVersion: "test", LogDir: r.logs,
		Claims: corev1listers.NewPersistentVolumeClaimLister(r.claims), Volumes: corev1listers.NewPersistentVolumeLister(r.volumes),
	})
	r.Provider = p
	r.crashFirst, r.crashMost = 300*time.Millisecond, 400*time.Millisecond
	r.NotifyPods(ctx, func(pod *corev1.Pod) {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.told = append(r.told, pod)
		// As the API server does, for a controller that starts later.
		patch, _ := json.Marshal([]map[string]any{
			{"op": "test", "path": "/metadata/uid", "value": pod.UID}, {"op": "add", "path": "/status", "value": pod.Status},
		})
		if now, err := r.kube.CoreV1().Pods(pod.Namespace).Patch(ctx, pod.Name, types.JSONPatchType, patch, metav1.PatchOptions{}, "status"); err == nil {
			_ = r.pods.Update(now)
		}
	})
	go func() { _ = r.Run(ctx) }()
	go func() { _ = forks.Run(ctx) }()
}

func podOf(name string, change ...func(*corev1.Pod)) *corev1.Pod {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: name, UID: types.UID("6f1c2d3e-0000-4000-8000-" + fmt.Sprintf("%012x", len(name)*4096+int(name[0])))},
		Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyAlways, Containers: []corev1.Container{{Name: "main", Image: "nginx"}},
			Volumes: []corev1.Volume{{Name: "access", VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{
				Sources: []corev1.VolumeProjection{{ServiceAccountToken: &corev1.ServiceAccountTokenProjection{Path: "token"}}},
			}}}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodPending, QOSClass: corev1.PodQOSBestEffort},
	}
	pod.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{Name: "access", MountPath: "/var/run/secrets/kubernetes.io/serviceaccount"}}
	for _, one := range change {
		one(pod)
	}
	return pod
}

// create puts a pod in Kubernetes and hands it over, as virtual-kubelet does.
func (r *rig) create(pod *corev1.Pod) {
	r.t.Helper()
	if _, err := r.kube.CoreV1().Pods(pod.Namespace).Create(r.t.Context(), pod, metav1.CreateOptions{}); err != nil {
		r.t.Fatal(err)
	}
	_ = r.pods.Add(pod)
	if err := r.CreatePod(r.t.Context(), pod); err != nil {
		r.t.Fatal(err)
	}
}

// gone takes a pod out of Kubernetes.
func (r *rig) gone(pod *corev1.Pod) {
	_ = r.pods.Delete(pod)
	_ = r.kube.CoreV1().Pods(pod.Namespace).Delete(r.t.Context(), pod.Name, metav1.DeleteOptions{})
}

func (r *rig) until(what string, is func() bool) {
	r.t.Helper()
	for end := time.Now().Add(10 * time.Second); !is(); time.Sleep(2 * time.Millisecond) {
		if time.Now().After(end) {
			r.mu.Lock()
			defer r.mu.Unlock()
			var last any
			if len(r.told) > 0 {
				last = r.told[len(r.told)-1].Status
			}
			r.t.Fatalf("never: %s; last told: %+v", what, last)
		}
	}
}

// status is what was last told of a pod.
func (r *rig) status(pod *corev1.Pod) corev1.PodStatus {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, one := range slices.Backward(r.told) {
		if one.UID == pod.UID {
			return one.Status
		}
	}
	return corev1.PodStatus{}
}

func is(status corev1.PodStatus, kind corev1.PodConditionType) bool {
	return slices.ContainsFunc(status.Conditions, func(c corev1.PodCondition) bool { return c.Type == kind && c.Status == corev1.ConditionTrue })
}

func (r *rig) ready(pod *corev1.Pod) {
	r.t.Helper()
	r.until(pod.Name+" is ready", func() bool { return is(r.status(pod), corev1.PodReady) })
}

func waits(status corev1.PodStatus) string {
	if len(status.ContainerStatuses) == 0 || status.ContainerStatuses[0].State.Waiting == nil {
		return ""
	}
	return status.ContainerStatuses[0].State.Waiting.Reason
}

func (r *rig) machines() []*clusterpb.Placed {
	r.t.Helper()
	list, err := r.api.Machine.List(r.t.Context(), &machinepb.ListRequest{})
	if err != nil {
		r.t.Fatal(err)
	}
	return list.GetMachines()
}

// left counts what the pods have in the cluster, without the image.
func (r *rig) left() (machines, disks, stores int) {
	r.t.Helper()
	list, err := r.api.Disk.List(r.t.Context(), &diskpb.ListRequest{
		Matching: &modelpb.Matching{Labels: state.ForCluster("test", state.RolePod)}, Frozen: proto.Bool(false), // those are of points
	})
	if err != nil {
		r.t.Fatal(err)
	}
	secrets, err := r.api.Secret.ListStores(r.t.Context(), &secretpb.ListStoresRequest{})
	if err != nil {
		r.t.Fatal(err)
	}
	return len(r.machines()), len(list.GetDisks()), len(secrets.GetStores())
}

func (r *rig) nothingLeft() {
	r.t.Helper()
	r.until("nothing is left of the pod", func() bool { m, d, s := r.left(); return m+d+s == 0 })
}

func TestColdPod(t *testing.T) {
	r := newRig(t)
	r.table.Store(nil)
	pod := podOf("web")
	r.create(pod)
	r.until("the container runs", func() bool { return r.status(pod).Phase == corev1.PodRunning })
	if is(r.status(pod), corev1.PodReady) {
		t.Error("ready before it has any Services")
	}
	r.table.Store(&agentv1.ServiceTable{Version: 9})
	r.Wake()
	r.ready(pod)

	machine := r.machines()[0]
	status := r.status(pod)
	container := status.ContainerStatuses[0]
	if status.PodIP != addressOf(machine) || status.PodIP == "" || status.HostIP != "10.64.255.250" || status.QOSClass != corev1.PodQOSBestEffort ||
		container.ContainerID != "virtax://"+machine.Id || !container.Ready || !*container.Started {
		t.Errorf("status %+v", status)
	}
	if machine.Name != state.PodName(string(pod.UID)) || machine.Labels[state.LabelPod] != "web" {
		t.Errorf("machine %q with %v", machine.Name, machine.Labels)
	}
	agent := agentv1.NewAgentClient(r.api.GuestConn(machine.Id, agentv1.ServiceName))
	if got, err := agent.Status(t.Context(), &agentv1.StatusRequest{}); err != nil || got.TableVersion != 9 {
		t.Errorf("the agent: %v, %v", got, err)
	}
	if entry, ok := r.Entry(pod.UID); !ok || entry != (Entry{Machine: machine.Id, Table: 9, Entries: true}) {
		t.Errorf("as an entry for Services it is %+v, %v", entry, ok)
	}
	if entry, ok := r.Entry("another"); ok {
		t.Errorf("a pod that is not here is %+v", entry)
	}
	stores, _ := r.api.Secret.ListStores(t.Context(), &secretpb.ListStoresRequest{})
	if token, _ := r.cluster.SecretValue(stores.Stores[0].Id, mapping.Tokens(pod)[0].Entry); string(token) != "token for web" {
		t.Errorf("the pod's token is %q", token)
	}

	// Nothing new to say is not said.
	r.mu.Lock()
	before := len(r.told)
	r.mu.Unlock()
	r.Wake()
	time.Sleep(50 * time.Millisecond)
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.told) != before {
		t.Errorf("told %d more statuses with no news", len(r.told)-before)
	}
}

// An answer that is lost, after a change was made or before, must not make a second machine or disk, nor
// leave one behind.
func TestAnswersThatAreLost(t *testing.T) {
	for _, method := range []string{"Disk.Copy", "Disk.Ready", "Secret.CreateStore", "Secret.SetAll", "Machine.Create", "Machine.List",
		"Machine.Get", "Machine.Stop", "Machine.Remove", "Disk.Remove", "Secret.RemoveStore"} {
		for when, fail := range map[string]func(*fakecontrol.Control, string, error, int){
			"before": (*fakecontrol.Control).FailNext, "after": (*fakecontrol.Control).FailNextAfterChange,
		} {
			t.Run(method+" "+when, func(t *testing.T) {
				t.Parallel()
				r := newRig(t)
				fail(r.cluster, method, fakecontrol.OutcomeUnknown("the leader changed"), 2)
				pod := podOf("web")
				r.create(pod)
				r.ready(pod)
				if m, d, s := r.left(); m != 1 || d != 1 || s != 1 {
					t.Errorf("%d machines, %d disks, %d stores", m, d, s)
				}
				r.gone(pod)
				_ = r.DeletePod(t.Context(), pod)
				r.nothingLeft()
			})
		}
	}
}

func TestDelete(t *testing.T) {
	r := newRig(t)
	pod := podOf("web", func(p *corev1.Pod) { p.Spec.TerminationGracePeriodSeconds = proto.Int64(7) })
	r.create(pod)
	r.ready(pod)
	if err := r.DeletePod(t.Context(), pod); err != nil {
		t.Fatal(err)
	}
	r.nothingLeft()
	r.until("the pod ended", func() bool {
		status := r.status(pod)
		return len(status.ContainerStatuses) == 1 && status.ContainerStatuses[0].State.Terminated != nil && !is(status, corev1.PodReady)
	})
	r.until("the pod is forgotten", func() bool { _, err := r.GetPod(t.Context(), "default", "web"); return err != nil })
	stops := r.cluster.Calls("Machine.Stop")
	if len(stops) != 1 {
		t.Fatalf("%d stops", len(stops))
	}
	if stop := stops[0].Request.(*machinepb.StopRequest); stop.GetGrace() != 7 || stop.GetForce() {
		t.Errorf("stopped with %v", stop)
	}
	if _, err := r.api.Disk.Get(t.Context(), &diskpb.GetRequest{Disk: r.image.Id}); err != nil {
		t.Errorf("the image's disk: %v", err)
	}
}

// A machine that does not stop is forced to when its time is over, and at once when a second delete asks.
func TestDeleteForces(t *testing.T) {
	r := newRig(t)
	pod := podOf("web")
	r.create(pod)
	r.ready(pod)
	id := r.machines()[0].Id
	r.cluster.Override("Machine.Stop", func(_ context.Context, request proto.Message) (proto.Message, error) {
		if request.(*machinepb.StopRequest).GetForce() {
			go func() { r.cluster.Override("Machine.Stop", nil); r.cluster.KillCommand(id, "KILL"); r.Wake() }()
		}
		return &clusterpb.Wanted{Machine: id}, nil
	})
	_ = r.DeletePod(t.Context(), pod)
	time.Sleep(50 * time.Millisecond)
	if stops := r.cluster.Calls("Machine.Stop"); len(stops) != 1 {
		t.Fatalf("%d stops before its time was over", len(stops))
	}
	pod.DeletionGracePeriodSeconds = proto.Int64(0)
	_ = r.DeletePod(t.Context(), pod)
	r.until("it is forced", func() bool {
		return slices.ContainsFunc(r.cluster.Calls("Machine.Stop"), func(c fakecontrol.Call) bool { return c.Request.(*machinepb.StopRequest).GetForce() })
	})
}

func TestRestart(t *testing.T) {
	r := newRig(t)
	stays, goes, ended := podOf("stays"), podOf("goes-away"), podOf("ended-pod", func(p *corev1.Pod) { p.Spec.RestartPolicy = corev1.RestartPolicyNever })
	for _, pod := range []*corev1.Pod{stays, goes, ended} {
		r.create(pod)
		r.ready(pod)
	}
	id, err := r.Machine("default", "ended-pod")
	if err != nil {
		t.Fatal(err)
	}
	r.cluster.EndCommand(id, 0)
	r.until("one ended", func() bool { return r.status(ended).Phase == corev1.PodSucceeded })
	kept, _ := r.Machine("default", "stays")
	started := r.status(stays).ContainerStatuses[0].State.Running.StartedAt

	r.stopNow()
	r.gone(goes)
	r.restart()
	now, _ := r.pods.ByIndex(cache.NamespaceIndex, "default")
	for _, pod := range now { // virtual-kubelet hands over those that did not end
		if pod := pod.(*corev1.Pod); pod.Name == "stays" {
			_ = r.CreatePod(t.Context(), pod)
		}
	}
	r.until("the deleted pod's machine is removed", func() bool { return len(r.machines()) == 2 })
	r.until("the ended pod is known", func() bool { _, err := r.GetPod(t.Context(), "default", "ended-pod"); return err == nil })
	if again, _ := r.Machine("default", "stays"); again != "" && again != kept {
		t.Errorf("another machine: %s, not %s", again, kept)
	}
	r.until("the pod is still ready", func() bool { return is(r.status(stays), corev1.PodReady) })
	if got := r.status(stays).ContainerStatuses[0].State.Running.StartedAt; !got.Equal(&started) {
		t.Errorf("started at %v, and before the restart at %v", got, started)
	}
	if creates := len(r.cluster.Calls("Machine.Create")); creates != 3 {
		t.Errorf("%d creates for 3 pods", creates)
	}
	r.gone(ended)
	_ = r.DeletePod(t.Context(), ended)
	r.until("the ended pod's machine is removed", func() bool { return len(r.machines()) == 1 })
}

func TestEnds(t *testing.T) {
	for _, c := range []struct {
		name  string
		end   func(*fakecontrol.Control, string)
		phase corev1.PodPhase
		code  int32
	}{
		{"well", func(f *fakecontrol.Control, id string) { f.EndCommand(id, 0) }, corev1.PodSucceeded, 0},
		{"badly", func(f *fakecontrol.Control, id string) { f.EndCommand(id, 3) }, corev1.PodFailed, 3},
		{"by a signal", func(f *fakecontrol.Control, id string) { f.KillCommand(id, "KILL") }, corev1.PodFailed, 137},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			r := newRig(t)
			pod := podOf("job", func(p *corev1.Pod) { p.Spec.RestartPolicy = corev1.RestartPolicyNever })
			r.create(pod)
			r.ready(pod)
			id, _ := r.Machine("default", "job")
			c.end(r.cluster, id)
			r.until("it ended", func() bool { return r.status(pod).Phase == c.phase })
			end := r.status(pod).ContainerStatuses[0].State.Terminated
			if end == nil || end.ExitCode != c.code || end.StartedAt.IsZero() || end.FinishedAt.IsZero() || is(r.status(pod), corev1.PodReady) {
				t.Errorf("ended as %+v", end)
			}
		})
	}
}

func TestMachineIsLost(t *testing.T) {
	r := newRig(t)
	pod := podOf("web", func(p *corev1.Pod) { p.Spec.RestartPolicy = corev1.RestartPolicyNever })
	r.create(pod)
	r.ready(pod)
	id, _ := r.Machine("default", "web")
	if _, err := r.api.Machine.Stop(t.Context(), &machinepb.StopRequest{Machine: id, Force: proto.Bool(true)}); err != nil {
		t.Fatal(err)
	}
	r.until("it is Failed", func() bool { return r.status(pod).Phase == corev1.PodFailed })
	if got := r.status(pod).Reason; got != reasonStopped {
		t.Errorf("reason %q", got)
	}

	other := podOf("other-pod")
	r.create(other)
	r.ready(other)
	id, _ = r.Machine("default", "other-pod")
	r.cluster.Override("Machine.Get", func(ctx context.Context, request proto.Message) (proto.Message, error) {
		return nil, errNoMachine(t, r)
	})
	r.cluster.Override("Machine.List", func(context.Context, proto.Message) (proto.Message, error) { return &machinepb.ListAnswer{}, nil })
	r.Wake()
	r.until("it is Failed", func() bool { return r.status(other).Phase == corev1.PodFailed })
	if got := r.status(other).Reason; got != reasonLost {
		t.Errorf("reason %q", got)
	}
	if creates := len(r.cluster.Calls("Machine.Create")); creates != 2 {
		t.Errorf("%d creates for 2 pods", creates)
	}
	_ = id
}

// errNoMachine is the cluster's own answer for a machine that is not there.
func errNoMachine(t *testing.T, r *rig) error {
	_, err := r.api.Machine.Stop(t.Context(), &machinepb.StopRequest{Machine: "mch_none"})
	if !client.Is(err, "no-such-machine") {
		t.Errorf("got %v", err)
	}
	return err
}

func TestWaitsForWhatIsMissing(t *testing.T) {
	r := newRig(t)
	pod := podOf("web", func(p *corev1.Pod) {
		p.Spec.Containers[0].EnvFrom = []corev1.EnvFromSource{{ConfigMapRef: &corev1.ConfigMapEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "settings"}}}}
	})
	r.create(pod)
	r.until("it waits", func() bool { return waits(r.status(pod)) == mapping.ReasonConfig })
	if status := r.status(pod); status.Phase != corev1.PodPending || !strings.Contains(status.ContainerStatuses[0].State.Waiting.Message, "settings") {
		t.Errorf("status %+v", status)
	}
	_ = r.configMaps.Add(&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "settings", UID: "c0"}, Data: map[string]string{"A": "b"}})
	r.ready(pod)
}

func TestImageThatFails(t *testing.T) {
	r := newRig(t)
	var fetched atomic.Bool
	r.Image = func(context.Context, *corev1.Pod, *corev1.Container) (*modelpb.Disk, error) {
		if !fetched.Load() {
			return nil, fmt.Errorf("image: %w", &Waiting{Reason: "ImagePullBackOff", Message: "no such tag"})
		}
		return r.image, nil
	}
	pod := podOf("web")
	r.create(pod)
	r.until("it waits", func() bool { return waits(r.status(pod)) == "ImagePullBackOff" })
	fetched.Store(true)
	r.ready(pod)
}

// The disk of an image can be removed as unused just before a pod copies it. The pod then asks for the image again.
func TestImageRemovedBeforeItIsCopied(t *testing.T) {
	r := newRig(t)
	var asked atomic.Int32
	r.Image = func(ctx context.Context, _ *corev1.Pod, _ *corev1.Container) (*modelpb.Disk, error) {
		if asked.Add(1) > 1 {
			return r.image, nil
		}
		disk, err := r.api.Disk.Copy(ctx, &diskpb.CopyRequest{Disk: r.image.GetId()})
		if err == nil {
			_, err = r.api.Disk.Remove(ctx, &diskpb.RemoveRequest{Disk: disk.GetId()})
		}
		return disk, err
	}
	pod := podOf("web")
	r.create(pod)
	r.ready(pod)
	if n := asked.Load(); n != 2 {
		t.Errorf("it asked for the image %d times, want 2", n)
	}
}

func TestNoRoom(t *testing.T) {
	r := newRig(t)
	r.cluster.FailNext("Machine.Create", fakecontrol.NoRoom("no worker has 1 GiB"), 2)
	pod := podOf("web")
	r.create(pod)
	r.until("it waits", func() bool {
		status := r.status(pod)
		return waits(status) == reasonCreating && status.ContainerStatuses[0].State.Waiting.Message != ""
	})
	r.ready(pod)
	told := 0
	for len(r.events.Events) > 0 {
		if e := <-r.events.Events; strings.Contains(e, eventNoRoom) && strings.Contains(e, "no worker has 1 GiB") {
			told++
		}
	}
	if told != 1 {
		t.Errorf("%d events say that there is no room, want 1 for both failures", told)
	}
	if m, d, s := r.left(); m != 1 || d != 1 || s != 1 {
		t.Errorf("%d machines, %d disks, %d stores", m, d, s)
	}
}

// A StatefulSet makes a pod again under its name. The old one's machine must go, and the new pod must not
// be taken for the old one, or told its end.
func TestSameNameAgain(t *testing.T) {
	r := newRig(t)
	old := podOf("db-0")
	r.create(old)
	r.ready(old)
	next := podOf("db-0", func(p *corev1.Pod) { p.UID = "6f1c2d3e-0000-4000-8000-0000000000ff" })
	r.gone(old)
	_ = r.pods.Add(next)
	if _, err := r.GetPod(t.Context(), "default", "db-0"); err == nil {
		t.Fatal("the old pod is taken for the new one, and virtual-kubelet would never create that")
	}
	_ = r.pods.Delete(next)
	r.create(next)
	r.ready(next)
	r.until("the old machine is gone", func() bool { return len(r.machines()) == 1 })
	if uid := r.machines()[0].Labels[state.LabelPodUID]; uid != string(next.UID) {
		t.Errorf("the machine that is left is %s's", uid)
	}
	r.until("the old pod is forgotten", func() bool { r.Provider.mu.Lock(); defer r.Provider.mu.Unlock(); return len(r.Provider.pods) == 1 })
	if status := r.status(old); status.Phase != corev1.PodRunning {
		t.Errorf("the end of the old pod was told under the new one's name: %+v", status)
	}
}

// A pod that waits for its image says so, and one whose image is there says nothing.
func TestPullIsTold(t *testing.T) {
	r := newRig(t)
	r.pullTime = 50 * time.Millisecond
	block := make(chan struct{})
	r.Image = func(ctx context.Context, _ *corev1.Pod, container *corev1.Container) (*modelpb.Disk, error) {
		if container.Image == "slow" {
			select {
			case <-block:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return r.image, nil
	}
	next := func() string {
		select {
		case e := <-r.events.Events:
			return e
		case <-time.After(10 * time.Second):
			return "no event"
		}
	}
	slow := podOf("slow", func(p *corev1.Pod) { p.Spec.Containers[0].Image = "slow" })
	r.create(slow)
	if e := next(); !strings.Contains(e, `Pulling Pulling image "slow"`) {
		t.Errorf("while it waits: %s", e)
	}
	close(block)
	if e := next(); !strings.Contains(e, `Pulled Successfully pulled image "slow" in `) {
		t.Errorf("when the image is there: %s", e)
	}
	r.ready(slow)

	r.pullTime = time.Minute
	quick := podOf("quick", func(p *corev1.Pod) { p.UID = "6f1c2d3e-0000-4000-8000-0000000000fe" })
	r.create(quick)
	r.ready(quick)
	for len(r.events.Events) > 0 {
		if e := <-r.events.Events; strings.Contains(e, "Pull") {
			t.Errorf("of an image that is there: %s", e)
		}
	}
}

func TestDeletedBeforeItRan(t *testing.T) {
	r := newRig(t)
	block := make(chan struct{})
	r.Image = func(ctx context.Context, _ *corev1.Pod, _ *corev1.Container) (*modelpb.Disk, error) {
		select {
		case <-block:
			return r.image, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	pod := podOf("web")
	r.create(pod)
	r.until("it waits", func() bool { return waits(r.status(pod)) == reasonCreating })
	r.gone(pod)
	_ = r.DeletePod(t.Context(), pod)
	r.until("the pod is forgotten although its image never came", func() bool { _, err := r.GetPod(t.Context(), "default", "web"); return err != nil })
	close(block)
	r.nothingLeft()
}

func TestObjectChanges(t *testing.T) {
	r := newRig(t)
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "key", UID: "5e"}, Data: map[string][]byte{"k": []byte("one")}}
	_ = r.secrets.Add(secret)
	pod := podOf("web", func(p *corev1.Pod) {
		p.Spec.Volumes = []corev1.Volume{{Name: "key", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "key"}}}}
		p.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{Name: "key", MountPath: "/key"}}
	})
	r.create(pod)
	r.ready(pod)
	value := func() string {
		stores, _ := r.api.Secret.ListStores(t.Context(), &secretpb.ListStoresRequest{})
		if len(stores.GetStores()) != 1 {
			return fmt.Sprint(len(stores.GetStores()), " stores")
		}
		got, _ := r.cluster.SecretValue(stores.Stores[0].Id, "k")
		return string(got)
	}
	if got := value(); got != "one" {
		t.Errorf("at first %q", got)
	}
	// It changes while no controller runs.
	r.stopNow()
	secret = secret.DeepCopy()
	secret.Data["k"] = []byte("meanwhile")
	_ = r.secrets.Update(secret)
	r.restart()
	r.until("the change is made up for", func() bool { return value() == "meanwhile" })
	secret = secret.DeepCopy()
	secret.Data["k"] = []byte("two")
	other := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "unused", UID: "ab"}}
	_ = r.secrets.Update(secret)
	if err := errors.Join(r.SecretChanged(t.Context(), secret), r.SecretChanged(t.Context(), other)); err != nil {
		t.Fatal(err)
	}
	if got := value(); got != "two" {
		t.Errorf("after the change %q", got)
	}

	// A key that the pod uses is taken away, and another one is new.
	secret = secret.DeepCopy()
	secret.Data = map[string][]byte{"new": []byte("three")}
	_ = r.secrets.Update(secret)
	if err := r.SecretChanged(t.Context(), secret); err != nil {
		t.Fatal(err)
	}
	stores, _ := r.api.Secret.ListStores(t.Context(), &secretpb.ListStoresRequest{})
	if got, _ := r.cluster.SecretValue(stores.Stores[0].Id, "new"); string(got) != "three" || value() != "two" {
		t.Errorf("the new key is %q, and the one in use %q", got, value())
	}

	// The Secret is deleted. Its store stays for as long as the pod does.
	_ = r.secrets.Delete(secret)
	r.Resync()
	r.until("its removal is tried", func() bool { return len(r.cluster.Calls("Secret.RemoveStore")) > 0 })
	if got := value(); got != "two" {
		t.Errorf("the pod's secret is %q once its object is gone", got)
	}
	r.gone(pod)
	_ = r.DeletePod(t.Context(), pod)
	r.until("the machine is gone", func() bool { return len(r.machines()) == 0 })
	r.Resync()
	r.nothingLeft()
}

func TestManyPodsAtOnce(t *testing.T) {
	r := newRig(t)
	var pods []*corev1.Pod
	for i := range 50 {
		pod := podOf("web", func(p *corev1.Pod) {
			p.Name = fmt.Sprint("web-", i)
			p.UID = types.UID(fmt.Sprintf("%012x-4000-8000-0000", i+1))
		})
		pods = append(pods, pod)
		r.create(pod)
	}
	for _, pod := range pods {
		r.ready(pod)
	}
	if m, d, s := r.left(); m != 50 || d != 50 || s != 50 {
		t.Errorf("%d machines, %d disks, %d stores", m, d, s)
	}
}

// Two controllers for a moment, or a create that was slower than the look for it, make two machines.
func TestTwoMachines(t *testing.T) {
	r := newRig(t)
	pod := podOf("web")
	r.create(pod)
	r.ready(pod)
	first := r.machines()[0]
	r.stopNow()
	request := proto.CloneOf(r.cluster.Calls("Machine.Create")[0].Request.(*machinepb.CreateRequest))
	copied, err := r.api.Disk.Copy(t.Context(), &diskpb.CopyRequest{Disk: r.image.Id})
	if err != nil {
		t.Fatal(err)
	}
	request.GetStart().GetOci().Disk = copied.Id
	second, err := r.api.Machine.Create(t.Context(), request)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.api.UntilPhase(t.Context(), second.Id, modelpb.Phase_PHASE_RUNNING); err != nil {
		t.Fatal(err)
	}
	r.restart()
	r.until("one is removed", func() bool { return len(r.machines()) == 1 })
	if left := r.machines()[0]; left.Id != first.Id || left.Phase != modelpb.Phase_PHASE_RUNNING {
		t.Errorf("%s is left, and %s was the first", left.Id, first.Id)
	}
}
