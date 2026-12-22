package forkscale

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/netip"
	"os"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	appsv1listers "k8s.io/client-go/listers/apps/v1"
	corev1listers "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"

	"github.com/Manuel-dev01/vxlet/agent/guest"
	"github.com/Manuel-dev01/vxlet/agent/guest/guesttest"
	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/internal/mapping"
	"github.com/Manuel-dev01/vxlet/internal/state"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	insidepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/inside"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	networkpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/network"
	pointpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/point"
	initpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/init"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

// kernel can also say that the machine has its source's address, while the agent of a fork is brought to where
// its source's was.
type kernel struct {
	guesttest.Kernel
	was *string
}

func (k *kernel) Address() (netip.Addr, error) {
	if k.was != nil {
		return netip.ParseAddr(*k.was)
	}
	return k.Kernel.Address()
}

// inGuest is the real agent in a fake machine. Unlike that of guesttest, a fork gets its memory and files.
type inGuest struct {
	*guest.Server
	t      *testing.T
	kernel *kernel
	root   string

	mu   sync.Mutex
	last *initpb.ConfigureRequest
}

type memory struct {
	boot, address, root string
	last                *initpb.ConfigureRequest
}

func newGuest(t *testing.T) fakecontrol.NewGuest {
	var mu sync.Mutex
	boots := 0
	return func(host fakecontrol.Host, from any) fakecontrol.Guest {
		g := &inGuest{t: t, kernel: &kernel{Kernel: guesttest.Kernel{Host: host}}, root: t.TempDir()}
		if from == nil {
			mu.Lock()
			boots++
			g.kernel.Boot = fmt.Sprint("boot-", boots)
			mu.Unlock()
			g.Server = guest.New(guest.Options{Root: g.root, System: g.kernel})
			return g
		}
		had := from.(memory)
		if err := os.CopyFS(g.root, os.DirFS(had.root)); err != nil {
			t.Error(err)
		}
		g.kernel.Boot, g.kernel.was = had.boot, &had.address
		g.Server = guest.New(guest.Options{Root: g.root, System: g.kernel})
		if _, err := g.Configure(context.Background(), had.last); err != nil {
			t.Error(err)
		}
		g.kernel.was = nil
		return g
	}
}

func (g *inGuest) Configure(ctx context.Context, request *initpb.ConfigureRequest) (*initpb.ConfigureAnswer, error) {
	g.mu.Lock()
	g.last = request
	g.mu.Unlock()
	return g.Server.Configure(ctx, request)
}

func (g *inGuest) Memory() any {
	g.mu.Lock()
	defer g.mu.Unlock()
	had := memory{boot: g.kernel.Boot, address: g.kernel.Host.Address(), root: g.t.TempDir(), last: g.last}
	if err := os.CopyFS(had.root, os.DirFS(g.root)); err != nil {
		g.t.Error(err)
	}
	return had
}

func (g *inGuest) Register(to grpc.ServiceRegistrar) {
	initpb.RegisterGuestServer(to, g)
	agentv1.RegisterAgentServer(to, g.Server)
}

// told is an event on a ReplicaSet.
type told struct {
	about                 *corev1.ObjectReference
	kind, reason, message string
}

// rig is a fake cluster with a Scaler, on the clock of synctest.
type rig struct {
	*Scaler
	t       *testing.T
	cluster *fakecontrol.Control
	api     *client.Client
	network string
	image   *modelpb.Disk
	pods    cache.Indexer
	sets    cache.Indexer
	stop    context.CancelFunc

	mu      sync.Mutex
	events  []told
	log     bytes.Buffer
	changed map[types.UID]int
	onTell  func(types.UID)
}

func (r *rig) Event(about runtime.Object, kind, reason, message string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, told{about.(*corev1.ObjectReference), kind, reason, message})
}

func (r *rig) Eventf(about runtime.Object, kind, reason, format string, args ...any) {
	r.Event(about, kind, reason, fmt.Sprintf(format, args...))
}

func (r *rig) AnnotatedEventf(about runtime.Object, _ map[string]string, kind, reason, format string, args ...any) {
	r.Event(about, kind, reason, fmt.Sprintf(format, args...))
}

func (r *rig) Write(line []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.log.Write(line)
}

// reasons are those of the events so far, in their order.
func (r *rig) reasons() (all []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, event := range r.events {
		all = append(all, event.reason)
	}
	return all
}

// said is all that was logged or told in events.
func (r *rig) said() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.log.String() + fmt.Sprint(r.events)
}

func (r *rig) changes(rs types.UID) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.changed[rs]
}

// inBubble runs a test with a rig, whose ReplicaSet is there and has no pods.
func inBubble(t *testing.T, test func(t *testing.T, r *rig), options ...fakecontrol.Option) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) { test(t, newRig(t, options...)) })
}

func newRig(t *testing.T, options ...fakecontrol.Option) *rig {
	t.Helper()
	index := func() cache.Indexer {
		return cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	}
	r := &rig{
		t: t, pods: index(), sets: index(), changed: map[types.UID]int{},
		cluster: fakecontrol.New(t, append(options, fakecontrol.GuestService(agentv1.ServiceName, newGuest(t)))...),
	}
	r.api = r.cluster.Dial()
	network, err := r.api.Network.Create(t.Context(), &networkpb.CreateRequest{})
	if err != nil {
		t.Fatal(err)
	}
	r.network = network.GetId()
	made, err := r.api.Disk.FromImage(t.Context(), &diskpb.FromImageRequest{Image: "nginx"})
	if err != nil {
		t.Fatal(err)
	}
	if r.image, err = r.api.DiskReady(t.Context(), made.GetId()); err != nil {
		t.Fatal(err)
	}
	r.scale(1)
	r.restart()
	return r
}

// restart is a controller that ends, and another that starts with nothing in memory.
func (r *rig) restart() {
	r.t.Helper()
	if r.stop != nil {
		r.stop()
		synctest.Wait()
	}
	ctx, stop := context.WithCancel(r.t.Context())
	r.stop = stop
	r.Scaler = New(ctx, Config{
		Virtax: r.api, Cluster: "dev", Pods: corev1listers.NewPodLister(r.pods), ReplicaSets: appsv1listers.NewReplicaSetLister(r.sets),
		Events: r, Log: slog.New(slog.NewTextHandler(r, nil)),
		Changed: func(rs types.UID) {
			r.mu.Lock()
			r.changed[rs]++
			tell := r.onTell
			r.mu.Unlock()
			if tell != nil {
				tell(rs)
			}
		},
	})
	go func() { _ = r.Run(ctx) }()
	synctest.Wait()
}

// scale sets the replicas of the ReplicaSet, which is made if it is not there.
func (r *rig) scale(replicas int32, changes ...func(*appsv1.ReplicaSet)) {
	rs := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "web-" + template, UID: rsUID, Labels: map[string]string{"pod-template-hash": template}},
		Spec:       appsv1.ReplicaSetSpec{Replicas: &replicas},
	}
	for _, change := range changes {
		change(rs)
	}
	_ = r.sets.Add(rs)
}

// podOf is a pod of the ReplicaSet, made n seconds after the first.
func podOf(n int, changes ...func(*corev1.Pod)) *corev1.Pod {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "default", Name: fmt.Sprint("web-", n), UID: types.UID(fmt.Sprintf("%012x-0000-4000-8000-000000000000", n+1)),
			Labels: map[string]string{"pod-template-hash": template}, Annotations: map[string]string{AnnotationScale: "fork"},
			CreationTimestamp: metav1.NewTime(time.Date(1999, 12, 31, 0, 0, n, 0, time.UTC)),
			OwnerReferences:   []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "web-" + template, UID: rsUID, Controller: proto.Bool(true)}},
		},
		Spec: corev1.PodSpec{NodeName: "virtax-amd64", RestartPolicy: corev1.RestartPolicyAlways, Containers: []corev1.Container{{Name: "main", Image: "nginx", Command: []string{"serve"}}}},
	}
	for _, change := range changes {
		change(pod)
	}
	return pod
}

// of makes a pod another ReplicaSet's.
func of(uid types.UID, templateHash string) func(*corev1.Pod) {
	return func(pod *corev1.Pod) {
		pod.OwnerReferences[0].UID, pod.OwnerReferences[0].Name = uid, "web-"+templateHash
		pod.Labels["pod-template-hash"] = templateHash
		pod.UID = types.UID(string(uid[:4]) + string(pod.UID[4:]))
		pod.Name = string(uid[:4]) + pod.Name
	}
}

func warmup(command string) func(*corev1.Pod) {
	return func(pod *corev1.Pod) { pod.Annotations[AnnotationWarmup] = command }
}

func (r *rig) add(pods ...*corev1.Pod) {
	for _, pod := range pods {
		_ = r.pods.Add(pod)
	}
}

func (r *rig) must(err error) {
	r.t.Helper()
	if err != nil {
		r.t.Fatal(err)
	}
}

func (r *rig) next(pod *corev1.Pod, hash string) (Decision, *modelpb.Point) {
	r.t.Helper()
	decision, point, err := r.Next(r.t.Context(), pod, hash)
	r.must(err)
	if (decision.Action == ActionFork) != (point != nil) {
		r.t.Fatalf("%v comes with the point %v", decision, point)
	}
	return decision, point
}

func (r *rig) wants(pod *corev1.Pod, want Action) Decision {
	r.t.Helper()
	got, _ := r.next(pod, hash)
	if got.Action != want {
		r.t.Fatalf("%s: %+v, want %s", pod.Name, got, want)
	}
	return got
}

func (r *rig) plan(pod *corev1.Pod, disk, hash string) *mapping.Plan {
	r.t.Helper()
	plan, err := mapping.New(mapping.Input{
		Pod: pod, RootDisk: disk, AgentToken: "token of " + pod.Name, InputsHash: hash,
		Cluster: mapping.Cluster{Name: "dev", NetworkID: r.network, NodeName: "virtax-amd64", HostIP: "10.64.255.250", Domain: "cluster.local",
			DNS: "10.43.0.10", ServiceCIDR: "10.43.0.0/16"},
	})
	r.must(err)
	return plan
}

func (r *rig) copy(request *diskpb.CopyRequest) string {
	r.t.Helper()
	disk, err := r.api.Disk.Copy(r.t.Context(), request)
	r.must(err)
	_, err = r.api.DiskReady(r.t.Context(), disk.GetId())
	r.must(err)
	return disk.GetId()
}

func (r *rig) create(request *machinepb.CreateRequest) *clusterpb.Placed {
	r.t.Helper()
	machine, err := r.api.Machine.Create(r.t.Context(), request)
	r.must(err)
	machine, err = r.api.UntilPhase(r.t.Context(), machine.GetId(), modelpb.Phase_PHASE_RUNNING)
	r.must(err)
	r.cluster.Idle()
	return r.machine(machine.GetId())
}

func (r *rig) machine(id string) *clusterpb.Placed {
	r.t.Helper()
	machine, err := r.api.Machine.Get(r.t.Context(), &machinepb.GetRequest{Machine: id})
	r.must(err)
	return machine
}

// cold starts a pod's machine from the image, as the provider does.
func (r *rig) cold(pod *corev1.Pod, hash string) *clusterpb.Placed {
	r.t.Helper()
	r.add(pod)
	disk := r.copy(&diskpb.CopyRequest{Disk: r.image.GetId(), Described: &modelpb.Described{Name: proto.String(state.RootName(string(pod.UID)))}})
	request, err := r.plan(pod, disk, hash).Request(nil)
	r.must(err)
	return r.create(request)
}

// fork starts a pod's machine from a point and gives it its identity, as the provider does.
func (r *rig) fork(pod *corev1.Pod, point *modelpb.Point) (*clusterpb.Placed, *agentv1.Reidentified) {
	r.t.Helper()
	copied, err := mapping.ForkDisk("dev", pod, point)
	r.must(err)
	plan := r.plan(pod, r.copy(copied), hash)
	request, err := plan.ForkRequest(point)
	r.must(err)
	machine := r.create(request)
	services, err := plan.ForkServices(machine)
	r.must(err)
	_, err = r.api.Inside.Services(r.t.Context(), &insidepb.ServicesRequest{Machine: machine.GetId(), Services: services})
	r.must(err)
	environment, err := plan.Environment(nil)
	r.must(err)
	_, err = r.api.Inside.Environment(r.t.Context(), &insidepb.EnvironmentRequest{Machine: machine.GetId(), Environment: environment})
	r.must(err)
	r.cluster.Idle()
	machine = r.machine(machine.GetId())
	config, _ := mapping.AgentConfig(machine)
	answer, err := r.agent(machine).Reidentify(r.t.Context(), &agentv1.Identity{
		Token: config.Token, Generation: config.Generation, Namespace: pod.Namespace, Name: pod.Name, Uid: string(pod.UID), Hostname: pod.Name,
		ForkedFrom: machine.GetLabels()[state.LabelForkedFrom], Address: address(machine),
	})
	r.must(err)
	return machine, answer
}

func (r *rig) agent(machine *clusterpb.Placed) agentv1.AgentClient {
	return agentv1.NewAgentClient(r.api.GuestConn(machine.GetId(), agentv1.ServiceName))
}

func address(machine *clusterpb.Placed) string {
	for _, device := range machine.GetShape().GetDevices() {
		if net := device.GetNet(); net != nil {
			return strings.TrimSuffix(net.GetAddress(), "/32")
		}
	}
	return ""
}

func (r *rig) points() []*modelpb.Point {
	r.t.Helper()
	list, err := r.api.Point.List(r.t.Context(), &pointpb.ListRequest{})
	r.must(err)
	return list.GetPoints()
}

// one is the only point there is.
func (r *rig) one() *modelpb.Point {
	r.t.Helper()
	points := r.points()
	if len(points) != 1 {
		r.t.Fatalf("%d points, want 1: %v\n%s", len(points), points, r.said())
	}
	return points[0]
}

// captured starts a pod cold and has it captured. It gives the machine and the point.
func (r *rig) captured(pod *corev1.Pod) (*clusterpb.Placed, *modelpb.Point) {
	r.t.Helper()
	machine := r.cold(pod, hash)
	r.Ready(pod, machine, hash)
	synctest.Wait()
	r.cluster.AdvancePoint(r.one().GetId())
	synctest.Wait()
	return machine, r.one()
}

// serves checks that a pod's agent has the pod's identity and lets it be ready.
func (r *rig) serves(machine *clusterpb.Placed, pod *corev1.Pod) {
	r.t.Helper()
	status, err := r.agent(machine).Status(r.t.Context(), &agentv1.StatusRequest{})
	r.must(err)
	if !status.GetReidentified() || status.GetNotReady() != "" {
		r.t.Errorf("the pod %s does not serve: %v", pod.Name, status)
	}
	config, _ := mapping.AgentConfig(r.machine(machine.GetId()))
	if config.Pod.UID != string(pod.UID) {
		text, _ := json.Marshal(config.Pod)
		r.t.Errorf("the agent of %s has the configuration of %s", pod.Name, text)
	}
}
