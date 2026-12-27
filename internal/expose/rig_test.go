package expose

import (
	"fmt"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes/fake"
	corev1listers "k8s.io/client-go/listers/core/v1"
	discoveryv1listers "k8s.io/client-go/listers/discovery/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/record"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/internal/idle"
	"github.com/Manuel-dev01/vxlet/internal/netsvc"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	networkpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/network"
	portpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/port"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

const outsider = "198.51.100.7"

// relay is where the table leads to for pods that sleep.
const relay = "10.64.255.250"

// rig is a Manager in front of a fake virtax and a fake Kubernetes, whose caches the test fills itself.
type rig struct {
	*Manager
	t       *testing.T
	control *fakecontrol.Control
	kube    *fake.Clientset
	events  *record.FakeRecorder
	network string
	disk    string

	services, slices, pods cache.Indexer

	lock     sync.Mutex
	machines map[types.UID]Machine
	table    *agentv1.ServiceTable
	version  uint64
	lagging  bool // the agents do not take new tables
	count    int
}

func newRig(t *testing.T, options ...fakecontrol.Option) *rig {
	t.Helper()
	r := &rig{t: t, control: fakecontrol.New(t, options...), kube: fake.NewClientset(), machines: map[types.UID]Machine{}}
	r.control.CapacityMemory(1<<40, 2)
	byNamespace := cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc}
	r.services = cache.NewIndexer(cache.MetaNamespaceKeyFunc, byNamespace)
	r.slices = cache.NewIndexer(cache.MetaNamespaceKeyFunc, byNamespace)
	r.pods = cache.NewIndexer(cache.MetaNamespaceKeyFunc, byNamespace)
	api := r.control.Dial()
	made, err := api.Network.Create(t.Context(), &networkpb.CreateRequest{Described: &modelpb.Described{Name: proto.String("pods")}})
	if err != nil {
		t.Fatal(err)
	}
	r.network = made.GetId()
	r.start("vxlet", nil)
	return r
}

// start makes the Manager anew, as when vxlet starts again: of the one before nothing is left.
func (r *rig) start(node string, change func(*Config)) {
	r.events = record.NewFakeRecorder(1000)
	config := Config{
		Virtax: r.control.Dial(), Kube: r.kube, Cluster: "test", Node: node, Events: r.events,
		Services: corev1listers.NewServiceLister(r.services), Slices: discoveryv1listers.NewEndpointSliceLister(r.slices), Pods: corev1listers.NewPodLister(r.pods),
		Table: func() *agentv1.ServiceTable { r.lock.Lock(); defer r.lock.Unlock(); return r.table },
		Machine: func(uid types.UID) (Machine, bool) {
			r.lock.Lock()
			defer r.lock.Unlock()
			m, ok := r.machines[uid]
			return m, ok
		},
	}
	if change != nil {
		change(&config)
	}
	r.Manager = New(config)
}

// another is a second vxlet on the same virtax and Kubernetes.
func (r *rig) another(node string, change func(*Config)) *rig {
	other := &rig{
		t: r.t, control: r.control, kube: r.kube, network: r.network, disk: r.disk, services: r.services, slices: r.slices,
		pods: cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc}), machines: map[types.UID]Machine{},
	}
	other.start(node, change)
	return other
}

func (r *rig) machine() string {
	r.t.Helper()
	api := r.Virtax
	disk, err := api.Disk.FromImage(r.t.Context(), &diskpb.FromImageRequest{Image: "docker.io/library/nginx:1", Described: &modelpb.Described{Name: proto.String("root")}})
	if err != nil {
		r.t.Fatal(err)
	}
	placed, err := api.Machine.Create(r.t.Context(), &machinepb.CreateRequest{
		Described: &modelpb.Described{Name: proto.String("pod")},
		Devices:   []*modelpb.Device{{Kind: &modelpb.Device_Net{Net: &modelpb.NetDevice{Name: "eth0", Network: r.network}}}},
		Start: &modelpb.Start{From: &modelpb.Start_Oci{Oci: &modelpb.FromOci{
			Disk: disk.GetId(), Size: &modelpb.Size{Cpus: 1, Memory: 1 << 30}, Inside: &modelpb.Inside{},
		}}},
	})
	if err != nil {
		r.t.Fatal(err)
	}
	r.control.Idle()
	return placed.GetId()
}

// pod makes a ready pod of an app, in the namespace of its name's first part when that has one.
func (r *rig) pod(name string, changes ...func(*corev1.Pod)) *corev1.Pod {
	r.t.Helper()
	namespace, short, two := strings.Cut(name, "/")
	if !two {
		namespace, short = "default", name
	}
	r.count++
	app, _, _ := strings.Cut(short, "-")
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: short, UID: types.UID("uid-" + short), Labels: map[string]string{"app": app}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: fmt.Sprintf("10.64.0.%d", r.count),
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}},
	}
	r.lock.Lock()
	r.machines[pod.UID] = Machine{ID: r.machine(), Table: 1, Entries: true}
	r.lock.Unlock()
	return r.change(pod, changes...)
}

// change has Kubernetes tell of a pod anew.
func (r *rig) change(pod *corev1.Pod, changes ...func(*corev1.Pod)) *corev1.Pod {
	pod = pod.DeepCopy()
	for _, do := range changes {
		do(pod)
	}
	_ = r.pods.Update(pod)
	r.follow()
	return pod
}

func (r *rig) gone(pod *corev1.Pod) { _ = r.pods.Delete(pod); r.follow() }

func unready(pod *corev1.Pod) { pod.Status.Conditions[0].Status = corev1.ConditionFalse }
func leaving(pod *corev1.Pod) { pod.DeletionTimestamp = &metav1.Time{Time: time.Now()} }

// maySleep makes it a pod that may sleep, and asleep one that does.
func maySleep(pod *corev1.Pod) {
	pod.Annotations = map[string]string{idle.AnnotationAfter: "5m"}
	pod.OwnerReferences = []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "rs", UID: "rs", Controller: new(true)}}
}

func asleep(pod *corev1.Pod) {
	unready(pod)
	pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{Type: idle.Hibernated, Status: corev1.ConditionTrue})
}

func awake(pod *corev1.Pod) {
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
}

func (r *rig) service(name string, kind corev1.ServiceType, changes ...func(*corev1.Service)) *corev1.Service {
	r.t.Helper()
	r.count++
	service := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: name, UID: types.UID("svc-" + name), CreationTimestamp: metav1.Unix(int64(r.count), 0)},
		Spec: corev1.ServiceSpec{Type: kind, ClusterIP: fmt.Sprintf("10.43.0.%d", r.count), Selector: map[string]string{"app": name},
			Ports: []corev1.ServicePort{port("", 80, 8080, 30080)}},
	}
	for _, do := range changes {
		do(service)
	}
	service.Spec.ClusterIPs = []string{service.Spec.ClusterIP}
	if _, err := r.kube.CoreV1().Services("default").Create(r.t.Context(), service, metav1.CreateOptions{}); err != nil {
		r.t.Fatal(err)
	}
	_ = r.services.Add(service)
	r.follow()
	return service
}

func port(name string, number, to, node int32) corev1.ServicePort {
	return corev1.ServicePort{Name: name, Protocol: corev1.ProtocolTCP, Port: number, TargetPort: intstr.FromInt32(to), NodePort: node}
}

func ports(all ...corev1.ServicePort) func(*corev1.Service) {
	return func(s *corev1.Service) { s.Spec.Ports = all }
}

func local(s *corev1.Service) {
	s.Spec.ExternalTrafficPolicy = corev1.ServiceExternalTrafficPolicyLocal
}

func from(blocks ...string) func(*corev1.Service) {
	return func(s *corev1.Service) { s.Spec.LoadBalancerSourceRanges = blocks }
}

// alter changes a Service in Kubernetes.
func (r *rig) alter(name string, changes ...func(*corev1.Service)) *corev1.Service {
	r.t.Helper()
	service := r.now(name)
	for _, do := range changes {
		do(service)
	}
	if _, err := r.kube.CoreV1().Services("default").Update(r.t.Context(), service, metav1.UpdateOptions{}); err != nil {
		r.t.Fatal(err)
	}
	_ = r.services.Update(service)
	r.follow()
	return service
}

func (r *rig) drop(name string) {
	r.t.Helper()
	service := r.now(name)
	if err := r.kube.CoreV1().Services("default").Delete(r.t.Context(), name, metav1.DeleteOptions{}); err != nil {
		r.t.Fatal(err)
	}
	_ = r.services.Delete(service)
	r.follow()
}

func (r *rig) now(name string) *corev1.Service {
	r.t.Helper()
	service, err := r.kube.CoreV1().Services("default").Get(r.t.Context(), name, metav1.GetOptions{})
	if err != nil {
		r.t.Fatal(err)
	}
	return service
}

// follow has the EndpointSlices, the table and the agents follow, as they do after each change.
func (r *rig) follow() {
	r.t.Helper()
	services, slicesNow := r.services.List(), []any{}
	var all []*corev1.Service
	var parts []*discoveryv1.EndpointSlice
	for _, one := range services {
		service := one.(*corev1.Service)
		all = append(all, service)
		slice := &discoveryv1.EndpointSlice{
			ObjectMeta:  metav1.ObjectMeta{Namespace: service.Namespace, Name: service.Name + "-1", Labels: map[string]string{discoveryv1.LabelServiceName: service.Name}},
			AddressType: discoveryv1.AddressTypeIPv4,
		}
		for _, port := range service.Spec.Ports {
			slice.Ports = append(slice.Ports, discoveryv1.EndpointPort{Name: new(port.Name), Protocol: new(port.Protocol), Port: new(port.TargetPort.IntVal)})
		}
		of, _ := corev1listers.NewPodLister(r.pods).Pods(service.Namespace).List(labels.SelectorFromSet(service.Spec.Selector))
		slices.SortFunc(of, func(a, b *corev1.Pod) int { return strings.Compare(a.Name, b.Name) })
		for _, pod := range of {
			is := ready(pod) || service.Spec.PublishNotReadyAddresses
			slice.Endpoints = append(slice.Endpoints, discoveryv1.Endpoint{
				Addresses:  []string{pod.Status.PodIP},
				Conditions: discoveryv1.EndpointConditions{Ready: new(is && pod.DeletionTimestamp == nil), Serving: new(is), Terminating: new(pod.DeletionTimestamp != nil)},
				TargetRef:  &corev1.ObjectReference{Kind: "Pod", Namespace: pod.Namespace, Name: pod.Name, UID: pod.UID},
			})
		}
		parts, slicesNow = append(parts, slice), append(slicesNow, slice)
	}
	_ = r.slices.Replace(slicesNow, "")
	r.version++
	table, _ := netsvc.BuildTable(r.version, all, parts)
	for _, service := range table.GetServices() { // as internal/idle does
		of, _ := corev1listers.NewPodLister(r.pods).Pods(service.GetNamespace()).List(labels.SelectorFromSet(labels.Set{"app": service.GetName()}))
		for _, port := range service.GetPorts() {
			if len(port.GetEndpoints()) == 0 && slices.ContainsFunc(of, idle.Asleep) {
				port.Endpoints = []*agentv1.Endpoint{{Address: relay, Port: 31000}}
			}
		}
	}
	r.lock.Lock()
	defer r.lock.Unlock()
	if !netsvc.Equal(r.table, table) {
		r.table = table
	}
	if !r.lagging {
		for uid, machine := range r.machines {
			machine.Table = r.table.GetVersion()
			r.machines[uid] = machine
		}
	}
}

// look has the Manager look once, with what Kubernetes has of the Services by now.
func (r *rig) look() time.Duration {
	r.t.Helper()
	list, err := r.kube.CoreV1().Services("").List(r.t.Context(), metav1.ListOptions{})
	if err != nil {
		r.t.Fatal(err)
	}
	for i := range list.Items {
		_ = r.services.Update(&list.Items[i])
	}
	return r.pass(r.t.Context())
}

// held are the public ports in virtax, each as "tcp 30080 -> pod:port", with who may connect if not everybody.
func (r *rig) held() string {
	r.t.Helper()
	list, err := r.Virtax.Port.List(r.t.Context(), &portpb.ListRequest{})
	if err != nil {
		r.t.Fatal(err)
	}
	var lines []string
	for _, one := range list.GetPorts() {
		line := fmt.Sprintf("%s %d -> %s", word(one.GetProtocol()), one.GetPort(), r.name(one.GetTo().GetMachine()))
		if one.GetTo() != nil {
			line += fmt.Sprintf(":%d", one.GetTo().GetPort())
		}
		if len(one.GetFrom()) > 0 {
			line += " from " + strings.Join(one.GetFrom(), " ")
		}
		lines = append(lines, line)
	}
	slices.Sort(lines)
	return strings.Join(lines, "\n")
}

func (r *rig) name(machine string) string {
	r.lock.Lock()
	defer r.lock.Unlock()
	for uid, one := range r.machines {
		if one.ID == machine {
			return strings.TrimPrefix(string(uid), "uid-")
		}
	}
	return "nowhere"
}

// entry is the pod that a connection from outside to a port gets to, and "" when it gets to none.
func (r *rig) entry(number uint16) string {
	r.t.Helper()
	machine, _, ok := r.control.Knock(outsider, clusterpb.Protocol_PROTOCOL_TCP, netip.AddrPortFrom(netip.MustParseAddr(fakecontrol.PublicAddress), number))
	if !ok {
		return ""
	}
	return r.name(machine)
}

func (r *rig) holds(want string) {
	r.t.Helper()
	if got := r.held(); got != want {
		r.t.Errorf("the public ports are\n%s\nwant\n%s", got, want)
	}
}

// told are the reasons of the Events since it was last asked, and what they say.
func (r *rig) said() string {
	var all []string
	for {
		select {
		case one := <-r.events.Events:
			all = append(all, one)
		default:
			return strings.Join(all, "\n")
		}
	}
}

func (r *rig) says(want ...string) {
	r.t.Helper()
	got := r.said()
	if len(want) == 0 && got != "" {
		r.t.Errorf("told %q, want nothing", got)
	}
	for _, one := range want {
		if !strings.Contains(got, one) {
			r.t.Errorf("told %q, want %q in it", got, one)
		}
	}
}

// address is status.loadBalancer, as "address port port!Error".
func (r *rig) address(name string) string {
	r.t.Helper()
	var all []string
	for _, one := range r.now(name).Status.LoadBalancer.Ingress {
		all = append(all, one.IP)
		for _, port := range one.Ports {
			text := fmt.Sprintf("%d/%s", port.Port, port.Protocol)
			if port.Error != nil {
				text += "!" + *port.Error
			}
			all = append(all, text)
		}
	}
	return strings.Join(all, " ")
}

func (r *rig) changes() int {
	return len(r.control.Calls("Port.Allocate", "Port.Point", "Port.Allow", "Port.Release"))
}

// everyPort is a range that gives out every port, beside the one of the fake.
func everyPort() fakecontrol.Option {
	return fakecontrol.Ranges(&clusterpb.Range{Name: "all", Use: clusterpb.RangeUse_RANGE_USE_PORTS, Blocks: []string{fakecontrol.PublicAddress + "/32"}})
}
