package idle

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"maps"
	"net/netip"
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
)

// portOf is a port of a Service.
type portOf struct {
	service types.NamespacedName
	uid     types.UID
	port    int32
}

// readPorts reads AnnotationPorts. What cannot be read is as if it were not there.
func readPorts(text string) map[int32]uint16 {
	ports := map[int32]uint16{}
	for pair := range strings.SplitSeq(text, ",") {
		own, wake, _ := strings.Cut(pair, "=")
		from, errFrom := strconv.ParseUint(own, 10, 16)
		to, errTo := strconv.ParseUint(wake, 10, 16)
		if errFrom == nil && errTo == nil {
			ports[int32(from)] = uint16(to)
		}
	}
	return ports
}

func writePorts(ports map[int32]uint16) string {
	var pairs []string
	for _, own := range slices.Sorted(maps.Keys(ports)) {
		pairs = append(pairs, fmt.Sprintf("%d=%d", own, ports[own]))
	}
	return strings.Join(pairs, ",")
}

// assigned says which port of which Service each port of the relay stands for. Two Services can claim one, as when
// somebody copied a Service with its annotations. Then it is the older one's.
func (m *Manager) assigned() (map[uint16]portOf, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.assignedLocked()
}

func (m *Manager) assignedLocked() (map[uint16]portOf, error) {
	services, err := m.Services.List(labels.Everything())
	if err != nil {
		return nil, err
	}
	services = slices.SortedFunc(slices.Values(services), func(a, b *corev1.Service) int {
		return cmp.Or(a.CreationTimestamp.Compare(b.CreationTimestamp.Time), cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Name, b.Name))
	})
	assigned, there := map[uint16]portOf{}, map[types.UID]bool{}
	for _, service := range services {
		there[service.UID] = true
		ports := readPorts(service.Annotations[AnnotationPorts])
		for _, own := range service.Spec.Ports {
			wake, given := ports[own.Port]
			if _, taken := assigned[wake]; given && !taken && tcp(own.Protocol) && m.usable(wake) {
				assigned[wake] = portOf{types.NamespacedName{Namespace: service.Namespace, Name: service.Name}, service.UID, own.Port}
			}
		}
	}
	for wake, of := range m.given {
		if _, seen := assigned[wake]; seen || !there[of.uid] {
			delete(m.given, wake)
			continue
		}
		assigned[wake] = of
	}
	return assigned, nil
}

// usable leaves out the first port of the range, which is for the check of the relay.
func (m *Manager) usable(wake uint16) bool { return m.Ports.Has(wake) && wake != m.Ports.First }

func tcp(protocol corev1.Protocol) bool { return protocol == "" || protocol == corev1.ProtocolTCP }

var errNoPort = errors.New("all ports of the relay for sleeping Services are taken: give it more (wake_ports)")

// assign gives each port of a Service one of the relay's, and writes the new ones on the Service: a pod may go by
// an old table for a while, also when another controller has come.
func (m *Manager) assign(ctx context.Context, service *corev1.Service) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	assigned, err := m.assignedLocked()
	if err != nil {
		return err
	}
	name := types.NamespacedName{Namespace: service.Namespace, Name: service.Name}
	ports, fresh := map[int32]uint16{}, map[uint16]portOf{}
	for wake, of := range assigned {
		if of.uid == service.UID {
			ports[of.port] = wake
		}
	}
	for _, own := range service.Spec.Ports {
		if _, has := ports[own.Port]; has || !tcp(own.Protocol) {
			continue
		}
		wake, ok := m.free(fmt.Sprintf("%s:%d", name, own.Port), assigned)
		if !ok {
			return errNoPort
		}
		of := portOf{name, service.UID, own.Port}
		ports[own.Port], assigned[wake], fresh[wake] = wake, of, of
	}
	if len(fresh) == 0 {
		return nil
	}
	patch, err := json.Marshal(map[string]any{"metadata": map[string]any{
		"uid": service.UID, "annotations": map[string]string{AnnotationPorts: writePorts(ports)},
	}})
	if err != nil {
		return err
	}
	if _, err := m.Kube.CoreV1().Services(name.Namespace).Patch(ctx, name.Name, types.MergePatchType, patch, metav1.PatchOptions{}); err != nil {
		return fmt.Errorf("write the ports that wake its pods on the Service %s: %w", name, err)
	}
	maps.Copy(m.given, fresh)
	return nil
}

// free is a port that nobody has. It begins at a place of the name's own, so that one that was given back is not
// the next one's at once: some pod may still have it in its table.
func (m *Manager) free(name string, taken map[uint16]portOf) (uint16, bool) {
	hash := fnv.New32a()
	_, _ = hash.Write([]byte(name))
	n := uint32(m.Ports.Last) - uint32(m.Ports.First)
	for i := range n {
		wake := m.Ports.First + 1 + uint16((hash.Sum32()%n+i)%n)
		if _, is := taken[wake]; !is {
			return wake, true
		}
	}
	return 0, false
}

// backend is a pod that a Service's port leads to.
type backend struct {
	pod     *corev1.Pod
	address string
	port    int32
	ready   bool // as its EndpointSlice has it
}

// backends are the pods of this node that can serve a port of a Service, by name: those that are ready, and those
// that would be if they did not sleep. Kubernetes tells of a pod and of its endpoint one after the other, so one
// that is ready may not be so in its slice yet, and counts too.
func (m *Manager) backends(service types.NamespacedName, port string) ([]backend, error) {
	of, err := m.Slices.EndpointSlices(service.Namespace).List(labels.SelectorFromSet(labels.Set{discoveryv1.LabelServiceName: service.Name}))
	if err != nil {
		return nil, err
	}
	var found []backend
	for _, slice := range of {
		for _, one := range slice.Ports {
			if one.Port == nil || one.Name != nil && *one.Name != port || one.Name == nil && port != "" || one.Protocol != nil && !tcp(*one.Protocol) {
				continue
			}
			for _, endpoint := range slice.Endpoints {
				to, is := endpoint.TargetRef, endpoint.Conditions
				if to == nil || to.Kind != "Pod" || len(endpoint.Addresses) == 0 || is.Terminating != nil && *is.Terminating {
					continue
				}
				pod, err := m.PodLister.Pods(service.Namespace).Get(to.Name)
				if err != nil || pod.UID != to.UID || pod.DeletionTimestamp != nil {
					continue
				}
				ready := is.Ready == nil || *is.Ready
				if ready || Sleeps(pod) && pod.Status.Phase == corev1.PodRunning && (Asleep(pod) || has(pod, corev1.PodReady)) {
					found = append(found, backend{pod, endpoint.Addresses[0], *one.Port, ready})
				}
			}
		}
	}
	slices.SortFunc(found, func(a, b backend) int { return cmp.Compare(a.pod.Name, b.pod.Name) })
	return found, nil
}

// Rewrite leads a port of a Service to the relay when it has no endpoint but pods that sleep.
func (m *Manager) Rewrite(table *agentv1.ServiceTable) {
	if m.Listener == nil {
		return
	}
	assigned, err := m.assigned()
	if err != nil {
		m.Log.Warn("the ports that wake pods are not known", "error", err)
		return
	}
	wakes := map[portOf]uint16{}
	for wake, of := range assigned {
		wakes[portOf{service: of.service, port: of.port}] = wake
	}
	for _, service := range table.GetServices() {
		name := types.NamespacedName{Namespace: service.GetNamespace(), Name: service.GetName()}
		for _, port := range service.GetPorts() {
			wake, has := wakes[portOf{service: name, port: int32(port.GetPort())}]
			if !has || len(port.GetEndpoints()) > 0 || port.GetProtocol() != agentv1.Protocol_PROTOCOL_TCP {
				continue
			}
			if to, err := m.backends(name, port.GetName()); err == nil && len(to) > 0 {
				port.Endpoints = []*agentv1.Endpoint{{Address: m.Relay.String(), Port: uint32(wake)}}
			}
		}
	}
}

// cannot is why pods cannot sleep until somebody changes something.
type cannot struct{ error }

func (c cannot) Unwrap() error { return c.error }

func cannotf(format string, args ...any) error { return cannot{fmt.Errorf(format, args...)} }

// services are those that can wake a pod. It is an error when there are none, and when one of the pod's Services
// would lose its clients.
func (m *Manager) services(pod *corev1.Pod) ([]*corev1.Service, error) {
	all, err := m.Services.Services(pod.Namespace).List(labels.Everything())
	if err != nil {
		return nil, err
	}
	var wake []*corev1.Service
	for _, service := range all {
		if len(service.Spec.Selector) == 0 || !labels.SelectorFromSet(service.Spec.Selector).Matches(labels.Set(pod.Labels)) {
			continue
		}
		if ip, err := netip.ParseAddr(service.Spec.ClusterIP); err != nil || !ip.Is4() {
			continue // a headless one wakes nobody, and neither does it need to
		}
		if service.Spec.PublishNotReadyAddresses {
			return nil, cannotf("the Service %s has publishNotReadyAddresses, so its connections would go to pods that sleep", service.Name)
		}
		for _, port := range service.Spec.Ports {
			if !tcp(port.Protocol) {
				return nil, cannotf("port %d of the Service %s is %s, and only a TCP connection wakes a pod", port.Port, service.Name, port.Protocol)
			}
		}
		wake = append(wake, service)
	}
	if len(wake) == 0 {
		return nil, cannotf("no Service with a cluster IP leads to it, so nothing would wake it")
	}
	return wake, nil
}

// covered says whether every port of some Services leads somewhere else than to some pods.
func covered(table *agentv1.ServiceTable, services []*corev1.Service, addresses map[string]bool) bool {
	leads := map[portOf]bool{}
	for _, service := range table.GetServices() {
		name := types.NamespacedName{Namespace: service.GetNamespace(), Name: service.GetName()}
		for _, port := range service.GetPorts() {
			leads[portOf{service: name, port: int32(port.GetPort())}] = len(port.GetEndpoints()) > 0 &&
				!slices.ContainsFunc(port.GetEndpoints(), func(e *agentv1.Endpoint) bool { return addresses[e.GetAddress()] })
		}
	}
	for _, service := range services {
		for _, port := range service.Spec.Ports {
			if !leads[portOf{service: types.NamespacedName{Namespace: service.Namespace, Name: service.Name}, port: port.Port}] {
				return false
			}
		}
	}
	return true
}
