package expose

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/Manuel-dev01/vxlet/internal/netsvc"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
)

// shown is the address that a client uses for a port.
func (m *Manager) shown(port *clusterpb.PublicPort) string {
	if m.Address.IsValid() {
		return m.Address.String()
	}
	return port.GetAddress()
}

// serves says whether a connection to the port gets to the Service.
func (p *planned) serves() bool { return p.held != nil && p.aim.answers && p.lost == nil }

// refused is why a port cannot be had, or the zero value.
func (m *Manager) refused(port *planned) (no refusal, failed error) {
	if port.held != nil {
		return refusal{}, nil
	}
	failed = m.last("allocate " + port.key().String())
	errors.As(failed, &no)
	return no, failed
}

// report has Events say what keeps a Service from being reached.
func (m *Manager) report(of *plan) {
	if of.yields || m.Range == Nothing {
		return
	}
	if outside, _ := netsvc.Outside(of.service); outside {
		if _, ok := sources(of.service); ok {
			m.well(of.service, "", reasonSources)
		} else {
			m.tell(of.service, corev1.EventTypeWarning, reasonSources, "",
				"loadBalancerSourceRanges names no IPv4 addresses, which are all that can be let in, so nobody is: the Service has no public port")
		}
	}
	for _, port := range of.ports {
		about := port.key().String()
		if port.front && !port.node && port.port.NodePort > 0 {
			// The same is said of the node port.
		} else if port.aim.reason != "" {
			m.tell(of.service, corev1.EventTypeWarning, port.aim.reason, about, fmt.Sprintf("%s: %s", port.text(), port.aim.message))
		} else if !port.aim.wait {
			m.well(of.service, about, reasonOnePod, reasonNoEntry)
		}
		no, failed := m.refused(port)
		switch {
		case no.reason != "":
			m.well(of.service, about, reasonFailed, reasonOpen)
			message := no.message
			if at := m.instead(of, port); at != "" {
				message += ". The Service is reached at " + at
			}
			m.tell(of.service, corev1.EventTypeWarning, no.reason, about, message)
		case failed != nil:
			m.tell(of.service, corev1.EventTypeWarning, reasonFailed, about, fmt.Sprintf("%s could not be had: %v", port.text(), failed))
		case port.lost != nil:
			if !port.aim.wait {
				m.tell(of.service, corev1.EventTypeWarning, reasonFailed, about, fmt.Sprintf("%s does not lead to a pod: %v", port.text(), port.lost))
			}
		case port.held != nil:
			m.well(of.service, about, reasonFailed, reasonTaken, reasonNotGiven)
		}
	}
}

// instead is where a port of the Service is reached whose own number cannot be had: at its node port.
func (m *Manager) instead(of *plan, port *planned) string {
	for _, other := range of.ports {
		if port.front && other.node && other.port.Port == port.port.Port && other.protocol == port.protocol && other.serves() {
			return fmt.Sprintf("%s:%d", m.shown(other.held), other.number)
		}
	}
	return ""
}

// ingress is what status.loadBalancer is to have. It names an address only while one of the Service's ports answers
// there, and says of the others why they do not.
func (m *Manager) ingress(of *plan) []corev1.LoadBalancerIngress {
	address := ""
	var ports []corev1.PortStatus
	for _, port := range of.ports {
		if !port.front {
			continue
		}
		protocol := corev1.Protocol(strings.ToUpper(word(port.protocol)))
		one := corev1.PortStatus{Port: port.port.Port, Protocol: protocol}
		if port.serves() {
			address = m.shown(port.held)
		} else {
			no, _ := m.refused(port)
			why := "vxlet.dev/NoEndpoints"
			if no.reason != "" {
				why = "vxlet.dev/" + no.reason
			}
			one.Error = &why
		}
		ports = append(ports, one)
	}
	if address == "" {
		return nil
	}
	// Proxy, so that pods do not take a connection to it for one to the cluster IP: they go by the public address.
	return []corev1.LoadBalancerIngress{{IP: address, IPMode: new(corev1.LoadBalancerIPModeProxy), Ports: ports}}
}

// ours says whether vxlet can have written a status.
func (m *Manager) ours(ingress []corev1.LoadBalancerIngress) bool {
	return !slices.ContainsFunc(ingress, func(one corev1.LoadBalancerIngress) bool {
		at, err := netip.ParseAddr(one.IP)
		return err != nil || at != m.Address && !slices.ContainsFunc(m.ranges, func(r *clusterpb.Range) bool {
			return r.GetUse() == clusterpb.RangeUse_RANGE_USE_PORTS && within(r, one.IP)
		})
	})
}

// writeStatus writes status.loadBalancer when it is not as it should be.
func (m *Manager) writeStatus(ctx context.Context, of *plan) {
	has := of.service.Status.LoadBalancer.Ingress
	if of.yields || slices.ContainsFunc(of.ports, func(p *planned) bool { return p.front && p.aim.wait }) {
		return
	}
	var want []corev1.LoadBalancerIngress
	if len(of.ports) > 0 && balances(of.service) {
		want = m.ingress(of)
	} else if class := of.service.Spec.LoadBalancerClass; len(has) == 0 || class != nil && *class != Class || !m.ours(has) {
		return
	}
	if len(has) == 0 && len(want) == 0 || equality.Semantic.DeepEqual(has, want) {
		return
	}
	what := "status " + string(of.service.UID)
	if !m.may(what) {
		return
	}
	patch, err := json.Marshal(map[string]any{
		"metadata": map[string]any{"uid": of.service.UID}, // of another Service with the name by now it is refused
		"status":   map[string]any{"loadBalancer": map[string]any{"ingress": want}},
	})
	if err != nil {
		m.Log.Error("a status cannot be written", "error", err)
		return
	}
	ctx, cancel := context.WithTimeout(ctx, callTime)
	defer cancel()
	_, err = m.Kube.CoreV1().Services(of.service.Namespace).Patch(ctx, of.service.Name, types.MergePatchType, patch, metav1.PatchOptions{}, "status")
	if err != nil && !apierrors.IsNotFound(err) {
		m.failed(what, err, firstWait, lastWait)
		m.Log.Warn("the address of a load balancer could not be written", "service", of.service.Namespace+"/"+of.service.Name, "error", err)
		return
	}
	m.done(what)
}
