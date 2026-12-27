package expose

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/internal/metrics"
	"github.com/Manuel-dev01/vxlet/internal/state"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	portpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/port"
	rangepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/range"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// The codes of virtax that are no failure of the call: the number cannot be had.
const (
	codeTaken      = "port-taken"
	codeNotGiven   = "port-not-given"
	codeNotInRange = "not-in-range"
	codeNoFree     = "no-free-port"
	codeNoRange    = "no-such-range"
	codeNotFor     = "not-for-ports"
)

// key is what a public port is for.
type key struct {
	service  string // the UID
	protocol clusterpb.Protocol
	number   uint32
}

func (k key) String() string { return fmt.Sprintf("%s %s %d", k.service, word(k.protocol), k.number) }

func word(protocol clusterpb.Protocol) string {
	if protocol == clusterpb.Protocol_PROTOCOL_UDP {
		return "udp"
	}
	return "tcp"
}

func keyOf(port *clusterpb.PublicPort) key {
	return key{port.GetLabels()[state.LabelServiceUID], port.GetProtocol(), port.GetPort()}
}

func (w want) key() key { return key{string(w.service.UID), w.protocol, w.number} }

// text is how a wanted port is named in a message.
func (w want) text() string {
	return fmt.Sprintf("%s port %d", strings.ToUpper(word(w.protocol)), w.number)
}

// planned is a wanted port and what there is of it.
type planned struct {
	want
	aim  aim
	held *clusterpb.PublicPort // nil while there is none
	lost error                 // why it still leads elsewhere than it should
}

// plan is what is to be done for a Service.
type plan struct {
	service *corev1.Service
	ports   []*planned
	blocks  []string // who may connect
	address string   // the one that its ports have, or are to have
	yields  bool     // another node's vxlet has the Service
}

// pass looks at everything once, and says when to look again at the latest.
func (m *Manager) pass(ctx context.Context) time.Duration {
	table := m.Table()
	if table == nil {
		return m.Every // Look is called once there is one
	}
	for _, one := range m.tries {
		one.used = false
	}
	if err := m.list(ctx); err != nil && len(m.ranges) == 0 {
		return m.next()
	}
	services, err := m.Services.List(labels.Everything())
	if err != nil {
		m.Log.Warn("the Services are not known", "error", err)
		return lastWait
	}
	// Of two Services that want one port of the address, the one that was there first gets it.
	services = slices.SortedFunc(slices.Values(services), func(a, b *corev1.Service) int {
		return cmp.Or(a.CreationTimestamp.Compare(b.CreationTimestamp.Time), cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Name, b.Name))
	})
	m.remember(table)
	plans, unwanted := m.plan(services, table)

	// First what clients wait for, then what makes room, and then what is new.
	var jobs []func()
	for _, one := range plans {
		for _, port := range one.ports {
			if port.held != nil {
				jobs = append(jobs, func() { m.lead(ctx, one, port) }, func() { m.allow(ctx, one, port) })
			}
		}
	}
	together(jobs)
	jobs = nil
	for _, port := range unwanted {
		jobs = append(jobs, func() { m.release(ctx, port) })
	}
	together(jobs)
	all := m.allocate(ctx, plans)
	jobs = nil
	for _, one := range plans {
		m.report(one)
		jobs = append(jobs, func() { m.writeStatus(ctx, one) })
	}
	together(jobs)
	if !all {
		return 0
	}
	m.forget(services)
	return m.next()
}

func together(jobs []func()) {
	var all sync.WaitGroup
	free := make(chan struct{}, atOnce)
	for _, job := range jobs {
		free <- struct{}{}
		all.Go(func() {
			defer func() { <-free }()
			job()
		})
	}
	all.Wait()
}

// remember keeps the first table that each entry was in.
func (m *Manager) remember(table *agentv1.ServiceTable) {
	since := map[entryKey]uint64{}
	for _, service := range table.GetServices() {
		for _, port := range service.GetPorts() {
			if port.GetEntryPort() > 0 {
				at := entryKey{port.GetProtocol(), port.GetEntryPort()}
				since[at] = cmp.Or(m.since[at], table.GetVersion())
			}
		}
	}
	m.since = since
}

// forget drops what was kept for what is gone.
func (m *Manager) forget(services []*corev1.Service) {
	there := map[types.UID]bool{}
	for _, service := range services {
		there[service.UID] = true
	}
	for uid := range m.told {
		if !there[uid] {
			delete(m.told, uid)
		}
	}
	for what, one := range m.tries {
		if !one.used {
			delete(m.tries, what)
		}
	}
}

// list asks virtax for the ports of the cluster and the ranges, when that was not done for a while or something failed
// so that nobody knows what became of it.
func (m *Manager) list(ctx context.Context) error {
	if !m.listed.IsZero() && time.Since(m.listed) < m.Every {
		return nil
	}
	const what = "list"
	if !m.may(what) {
		return errors.New("not again yet")
	}
	ctx, cancel := context.WithTimeout(ctx, callTime)
	defer cancel()
	ranges, err := m.Virtax.Range.List(ctx, &rangepb.ListRequest{})
	var ports []*clusterpb.PublicPort
	if err == nil {
		ports, err = list(ctx, m.Virtax, m.Cluster)
	}
	if err != nil {
		m.listed = time.Time{}
		m.failed(what, err, firstWait, lastWait)
		m.Log.Warn("the public ports could not be listed", "error", err)
		return err
	}
	m.done(what)
	m.ranges, m.listed = ranges.GetRanges(), time.Now()
	m.ports = map[string]*clusterpb.PublicPort{}
	for _, port := range ports {
		m.ports[port.GetId()] = port
	}
	return nil
}

// list gives the public ports of a cluster, of which some may be another node's.
func list(ctx context.Context, virtax *client.Client, cluster string) ([]*clusterpb.PublicPort, error) {
	answer, err := virtax.Port.List(ctx, &portpb.ListRequest{Matching: &modelpb.Matching{Labels: state.ForCluster(cluster, state.RolePublicPort)}})
	return answer.GetPorts(), err
}

// plan compares what the Services want with what there is. It also gives the ports that nothing wants.
func (m *Manager) plan(services []*corev1.Service, table *agentv1.ServiceTable) (plans []*plan, unwanted []*clusterpb.PublicPort) {
	mine, others := map[key][]*clusterpb.PublicPort{}, map[string]string{}
	have := map[string]bool{}
	for _, id := range slices.Sorted(maps.Keys(m.ports)) {
		port := m.ports[id]
		has := port.GetLabels()
		uid, node := has[state.LabelServiceUID], has[state.LabelNode]
		switch {
		case uid == "" || node == "": // not made by this package
		case node == m.Node:
			mine[keyOf(port)] = append(mine[keyOf(port)], port)
			have[uid] = true
		case others[uid] == "" || node < others[uid]:
			others[uid] = node
		}
	}
	known := map[tableKey]*agentv1.ServicePort{}
	for _, service := range table.GetServices() {
		for _, port := range service.GetPorts() {
			known[tableKey{service.GetNamespace(), service.GetName(), port.GetPort(), port.GetProtocol()}] = port
		}
	}
	for _, service := range services {
		one := &plan{service: service, address: service.Spec.LoadBalancerIP}
		one.blocks, _ = sources(service)
		if service.Spec.Type != corev1.ServiceTypeLoadBalancer {
			one.address = ""
		}
		plans = append(plans, one)
		// Both may have begun with a Service at one moment. Then the node whose name comes first keeps it.
		if node := others[string(service.UID)]; node != "" && (!have[string(service.UID)] || node < m.Node) {
			one.yields = true
			continue
		}
		var wants []want
		if m.Range != Nothing {
			wants = wanted(service)
		}
		for _, w := range wants {
			port := &planned{want: w}
			one.ports = append(one.ports, port)
			held := mine[w.key()]
			if i := slices.IndexFunc(held, func(p *clusterpb.PublicPort) bool {
				return (one.address == "" || p.GetAddress() == one.address) && (m.Range == "" || p.GetRange() == m.Range)
			}); i >= 0 {
				port.held = held[i]
				one.address = port.held.GetAddress()
				mine[w.key()] = slices.Delete(held, i, i+1)
			}
			port.aim = m.find(service, w.port, known[tableKey{service.Namespace, service.Name, uint32(w.port.Port), agentProtocol(w.protocol)}], port.held.GetTo())
			if what := "look " + w.key().String(); port.aim.wait && m.may(what) {
				m.failed(what, nil, again, time.Second)
			}
		}
	}
	for _, left := range mine {
		unwanted = append(unwanted, left...)
	}
	return plans, unwanted
}

type tableKey struct {
	namespace, name string
	port            uint32
	protocol        agentv1.Protocol
}

func agentProtocol(protocol clusterpb.Protocol) agentv1.Protocol {
	if protocol == clusterpb.Protocol_PROTOCOL_UDP {
		return agentv1.Protocol_PROTOCOL_UDP
	}
	return agentv1.Protocol_PROTOCOL_TCP
}

// change makes one change to a port, unless it has just failed.
func (m *Manager) change(ctx context.Context, what string, id string, call func(context.Context) (*clusterpb.PublicPort, error)) error {
	if !m.may(what) {
		return m.last(what)
	}
	ctx, cancel := context.WithTimeout(ctx, callTime)
	defer cancel()
	now, err := call(ctx)
	if err != nil {
		m.failed(what, err, firstWait, lastWait)
		if client.MayHaveHappened(err) || client.IsClass(err, client.Missing) {
			m.unknown()
		}
		return err
	}
	m.done(what)
	m.mu.Lock()
	defer m.mu.Unlock()
	if now == nil {
		delete(m.ports, id)
	} else {
		m.ports[now.GetId()] = now
	}
	return nil
}

// lead has a port lead to where it should.
func (m *Manager) lead(ctx context.Context, of *plan, port *planned) {
	if port.aim.stay || same(port.held.GetTo(), port.aim.to) {
		return
	}
	id, to := port.held.GetId(), port.aim.to
	began := time.Now()
	what := fmt.Sprintf("lead %s to %s:%d", id, to.GetMachine(), to.GetPort())
	if err := m.change(ctx, what, id, func(ctx context.Context) (*clusterpb.PublicPort, error) {
		return m.Virtax.Port.Point(ctx, &portpb.PointRequest{Port: id, To: to})
	}); err != nil {
		port.lost = err
		port.aim.wait = m.young(what)
		m.Log.Debug("a public port could not be led to a pod", "service", of.service.Namespace+"/"+of.service.Name, "port", port.number, "machine", to.GetMachine(), "error", err)
		return
	}
	m.Log.Info("a public port leads to another machine", "service", of.service.Namespace+"/"+of.service.Name, "port", port.number,
		"from", port.held.GetTo().GetMachine(), "to", to.GetMachine(), "took", time.Since(began))
}

// allow has the right clients let in.
func (m *Manager) allow(ctx context.Context, of *plan, port *planned) {
	if slices.Equal(blocksOf(port.held.GetFrom()), of.blocks) {
		return
	}
	id := port.held.GetId()
	if err := m.change(ctx, "allow "+id+" "+strings.Join(of.blocks, " "), id, func(ctx context.Context) (*clusterpb.PublicPort, error) {
		return m.Virtax.Port.Allow(ctx, &portpb.AllowRequest{Port: id, From: &modelpb.AddressBlocks{Blocks: of.blocks}})
	}); err != nil {
		m.Log.Warn("who may connect to a public port could not be changed", "service", of.service.Namespace+"/"+of.service.Name, "port", port.number, "error", err)
	}
}

func (m *Manager) release(ctx context.Context, port *clusterpb.PublicPort) {
	id := port.GetId()
	err := m.change(ctx, "release "+id, id, func(ctx context.Context) (*clusterpb.PublicPort, error) {
		_, err := m.Virtax.Port.Release(ctx, &portpb.ReleaseRequest{Port: id})
		if client.IsClass(err, client.Missing) {
			err = nil // somebody was faster
		}
		return nil, err
	})
	has := port.GetLabels()
	log := m.Log.With("service", has[state.LabelNamespace]+"/"+has[state.LabelService], "address", port.GetAddress(), "port", port.GetPort(), "id", id)
	if err != nil {
		log.Warn("a public port could not be released", "error", err)
		return
	}
	log.Info("a public port was released")
	if m.Metrics != nil {
		m.Metrics.Removed(metrics.KindPort)
	}
}

// allocate gets the ports that are not there yet, one after the other. It is false when it stopped in between: a pod
// can have gone meanwhile, and to lead the ports that are there elsewhere comes first.
func (m *Manager) allocate(ctx context.Context, plans []*plan) bool {
	tried := false
	for _, of := range plans {
		for _, port := range of.ports {
			// After a failure that says nothing, the port may be there. The list tells.
			if port.held != nil || port.aim.to == nil || m.listed.IsZero() {
				continue
			}
			what := "allocate " + port.key().String()
			if !m.may(what) {
				continue
			}
			if tried && len(m.dirty) > 0 {
				return false
			}
			tried = true
			held, err := m.get(ctx, of, port)
			if err != nil {
				m.failed(what, err, firstWait, lastWait)
				var no refusal
				if !errors.As(err, &no) && (client.MayHaveHappened(err) || client.IsClass(err, client.Missing)) {
					m.unknown()
				}
				continue
			}
			m.done(what)
			m.ports[held.GetId()] = held
			port.held = held
			of.address = held.GetAddress()
			m.well(of.service, port.key().String(), reasonOpen)
			m.tell(of.service, corev1.EventTypeNormal, reasonOpen, port.key().String(),
				fmt.Sprintf("%s of %s leads to this Service's port %d", port.text(), m.shown(held), port.port.Port))
		}
	}
	return true
}

// refusal is why a port cannot be had, for an Event.
type refusal struct{ reason, message string }

func (r refusal) Error() string { return r.message }

// get asks each range that has the number for it.
func (m *Manager) get(ctx context.Context, of *plan, port *planned) (*clusterpb.PublicPort, error) {
	ctx, cancel := context.WithTimeout(ctx, callTime)
	defer cancel()
	name := state.PublicPortName(string(of.service.UID), word(port.protocol), port.number)
	labels := state.ForPublicPort(m.Cluster, m.Node, of.service.Namespace, of.service.Name, string(of.service.UID))
	request := &portpb.AllocateRequest{
		Protocol: port.protocol, Port: &modelpb.PortOrRange{PortOrRange: &modelpb.PortOrRange_Port{Port: port.number}},
		To: port.aim.to, Described: &modelpb.Described{Name: &name, Labels: &modelpb.Labels{Labels: labels}},
	}
	if of.address != "" {
		request.Address = proto.String(of.address)
	}
	if len(of.blocks) > 0 {
		request.From = &modelpb.AddressBlocks{Blocks: of.blocks}
	}
	taken := false
	for _, one := range m.ranges {
		if !m.gives(one, port.number, of.address) {
			continue
		}
		request.Range = one.GetName()
		held, err := m.Virtax.Port.Allocate(ctx, request)
		switch {
		case err == nil:
			return held, nil
		case client.Is(err, codeTaken) || client.Is(err, codeNoFree):
			taken = true
		case client.Is(err, codeNotGiven), client.Is(err, codeNotInRange), client.Is(err, codeNoRange), client.Is(err, codeNotFor):
			// The configuration is another by now.
		default:
			return nil, err
		}
	}
	at := ""
	if of.address != "" {
		at = " of " + of.address
	}
	if taken {
		return nil, refusal{reasonTaken, fmt.Sprintf("%s%s is taken%s", port.text(), at, m.holder(ctx, port, of.address))}
	}
	from := "no range of virtax's configuration"
	if m.Range != "" {
		from = fmt.Sprintf("virtax's range %q does not exist, or", m.Range)
	}
	return nil, refusal{reasonNotGiven, fmt.Sprintf("%s gives out %s%s", from, port.text(), at)}
}

// gives says whether a range has a number for Services.
func (m *Manager) gives(one *clusterpb.Range, number uint32, address string) bool {
	if one.GetUse() != clusterpb.RangeUse_RANGE_USE_PORTS || m.Range != "" && one.GetName() != m.Range || address != "" && !within(one, address) {
		return false
	}
	return len(one.GetOnly()) == 0 || slices.ContainsFunc(one.GetOnly(), func(span *modelpb.PortRange) bool {
		return span.GetFrom() <= number && number <= span.GetTo()
	})
}

func within(one *clusterpb.Range, address string) bool {
	at, err := netip.ParseAddr(address)
	return err == nil && slices.ContainsFunc(one.GetBlocks(), func(text string) bool {
		if block, err := netip.ParsePrefix(text); err == nil {
			return block.Contains(at)
		}
		return text == address
	})
}

// holder says who has a port, as far as that can be seen.
func (m *Manager) holder(ctx context.Context, port *planned, address string) string {
	answer, err := m.Virtax.Port.List(ctx, &portpb.ListRequest{})
	if err != nil {
		return ""
	}
	for _, one := range answer.GetPorts() {
		if one.GetPort() != port.number || one.GetProtocol() != port.protocol || address != "" && one.GetAddress() != address {
			continue
		}
		has := one.GetLabels()
		if has[state.LabelCluster] == m.Cluster && has[state.LabelServiceUID] != "" {
			if has[state.LabelServiceUID] == string(port.service.UID) {
				m.unknown() // by another node's vxlet, just now
			}
			return fmt.Sprintf(" by the Service %s/%s", has[state.LabelNamespace], has[state.LabelService])
		}
		return fmt.Sprintf(" by the public port %s (%s)", cmp.Or(one.GetName(), "without a name"), one.GetId())
	}
	return ""
}

// unknown has the ports listed again before the next one is allocated.
func (m *Manager) unknown() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.listed = time.Time{}
}

// may says whether something can be tried: it did not fail, or that was long enough ago.
func (m *Manager) may(what string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	one := m.tries[what]
	if one == nil {
		return true
	}
	one.used = true
	return !time.Now().Before(one.next)
}

// failed has something tried again after a time that doubles.
func (m *Manager) failed(what string, why error, first, most time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	one := m.tries[what]
	if one == nil {
		one = &try{}
		m.tries[what] = one
	}
	one.wait = min(max(2*one.wait, first), most)
	one.next, one.why, one.used = time.Now().Add(one.wait), why, true
}

func (m *Manager) done(what string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.tries, what)
}

// young says whether something failed only just now, so that it may be over in a moment.
func (m *Manager) young(what string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	one := m.tries[what]
	return one != nil && one.wait < 2*time.Second
}

// last is why something failed.
func (m *Manager) last(what string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if one := m.tries[what]; one != nil {
		return one.why
	}
	return nil
}

// next is when there is something to do again.
func (m *Manager) next() time.Duration {
	m.mu.Lock()
	defer m.mu.Unlock()
	at := m.listed.Add(m.Every)
	if m.listed.IsZero() {
		at = time.Now()
		if one := m.tries["list"]; one != nil {
			at = one.next
		}
	}
	for _, one := range m.tries {
		if one.next.Before(at) {
			at = one.next
		}
	}
	return max(time.Until(at), 0)
}

// Orphan is a public port that belongs to no Service any more.
type Orphan struct {
	Port *clusterpb.PublicPort
	Why  string
}

// Orphans lists the public ports of a node's vxlet that it would release. It only reads. Of the Config it needs
// Virtax, Cluster, Node and Range.
func Orphans(ctx context.Context, config Config, services []*corev1.Service) ([]Orphan, error) {
	ports, err := list(ctx, config.Virtax, config.Cluster)
	if err != nil {
		return nil, err
	}
	wants, there := map[key]bool{}, map[string]bool{}
	for _, service := range services {
		there[string(service.UID)] = true
		if config.Range == Nothing {
			continue
		}
		for _, w := range wanted(service) {
			wants[w.key()] = true
		}
	}
	var orphans []Orphan
	for _, port := range ports {
		has := port.GetLabels()
		if has[state.LabelNode] != config.Node || has[state.LabelServiceUID] == "" || wants[keyOf(port)] {
			continue
		}
		why := "its Service is gone"
		if there[has[state.LabelServiceUID]] {
			why = "its Service does not ask for it any more"
		}
		orphans = append(orphans, Orphan{port, fmt.Sprintf("%s (%s/%s)", why, has[state.LabelNamespace], has[state.LabelService])})
	}
	return orphans, nil
}
