package idle

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/types"

	"github.com/Manuel-dev01/vxlet/internal/relay"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
)

const (
	// headerTime is how long the relay may take to say where a connection came to.
	headerTime = 5 * time.Second
	// served is what a connection takes at most whose pod was ready. Some come after that, by an old table.
	served = 10 * time.Millisecond
	// lookAgain is how often a connection looks for a pod while there is none.
	lookAgain = 100 * time.Millisecond
)

// Serve takes the connections that the relay forwards to Listener, until ctx ends. Each is held until a pod is ready for it.
func (m *Manager) Serve(ctx context.Context) error {
	ln := m.Listener
	defer context.AfterFunc(ctx, func() { _ = ln.Close() })()
	var held sync.WaitGroup
	defer held.Wait()
	for {
		conn, err := ln.Accept()
		if ctx.Err() != nil {
			if err == nil {
				_ = conn.Close()
			}
			return nil
		}
		if errors.Is(err, net.ErrClosed) {
			return err
		}
		if err != nil { // most often there are too many open files, which passes
			m.Log.Warn("a connection to a sleeping Service could not be taken", "error", err)
			wait(ctx, lookAgain)
			continue
		}
		select {
		case m.slots <- struct{}{}:
		default:
			m.Log.Warn("a connection to a sleeping Service is refused: too many are open", "limit", cap(m.slots))
			refuse(conn)
			continue
		}
		held.Go(func() {
			defer func() { <-m.slots }()
			defer conn.Close()
			if err := m.serve(ctx, conn); err != nil {
				refuse(conn) // before the Close above, also when ctx has ended
				if ctx.Err() == nil {
					m.Log.Warn("a connection to a sleeping Service is given up", "error", err)
				}
			}
		})
	}
}

// refuse closes a connection with a reset, so that nobody takes it for one that was served and has ended.
func refuse(conn net.Conn) {
	if tcp, ok := conn.(*net.TCPConn); ok {
		_ = tcp.SetLinger(0)
	}
	_ = conn.Close()
}

// visitor is a connection whose first bytes may be in a buffer already.
type visitor struct {
	net.Conn
	in *bufio.Reader
}

func (v visitor) Read(p []byte) (int, error) { return v.in.Read(p) }

func (m *Manager) serve(ctx context.Context, conn net.Conn) error {
	defer context.AfterFunc(ctx, func() { refuse(conn) })()
	in := bufio.NewReader(conn)
	_ = conn.SetReadDeadline(time.Now().Add(headerTime))
	from, to, err := relay.ReadHeader(in)
	if err != nil {
		return fmt.Errorf("the relay does not say what for: %w", err)
	}
	_ = conn.SetReadDeadline(time.Time{})
	if to.Port() == m.Ports.First {
		select {
		case m.arrived <- struct{}{}:
		default:
		}
		return nil
	}

	began := time.Now()
	waiting, cancel := context.WithTimeout(ctx, m.Times.Hold)
	defer cancel()
	if ok, err := m.Allowed(waiting, from.Addr()); err != nil || !ok {
		return errors.Join(fmt.Errorf("%s is no machine of the pods' network", from.Addr()), err)
	}
	assigned, err := m.assigned()
	if err != nil {
		return err
	}
	of, known := assigned[to.Port()]
	if !known {
		return fmt.Errorf("no Service has the port %d", to.Port())
	}
	log := m.Log.With("service", of.service, "port", of.port, "client", from.Addr())
	for {
		target, err := m.pick(of)
		if err == nil {
			end := m.Pods.Use(target.pod.UID)
			var machine string
			if machine, err = m.Pods.Rouse(waiting, target.pod.UID); err == nil {
				defer end()
				if waited := time.Since(began); waited >= served {
					log.Info("a pod woke for a connection", "pod", target.pod.Name, "waited", waited.Round(time.Millisecond))
				}
				m.wakeOthers(target.pod.UID)
				if err := m.streams.Connect(ctx, machine, target.address, target.port, visitor{conn, in}); err != nil {
					// Most often the client hung up.
					log.Debug("the connection broke", "pod", target.pod.Name, "error", err)
					refuse(conn)
				}
				return nil
			}
			end()
		}
		// Without a pod, or with one that is gone, there may be another in a moment, as in a rollout.
		if !wait(waiting, lookAgain) {
			return fmt.Errorf("%s port %d for %s: no pod was ready within %s: %w", of.service, of.port, from.Addr(), m.Times.Hold, err)
		}
	}
}

var errNoPod = errors.New("the Service has no pod that could be woken")

// pick chooses a pod for a connection: one that is ready, or else one that wakes already, or else the first one.
// All that wait choose the same, so one is woken for all of them.
func (m *Manager) pick(of portOf) (backend, error) {
	service, err := m.Services.Services(of.service.Namespace).Get(of.service.Name)
	if err != nil {
		return backend{}, err
	}
	name := ""
	for _, port := range service.Spec.Ports {
		if port.Port == of.port && tcp(port.Protocol) {
			name = port.Name
		}
	}
	all, err := m.backends(of.service, name)
	if err != nil || len(all) == 0 {
		return backend{}, errors.Join(errNoPod, err)
	}
	states := map[types.UID]State{}
	for _, pod := range m.Pods.Sleepers() {
		states[pod.UID] = pod.State
	}
	best, least := all[0], 3
	for _, one := range all {
		rank := 0 // ready, as far as is known
		switch state, sleeper := states[one.pod.UID]; {
		case !sleeper && !one.ready:
			rank = 2
		case sleeper && state == Busy:
			rank = 1
		case sleeper && state == Sleeping:
			rank = 2
		}
		if rank < least {
			best, least = one, rank
		}
	}
	return best, nil
}

// wakeOthers wakes the other pods of a ReplicaSet. They come after the first, so that they do not take the room
// that it needs.
func (m *Manager) wakeOthers(uid types.UID) {
	all := m.Pods.Sleepers()
	for _, pod := range all {
		if pod.UID != uid {
			continue
		}
		for _, other := range all {
			if other.State == Sleeping && owner(other.Pod) != nil && owner(pod.Pod) != nil && owner(other.Pod).UID == owner(pod.Pod).UID {
				m.Pods.Waken(other.UID)
			}
		}
	}
}

// machines are the addresses in the pods' network, as they were a moment ago.
type machines struct {
	sync.Mutex
	known map[netip.Addr]bool
	at    time.Time
}

// machinesFor is how long an address counts as known. It can be another machine's afterwards.
const machinesFor = time.Minute

// ours says whether an address is that of a machine in the pods' network. Machines of other networks reach the
// relay too, and have no business with the pods.
func (m *Manager) ours(ctx context.Context, from netip.Addr) (bool, error) {
	m.machines.Lock()
	defer m.machines.Unlock()
	age := time.Since(m.machines.at)
	if m.machines.known[from] && age < machinesFor || m.machines.known != nil && age < lookAgain {
		return m.machines.known[from], nil
	}
	list, err := m.Virtax.Machine.List(ctx, &machinepb.ListRequest{})
	if err != nil {
		return false, err
	}
	m.machines.known, m.machines.at = map[netip.Addr]bool{}, time.Now()
	for _, machine := range list.GetMachines() {
		for _, device := range machine.GetShape().GetDevices() {
			if net := device.GetNet(); net != nil && net.GetNetwork() == m.Network {
				if at, err := netip.ParseAddr(net.GetAddress()); err == nil {
					m.machines.known[at] = true
				}
			}
		}
	}
	return m.machines.known[from], nil
}
