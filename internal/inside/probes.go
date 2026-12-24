package inside

import (
	"sync/atomic"

	corev1 "k8s.io/api/core/v1"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
)

// Probes counts the connections that the probes of a container made to it, so that they can be told from those of
// others. A connection counts only when it is sure to have come about, and one is all that is sure: a probe that
// was redirected made more.
type Probes struct {
	connected atomic.Uint64
	begun     atomic.Uint64
	ended     atomic.Uint64
}

// Seen is how many connections there were, and how many probes had begun. With settled no probe is under way.
func (p *Probes) Seen() (connected, begun uint64, settled bool) {
	begun = p.begun.Load()
	settled = p.ended.Load() == begun
	return p.connected.Load(), begun, settled
}

func (p *Probes) begin() (end func()) {
	if p == nil {
		return func() {}
	}
	p.begun.Add(1)
	return func() { p.ended.Add(1) }
}

func (p *Probes) count(probe *corev1.Probe, result *agentv1.ProbeResult) {
	if p == nil {
		return
	}
	host := ""
	switch {
	case probe.HTTPGet != nil:
		host = probe.HTTPGet.Host
	case probe.TCPSocket != nil:
		host = probe.TCPSocket.Host
	}
	if host == "" && (result.GetSuccess() || result.GetStatus() != 0) {
		p.connected.Add(1)
	}
}
