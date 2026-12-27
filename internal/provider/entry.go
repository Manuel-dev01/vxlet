package provider

import "k8s.io/apimachinery/pkg/types"

// Entry is what there is to know of a pod through which connections from outside are to come in for a Service.
type Entry struct {
	Machine string // virtax's id
	// Table is the version of the Service table that its agent has.
	Table uint64
	// Entries says that the agent sends on what comes in at the entry ports of that table. One of before cannot.
	Entries bool
}

// Entry gives what is known of a pod, and is false for one that has no machine or whose agent has not answered yet.
func (p *Provider) Entry(uid types.UID) (Entry, bool) {
	p.mu.Lock()
	w := p.pods[uid]
	p.mu.Unlock()
	if w == nil {
		return Entry{}, false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	is := w.entry
	is.Machine = w.machine
	return is, is.Machine != "" && is.Table > 0
}

// enters keeps what the pod's agent has said of itself.
func (w *worker) enters(table uint64, entries bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.entry.Table, w.entry.Entries = table, entries
}
