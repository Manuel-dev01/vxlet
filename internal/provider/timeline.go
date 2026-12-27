package provider

import (
	"encoding/json"
	"net/http"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
)

// lastStarts is how many starts of pods are remembered.
const lastStarts = 2000

// Start is how a pod came to be ready for the first time: when each step was over. A step that was taken again, as
// after a fork that failed, has the time of the last one.
type Start struct {
	Namespace string `json:"namespace"`
	Pod       string `json:"pod"`
	UID       string `json:"uid"`
	Forked    bool   `json:"forked"`

	Taken      time.Time `json:"taken"`      // vxlet got the pod
	Copying    time.Time `json:"copying"`    // the copy of its disk was asked for
	Copied     time.Time `json:"copied"`     // and is ready
	Creating   time.Time `json:"creating"`   // its machine was asked for
	Created    time.Time `json:"created"`    // and agreed on
	Running    time.Time `json:"running"`    // and seen to run
	Identified time.Time `json:"identified"` // a fork has its own variables, files and identity
	Ready      time.Time `json:"ready"`      // its probes say so
	Told       time.Time `json:"told"`       // the status that says so was passed on

	// Of a fork with a vxlet.dev/prime command: when it began, which is after its turn came, when it was over, and how it
	// went (a metrics.PrimeOutcome). It is over before Ready, or after Told when the pod is primed behind that.
	Priming time.Time `json:"priming,omitzero"`
	Primed  time.Time `json:"primed,omitzero"`
	Prime   string    `json:"prime,omitempty"`
}

// Starts gives the last starts, the oldest first.
func (p *Provider) Starts() []Start {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.starts)
}

// ServeStarts answers with the last starts, one line of JSON for each.
func (p *Provider) ServeStarts(to http.ResponseWriter, _ *http.Request) {
	to.Header().Set("Content-Type", "application/x-ndjson")
	encoder := json.NewEncoder(to)
	for _, start := range p.Starts() {
		if encoder.Encode(start) != nil {
			return
		}
	}
}

// begun notes that the machine runs, when that is seen for the first time.
func (w *worker) begun() {
	if w.times.Running.IsZero() {
		w.times.Running = time.Now()
	}
}

// wasPrimed adds what came of its prime command to the times of a pod that was ready before that.
func (w *worker) wasPrimed() {
	if !w.kept {
		return
	}
	w.p.mu.Lock()
	defer w.p.mu.Unlock()
	for i := range w.p.starts {
		if s := &w.p.starts[i]; s.UID == string(w.uid) {
			s.Priming, s.Primed, s.Prime = w.times.Priming, w.times.Primed, w.times.Prime
		}
	}
}

// wasReady keeps the times of a pod that was told to be ready, when this controller made its machine.
func (w *worker) wasReady(pod *corev1.Pod, forked bool) {
	if w.times.Told = time.Now(); w.times.Creating.IsZero() || w.kept {
		return
	}
	w.kept = true
	w.p.Metrics.PodReady(forked, w.times.Ready.Sub(w.times.Taken))
	s := w.times
	s.Namespace, s.Pod, s.UID, s.Forked = pod.Namespace, pod.Name, string(pod.UID), forked
	w.p.mu.Lock()
	defer w.p.mu.Unlock()
	w.p.starts = append(w.p.starts, s)
	if over := len(w.p.starts) - lastStarts; over > 0 {
		w.p.starts = slices.Delete(w.p.starts, 0, over)
	}
}
