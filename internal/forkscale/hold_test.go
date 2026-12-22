package forkscale

import (
	"testing"
	"time"
)

func TestHold(t *testing.T) {
	start := time.Unix(1000, 0)
	running := ColdReplica{Running: true, Since: start}
	for _, c := range []struct {
		name      string
		state     State
		replica   ColdReplica
		coldStart time.Duration
		after     time.Duration
		want      Action
		until     time.Duration // after start; 0 for none
	}{
		{name: "ready", state: StateReady, want: ActionFork},
		{name: "pinned, with a replica running", state: StatePinned, replica: running, want: ActionFork},
		{name: "capturing", state: StateCapturing, replica: running, want: ActionWait},
		{name: "capturing for long, its source gone", state: StateCapturing, after: time.Hour, want: ActionWait},
		{name: "none, no replica", state: StateNone, want: ActionCold},
		{name: "none, a replica just started", state: StateNone, replica: running, coldStart: 10 * time.Second, want: ActionWait, until: 20 * time.Second},
		{name: "none, a moment before the limit", state: StateNone, replica: running, coldStart: 10 * time.Second, after: 20*time.Second - 1, want: ActionWait, until: 20 * time.Second},
		{name: "none, at the limit", state: StateNone, replica: running, coldStart: 10 * time.Second, after: 20 * time.Second, want: ActionCold},
		{name: "none, cold start not measured", state: StateNone, replica: running, after: 59 * time.Second, want: ActionWait, until: time.Minute},
		{name: "none, cold start not measured, past the limit", state: StateNone, replica: running, after: time.Minute, want: ActionCold},
		{name: "none, a measure below zero counts as none", state: StateNone, replica: running, coldStart: -1, after: 59 * time.Second, want: ActionWait, until: time.Minute},
		{name: "none, running since nobody knows when", state: StateNone, replica: ColdReplica{Running: true}, want: ActionCold},
		{name: "invalid", state: StateInvalid, want: ActionCold},
		{name: "invalid, a replica just started", state: StateInvalid, replica: running, want: ActionCold},
		{name: "a state not known here", state: "", replica: running, want: ActionCold},
	} {
		t.Run(c.name, func(t *testing.T) {
			got := Hold(c.state, c.replica, c.coldStart, start.Add(c.after))
			if got.Action != c.want {
				t.Errorf("action %s, want %s", got.Action, c.want)
			}
			var until time.Time
			if c.until != 0 {
				until = start.Add(c.until)
			}
			if !got.Until.Equal(until) {
				t.Errorf("until %v, want %v", got.Until, until)
			}
			if (got.Message != "") != (c.want == ActionWait) {
				t.Errorf("message %q with action %s", got.Message, got.Action)
			}
		})
	}
}
