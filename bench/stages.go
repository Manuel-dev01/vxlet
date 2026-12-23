package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"

	"github.com/Manuel-dev01/vxlet/internal/provider"
)

// stage is a part of the time that a new replica takes to be ready. The stages follow on one another, so for each
// replica they add up to its scale.pod_ready.
type stage struct {
	figure, name string
	from, to     func(event) time.Time
}

// event is how one replica came to be ready, as events.jsonl keeps it. The clock is the same for all of it: the bench
// runs on the server that vxlet runs on.
type event struct {
	Mode  string    `json:"mode"`
	From  int       `json:"from"`
	N     int       `json:"n"`
	Run   int       `json:"run"`
	Began time.Time `json:"began"` // the call that scales
	Seen  time.Time `json:"seen"`  // the bench's watch had it Ready
	provider.Start
}

// identified is when a replica was itself: a cold one is from the start.
func (e event) identified() time.Time {
	if e.Forked {
		return e.Identified
	}
	return e.Running
}

// has says whether a replica goes through the stage. A cold one is itself from the start.
func (s stage) has(e event) bool { return s.figure != "stage.identify" || e.Forked }

var stages = []stage{
	{"stage.arrive", "Until vxlet has the pod", func(e event) time.Time { return e.Began }, func(e event) time.Time { return e.Taken }},
	{"stage.plan", "Until its disk is asked for", func(e event) time.Time { return e.Taken }, func(e event) time.Time { return e.Copying }},
	{"stage.copy", "Disk copied", func(e event) time.Time { return e.Copying }, func(e event) time.Time { return e.Copied }},
	{"stage.create", "Machine created and running", func(e event) time.Time { return e.Copied }, func(e event) time.Time { return e.Running }},
	{"stage.identify", "Variables, files and identity", func(e event) time.Time { return e.Running }, event.identified},
	{"stage.probe", "Services applied and probes passed", event.identified, func(e event) time.Time { return e.Ready }},
	{"stage.status", "Status posted and seen", func(e event) time.Time { return e.Ready }, func(e event) time.Time { return e.Seen }},
}

// starts asks vxlet how its pods came to be ready.
func (b *bench) starts(ctx context.Context) ([]provider.Start, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, b.timeline, nil)
	if err != nil {
		return nil, err
	}
	answer, err := http.DefaultClient.Do(request)
	if err != nil {
		return nil, fmt.Errorf("vxlet's timeline: %w", err)
	}
	defer answer.Body.Close()
	if answer.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("vxlet's timeline: %s", answer.Status)
	}
	var all []provider.Start
	for lines := json.NewDecoder(answer.Body); ; {
		var one provider.Start
		if err := lines.Decode(&one); errors.Is(err, io.EOF) {
			return all, nil
		} else if err != nil {
			return nil, fmt.Errorf("vxlet's timeline: %w", err)
		}
		all = append(all, one)
	}
}

// stagesOf gives how some new replicas came to be ready. times is how long after began each was seen to be.
func (b *bench) stagesOf(ctx context.Context, mode string, run int, began time.Time, fresh []*corev1.Pod, times []time.Duration) ([]event, error) {
	all, err := b.starts(ctx)
	if err != nil {
		return nil, err
	}
	var events []event
	for i, pod := range fresh {
		at := slices.IndexFunc(all, func(s provider.Start) bool { return s.UID == string(pod.UID) })
		if at < 0 {
			return nil, fmt.Errorf("vxlet's timeline does not have the pod %s: was vxlet started again meanwhile?", pod.Name)
		}
		e := event{Mode: mode, From: b.from, N: b.to, Run: run, Began: began, Seen: began.Add(times[i]), Start: all[at]}
		for _, s := range stages {
			if s.from(e).IsZero() || s.to(e).IsZero() {
				return nil, fmt.Errorf("vxlet's timeline of the pod %s lacks a time for %q", pod.Name, s.name)
			}
		}
		events = append(events, e)
	}
	return events, nil
}
