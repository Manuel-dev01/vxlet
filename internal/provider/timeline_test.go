package provider

import (
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"

	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

// The times of a pod's start follow on one another, for the first replica and for one out of its memory. A pod
// that another controller started has none.
func TestStarts(t *testing.T) {
	r := newRig(t, fakecontrol.PointsReadyAtOnce())
	pods := []*corev1.Pod{replica(0), replica(1)}
	r.scale(pods...)
	r.until("both starts are kept", func() bool { return len(r.Starts()) == 2 })
	for i, s := range r.Starts() {
		if s.UID != string(pods[i].UID) || s.Pod != pods[i].Name || s.Namespace != "default" || s.Forked != (i == 1) {
			t.Errorf("start %+v", s)
		}
		times := []time.Time{s.Taken, s.Copying, s.Copied, s.Creating, s.Created, s.Running, s.Ready, s.Told}
		if s.Forked {
			times = []time.Time{s.Taken, s.Copying, s.Copied, s.Creating, s.Created, s.Running, s.Identified, s.Ready, s.Told}
		} else if !s.Identified.IsZero() {
			t.Error("a cold start has an identity from the start")
		}
		for j, at := range times {
			if at.IsZero() || j > 0 && at.Before(times[j-1]) {
				t.Errorf("%s: step %d is at %v, after %v", s.Pod, j, at, times[max(j-1, 0)])
			}
		}
	}
	answer := httptest.NewRecorder()
	r.ServeStarts(answer, nil)
	lines := strings.Split(strings.TrimSpace(answer.Body.String()), "\n")
	var last Start
	if err := json.Unmarshal([]byte(lines[len(lines)-1]), &last); err != nil || len(lines) != 2 || last.UID != string(pods[1].UID) || last.Told.IsZero() {
		t.Errorf("served %s, %v", answer.Body, err)
	}

	r.Wake()
	time.Sleep(50 * time.Millisecond)
	if n := len(r.Starts()); n != 2 {
		t.Errorf("%d starts of 2 pods", n)
	}
	r.restart()
	r.until("the pods are taken up", func() bool { return len(r.Running()) == 2 })
	time.Sleep(50 * time.Millisecond)
	if n := len(r.Starts()); n != 0 {
		t.Errorf("%d starts that this controller did not see", n)
	}
}
