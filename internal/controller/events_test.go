package controller

import (
	"fmt"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
)

// Each move of a pod is told, however much else there was to say of it. The rest is held back as ever.
func TestEventsOfMovesAreKept(t *testing.T) {
	correlator := record.NewEventCorrelatorWithOptions(correlation)
	begin := time.Now()
	write := func(i int, reason, message string) (kept bool, as string) {
		at := metav1.NewTime(begin.Add(time.Duration(i) * time.Second))
		result, err := correlator.EventCorrelate(&corev1.Event{
			ObjectMeta:     metav1.ObjectMeta{Name: fmt.Sprintf("web.%x", at.UnixNano()), Namespace: "default"},
			InvolvedObject: corev1.ObjectReference{Kind: "Pod", Namespace: "default", Name: "web", UID: "1"},
			Source:         corev1.EventSource{Component: "vxlet", Host: "node"},
			Reason:         reason, Message: message, Type: corev1.EventTypeNormal, FirstTimestamp: at, LastTimestamp: at, Count: 1,
		})
		if err != nil {
			t.Fatal(err)
		}
		if result.Skip {
			return false, ""
		}
		correlator.UpdateState(result.Event)
		return true, result.Event.Message
	}
	others := 0
	for i := range 60 {
		if kept, _ := write(i, "Unhealthy", "Readiness probe failed"); kept {
			others++
		}
	}
	if others > 30 {
		t.Errorf("%d of 60 Events of failed probes were written", others)
	}
	for i := range 60 {
		message := fmt.Sprintf("worker-0 → worker-1, held still %d ms", 40+i%50)
		if kept, as := write(100+i, "Moved", message); !kept || as != message {
			t.Fatalf("move %d is told as %q, written: %t", i, as, kept)
		}
	}
}
