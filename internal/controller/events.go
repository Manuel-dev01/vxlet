package controller

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/tools/record"

	"github.com/Manuel-dev01/vxlet/internal/state"
)

// correlation has every Event about a move written, and as it is. Of the others client-go leaves out those of a pod
// that has had 25, which failed probes alone can be, and it puts more than ten of one reason together. But whoever
// asked for a move waits for the Event that says how it went, and each is asked for or has a drain behind it.
var correlation = record.CorrelatorOptions{
	SpamKeyFunc: func(event *corev1.Event) string {
		key := event.Source.Component + "/" + event.Source.Host + "/" + event.InvolvedObject.Kind + "/" + event.InvolvedObject.Namespace + "/" +
			event.InvolvedObject.Name + "/" + string(event.InvolvedObject.UID) + "/" + event.Type
		if ofMove(event) {
			key += "/" + event.Name // which has the time in it
		}
		return key
	},
	KeyFunc: func(event *corev1.Event) (aggregate, local string) {
		aggregate, local = record.EventAggregatorByReasonFunc(event)
		if ofMove(event) {
			aggregate += event.Message
		}
		return aggregate, local
	},
}

func ofMove(event *corev1.Event) bool {
	return event.Reason == state.ReasonMoved || event.Reason == state.ReasonMoveFailed
}
