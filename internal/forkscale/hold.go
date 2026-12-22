package forkscale

import "time"

// defaultHold is how long pods wait for a first replica whose cold start was never measured.
const defaultHold = 60 * time.Second

// Action is what a new pod does.
type Action string

// The actions.
const (
	ActionFork Action = "fork"
	ActionCold Action = "cold"
	ActionWait Action = "wait"
)

// ColdReplica is the ReplicaSet's replica that started cold and may become its point. When there is
// more than one, give the one that started first: pods that have waited their time for it must not
// start waiting again for each one that follows.
type ColdReplica struct {
	// Running is true from the moment a pod is sent to start cold, and not only once its machine
	// runs. Otherwise fifty pods that arrive together would all find none, and all start cold.
	Running bool
	// Since is when that was.
	Since time.Time
}

// Decision is what a pod does now. A pod that waits is looked at again when the ReplicaSet's points
// or replicas change, and at Until when that is set.
type Decision struct {
	Action Action
	Until  time.Time
	// Message is for the status of a pod that waits.
	Message string
}

// Hold decides for a pod of a ReplicaSet that scales by fork. coldStart is how long a cold start of
// this ReplicaSet took when it was measured, and 0 when it was not. Waiting is worth it only while
// a point can be expected soon; otherwise the pod starts cold, which is always right and only slow.
//
// Call it only for a template that ForkSafe passes: no point will ever come for another.
func Hold(state State, replica ColdReplica, coldStart time.Duration, now time.Time) Decision {
	switch {
	case state.Forks():
		return Decision{Action: ActionFork}
	case state == StateCapturing:
		// virtax ends every capture, as ready or failed, so this wait ends without a limit here.
		return Decision{Action: ActionWait, Message: "waiting for ready-point"}
	case state == StateNone && replica.Running:
		// A replica that is ready already counts as well: its warmup and its capture come next.
		until := replica.Since.Add(holdFor(coldStart))
		if now.Before(until) {
			return Decision{Action: ActionWait, Until: until, Message: "waiting for the first replica to be ready"}
		}
	}
	return Decision{Action: ActionCold}
}

func holdFor(coldStart time.Duration) time.Duration {
	if coldStart <= 0 {
		return defaultHold
	}
	return 2 * coldStart
}
