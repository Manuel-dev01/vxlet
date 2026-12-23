package state

// The annotations of a pod that vxlet and its kubectl plugin speak through. The plugin has no way to virtax:
// it asks on the pod, and the controller answers there and with an Event.
const (
	// AnnotationForkOf is the request to start a pod from the memory of another in its namespace: that one's name.
	AnnotationForkOf = "vxlet.dev/fork-of"
	// AnnotationForkedFrom is the pod that a pod was started from, once it was.
	AnnotationForkedFrom = "vxlet.dev/forked-from"
	// AnnotationMoveTo is the request to move a pod's machine to a worker: the worker's name. The controller takes
	// it off once the move is over, however it ended.
	AnnotationMoveTo = "vxlet.dev/move-to"
)

// The reasons of the Events that say how a move ended.
const (
	ReasonMoved      = "Moved"
	ReasonMoveFailed = "MoveFailed"
)
