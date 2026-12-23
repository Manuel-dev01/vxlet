package state

import "strings"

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
	// ReasonMoveStuck is for a move that is not over and may never be.
	ReasonMoveStuck = "MoveStuck"
)

// MovedMessage is what an Event says of a move that went well. more is empty, or something to add.
func MovedMessage(from, to, more string) string {
	if from == to {
		return "It is on " + to
	}
	if more != "" {
		more = ", " + more
	}
	return from + " → " + to + more
}

// MoveFailedMessage is what an Event says of a move that did not go well.
func MoveFailedMessage(from, to, why string) string {
	return "Not moved from " + from + " to " + to + ": " + why
}

// SaysOfMoveTo says whether an Event is about a move to one worker. A drain moves the pod to others meanwhile.
func SaysOfMoveTo(to, reason, message string) bool {
	switch reason {
	case ReasonMoved:
		_, on, moved := strings.Cut(message, " → ")
		on, _, _ = strings.Cut(on, ", ")
		return moved && on == to || message == MovedMessage(to, to, "")
	case ReasonMoveFailed:
		route, _, _ := strings.Cut(message, ": ")
		return strings.HasPrefix(route, "Not moved from ") && strings.HasSuffix(route, " to "+to)
	}
	return false
}
