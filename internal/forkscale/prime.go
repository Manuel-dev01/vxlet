package forkscale

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"

	"github.com/Manuel-dev01/vxlet/virtax-go/client"
)

// The annotations of a pod template that are about priming: a fork has the memory of the first replica, but each page of
// it is slow the first time that the fork touches it. One request that vxlet makes does that before a user's does.
const (
	AnnotationPrime     = "vxlet.dev/prime"      // a shell command to run in each fork
	AnnotationPrimeWhen = "vxlet.dev/prime-when" // whether the fork is Ready only after it: one of the two below

	PrimeBeforeReady = "before-ready"
	PrimeAfterReady  = "after-ready"
)

// Prime is what a pod says of its priming.
type Prime struct {
	Command string // empty for a pod that is not to be primed
	Behind  bool   // the pod is Ready without waiting for it
}

// PrimeOf reads the annotations of a pod. The error is for a value that is not known. The command is then run as by
// default, so that no request is slow because of a typing mistake.
func PrimeOf(pod *corev1.Pod) (Prime, error) {
	prime := Prime{Command: pod.Annotations[AnnotationPrime]}
	switch when := pod.Annotations[AnnotationPrimeWhen]; when {
	case "", PrimeBeforeReady:
	case PrimeAfterReady:
		prime.Behind = true
	default:
		return prime, fmt.Errorf("%s: %.40q is neither %s nor %s", AnnotationPrimeWhen, when, PrimeBeforeReady, PrimeAfterReady)
	}
	return prime, nil
}

// Shell runs a command that an annotation gives in a machine, for as long as it may take, and gives the cluster the
// time answer to say how it ended. why says how it failed, and is
// empty when it did not. An error is ctx's, or says that nobody knows what became of the command.
//
// What the command writes is not looked at: it can hold secrets.
func Shell(ctx context.Context, virtax *client.Client, machine, command string, atMost, answer time.Duration) (why string, err error) {
	// The cluster ends the command in time. This is for when its answer does not come.
	running, cancel := context.WithTimeout(ctx, atMost+answer)
	defer cancel()
	result, err := virtax.Exec(running, machine, []string{"sh", "-c", command}, client.ExecOptions{Timeout: atMost, MaxOutput: 1})
	switch {
	case ctx.Err() != nil:
		return "", ctx.Err()
	case running.Err() != nil:
		return fmt.Sprintf("it had not ended after %v", atMost), nil
	case err != nil:
		return "", err
	case result.Signal != "":
		return fmt.Sprintf("it was ended by the signal %s, which also happens after %v", result.Signal, atMost), nil
	case result.Code != 0:
		return fmt.Sprintf("it exited with code %d", result.Code), nil
	}
	return "", nil
}
