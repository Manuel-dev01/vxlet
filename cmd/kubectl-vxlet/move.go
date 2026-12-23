package main

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/types"

	"github.com/Manuel-dev01/vxlet/internal/report"
	"github.com/Manuel-dev01/vxlet/internal/state"
)

// eventTime is how long after the controller took a request off its Event may still come.
const eventTime = 5 * time.Second

func runMove(ctx context.Context, c *call, args []string) error {
	c.access()
	to := c.flags.String("to", "", "the `worker` to move the pod to")
	wait := c.flags.Bool("wait", true, "wait until the pod is moved")
	limit := c.flags.Duration("timeout", 2*time.Minute, "the longest `time` that --wait waits")
	name, err := c.parsePod(args)
	if err != nil {
		return err
	}
	if *to == "" {
		return c.bad("--to is missing: the worker to move the pod to. kubectl vxlet status shows the workers that have pods")
	}
	if err := c.open(); err != nil {
		return err
	}

	pod, err := c.kube.CoreV1().Pods(c.namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return err
	}
	if err := runsHere(pod); err != nil {
		return err
	}
	if under := pod.Annotations[state.AnnotationMoveTo]; under != "" && under != *to {
		return fmt.Errorf("pod/%s is to be moved to %s already. Wait for that, or take it back with kubectl annotate pod -n %s %s %s-",
			name, under, c.namespace, name, state.AnnotationMoveTo)
	}
	if err := c.notThere(ctx, pod, *to); err != nil {
		return err
	}
	// The moves before this one are known by their Events and not by the time: the clock here may not be the
	// controller's.
	before, err := c.moves(ctx, pod)
	if err != nil {
		return err
	}
	// With the uid, a pod that has taken this one's name in between is left alone.
	patch, err := json.Marshal(map[string]any{"metadata": map[string]any{
		"uid": pod.UID, "annotations": map[string]string{state.AnnotationMoveTo: *to},
	}})
	if err != nil {
		return err
	}
	if _, err := c.kube.CoreV1().Pods(c.namespace).Patch(ctx, name, types.MergePatchType, patch, metav1.PatchOptions{}); err != nil {
		return err
	}
	if !*wait {
		fmt.Fprintf(c.stdout, "pod/%s is to be moved to %s\n", name, *to)
		return nil
	}
	event, err := c.waitMove(ctx, pod, before, *limit)
	if err != nil {
		return err
	}
	if event.Reason != state.ReasonMoved {
		return fmt.Errorf("pod/%s was not moved: %s", name, event.Message)
	}
	fmt.Fprintf(c.stdout, "pod/%s moved: %s\n", name, event.Message)
	return nil
}

// notThere refuses a move to the worker that the pod is on. A status that is old or cannot be read does not say
// where the pod is, and that is told, since it may also mean that nobody will do the move.
func (c *call) notThere(ctx context.Context, pod *corev1.Pod, to string) error {
	status, err := report.Read(ctx, c.kube)
	if err != nil {
		c.note("warning: %v", noStatus(err))
		return nil
	}
	for _, node := range status.Nodes {
		if node.Node != pod.Spec.NodeName {
			continue
		}
		if node.Stale(time.Now()) {
			c.note("warning: %s", stale(node, time.Now()))
			return nil
		}
		for _, one := range node.Pods {
			if one.UID == string(pod.UID) && one.Worker == to {
				return fmt.Errorf("pod/%s is on %s already", pod.Name, to)
			}
		}
	}
	return nil
}

// moves are the Events of a pod that say how a move of it ended, by name.
func (c *call) moves(ctx context.Context, pod *corev1.Pod) (map[string]corev1.Event, error) {
	list, err := c.kube.CoreV1().Events(pod.Namespace).List(ctx, metav1.ListOptions{
		FieldSelector: fields.OneTermEqualSelector("involvedObject.uid", string(pod.UID)).String(),
	})
	if err != nil {
		return nil, err
	}
	found := map[string]corev1.Event{}
	for _, event := range list.Items {
		if event.InvolvedObject.UID == pod.UID && (event.Reason == state.ReasonMoved || event.Reason == state.ReasonMoveFailed) {
			found[event.Name] = event
		}
	}
	return found, nil
}

// waitMove waits for an Event that was not there before, or that has been counted once more since: an Event that
// says the same as an earlier one is the earlier one again.
func (c *call) waitMove(ctx context.Context, pod *corev1.Pod, before map[string]corev1.Event, limit time.Duration) (*corev1.Event, error) {
	var found *corev1.Event
	var taken time.Time // when the request was first seen to be off
	trouble := "vxlet has not said how it went"
	late, err := poll(ctx, limit, func(ctx context.Context) (bool, error) {
		// The pod first: when the request is off, an Event that is there already is in the list that follows.
		now, err := c.kube.CoreV1().Pods(pod.Namespace).Get(ctx, pod.Name, metav1.GetOptions{})
		gone := apierrors.IsNotFound(err) || err == nil && now.UID != pod.UID
		if err != nil && !gone {
			trouble = err.Error()
			return false, nil
		}
		events, err := c.moves(ctx, pod)
		if err != nil {
			trouble = err.Error()
			return false, nil
		}
		for name, event := range events {
			if was, there := before[name]; there && was.ResourceVersion == event.ResourceVersion {
				continue
			}
			if found == nil || found.LastTimestamp.Before(&event.LastTimestamp) {
				found = &event
			}
		}
		switch {
		case found != nil:
			return true, nil
		case gone:
			return false, fmt.Errorf("pod/%s was deleted before it was moved", pod.Name)
		case now.Annotations[state.AnnotationMoveTo] != "":
			taken = time.Time{}
		case taken.IsZero():
			taken = time.Now()
		case time.Since(taken) >= eventTime:
			return false, fmt.Errorf("the request to move pod/%s was taken off, and no Event says how the move ended: kubectl vxlet status -n %s shows where the pod is", pod.Name, pod.Namespace)
		}
		return false, nil
	})
	if late {
		return nil, fmt.Errorf("pod/%s is not known to be moved after %s: %s. The request stands; kubectl annotate pod -n %s %s %s- takes it back",
			pod.Name, limit, trouble, pod.Namespace, pod.Name, state.AnnotationMoveTo)
	}
	return found, err
}
