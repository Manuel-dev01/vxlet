package main

import (
	"cmp"
	"context"
	"fmt"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/kubernetes"
)

func runFork(ctx context.Context, c *call, args []string) error {
	c.access()
	name := c.flags.String("name", "", "the new pod's `name` (<pod>-fork-<5 random characters>)")
	wait := c.flags.Bool("wait", false, "wait until the new pod is ready")
	limit := c.flags.Duration("timeout", 2*time.Minute, "the longest `time` that --wait waits")
	of, err := c.parsePod(args)
	if err != nil {
		return err
	}
	if wrong := validation.IsDNS1123Subdomain(*name); *name != "" && len(wrong) > 0 {
		return c.bad("--name %q: %s", *name, strings.Join(wrong, "; "))
	}
	if err := c.open(); err != nil {
		return err
	}

	pods := c.kube.CoreV1().Pods(c.namespace)
	source, err := pods.Get(ctx, of, metav1.GetOptions{})
	if err != nil {
		return err
	}
	if err := forkable(source); err != nil {
		return err
	}
	all, err := selectors(ctx, c.kube, c.namespace)
	if err != nil {
		return err
	}
	kept, notes, err := forkLabels(source.Labels, all)
	if err != nil {
		return err
	}
	fork, err := pods.Create(ctx, forkOf(source, cmp.Or(*name, forkName(source.Name)), kept), metav1.CreateOptions{})
	if err != nil {
		return err
	}
	fmt.Fprintf(c.stdout, "pod/%s created\n", fork.Name)
	for _, note := range notes {
		c.note("%s", note)
	}
	if *wait {
		if err := c.waitReady(ctx, fork, *limit); err != nil {
			return err
		}
		fmt.Fprintf(c.stdout, "pod/%s is ready\n", fork.Name)
	}
	c.note("To get into it: kubectl exec -it -n %s %s -- sh", c.namespace, fork.Name)
	return nil
}

// selectors are those of everything in a namespace that acts on the pods it selects. One list that fails ends it: a
// fork that is given a Service's requests is worse than none.
func selectors(ctx context.Context, kube kubernetes.Interface, namespace string) ([]selector, error) {
	core, apps, every := kube.CoreV1(), kube.AppsV1(), metav1.ListOptions{}
	var all []selector
	add := func(object runtime.Object) error {
		var kind string
		var by *metav1.LabelSelector
		switch one := object.(type) {
		case *corev1.Service:
			kind, by = "service", equal(one.Spec.Selector)
		case *corev1.ReplicationController:
			kind, by = "replicationcontroller", equal(one.Spec.Selector)
		case *appsv1.ReplicaSet:
			kind, by = "replicaset", one.Spec.Selector
		case *appsv1.StatefulSet:
			kind, by = "statefulset", one.Spec.Selector
		case *appsv1.DaemonSet:
			kind, by = "daemonset", one.Spec.Selector
		case *batchv1.Job:
			kind, by = "job", one.Spec.Selector
		case *policyv1.PodDisruptionBudget:
			kind, by = kindBudget, one.Spec.Selector
		}
		is, err := metav1.LabelSelectorAsSelector(by)
		all = append(all, selector{kind, object.(metav1.Object).GetName(), is})
		return err
	}
	for _, list := range []func() (runtime.Object, error){
		func() (runtime.Object, error) { return core.Services(namespace).List(ctx, every) },
		func() (runtime.Object, error) { return core.ReplicationControllers(namespace).List(ctx, every) },
		func() (runtime.Object, error) { return apps.ReplicaSets(namespace).List(ctx, every) },
		func() (runtime.Object, error) { return apps.StatefulSets(namespace).List(ctx, every) },
		func() (runtime.Object, error) { return apps.DaemonSets(namespace).List(ctx, every) },
		func() (runtime.Object, error) { return kube.BatchV1().Jobs(namespace).List(ctx, every) },
		func() (runtime.Object, error) {
			return kube.PolicyV1().PodDisruptionBudgets(namespace).List(ctx, every)
		},
	} {
		objects, err := list()
		if err == nil {
			err = meta.EachListItem(objects, add)
		}
		if err != nil {
			return nil, fmt.Errorf("nothing was made, since it is not known which labels a fork must not have: %w", err)
		}
	}
	return all, nil
}

// equal is a selector that is a map. An empty one, as of a Service whose endpoints somebody else writes, selects
// nothing, while an empty LabelSelector selects everything.
func equal(by map[string]string) *metav1.LabelSelector {
	if len(by) == 0 {
		return nil
	}
	return &metav1.LabelSelector{MatchLabels: by}
}

// waitReady waits until a pod is ready, and tells meanwhile what it waits for. The error says why it is not.
func (c *call) waitReady(ctx context.Context, pod *corev1.Pod, limit time.Duration) error {
	why := "nothing is known of it yet"
	late, err := poll(ctx, limit, func(ctx context.Context) (bool, error) {
		now, err := c.kube.CoreV1().Pods(pod.Namespace).Get(ctx, pod.Name, metav1.GetOptions{})
		switch {
		case apierrors.IsNotFound(err) || err == nil && (now.UID != pod.UID || now.DeletionTimestamp != nil):
			return false, fmt.Errorf("pod/%s was deleted before it was ready", pod.Name)
		case err != nil:
			why = err.Error()
			return false, nil
		case now.Status.Phase == corev1.PodFailed || now.Status.Phase == corev1.PodSucceeded:
			return false, fmt.Errorf("pod/%s ended before it was ready: %s", pod.Name, notReady(now))
		}
		for _, condition := range now.Status.Conditions {
			if condition.Type == corev1.PodReady && condition.Status == corev1.ConditionTrue {
				return true, nil
			}
		}
		if is := notReady(now); is != why {
			why = is
			c.note("pod/%s is not ready yet: %s", pod.Name, why)
		}
		return false, nil
	})
	if late {
		return fmt.Errorf("pod/%s is not ready after %s: %s. It may still become so; kubectl describe pod -n %s %s says more",
			pod.Name, limit, why, pod.Namespace, pod.Name)
	}
	return err
}

// notReady is what a pod that is not ready says of itself.
func notReady(pod *corev1.Pod) string {
	say := func(reason, message string) string {
		if reason != "" && message != "" {
			return reason + ": " + message
		}
		return reason + message
	}
	for _, container := range pod.Status.ContainerStatuses {
		if waiting := container.State.Waiting; waiting != nil && waiting.Reason+waiting.Message != "" {
			return say(waiting.Reason, waiting.Message)
		}
		if ended := container.State.Terminated; ended != nil {
			return say(cmp.Or(ended.Reason, "Terminated"), cmp.Or(ended.Message, fmt.Sprintf("exit code %d", ended.ExitCode)))
		}
	}
	if pod.Status.Reason+pod.Status.Message != "" {
		return say(pod.Status.Reason, pod.Status.Message)
	}
	if pod.Status.Phase == corev1.PodRunning {
		return "it runs, and its readiness probe has not succeeded"
	}
	return string(cmp.Or(pod.Status.Phase, corev1.PodPending))
}
