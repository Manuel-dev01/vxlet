package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/remotecommand"
)

// said is what the model server says of itself. The marker is random and only in its memory, so two replicas
// have the same one only when the memory of one was copied.
type said struct {
	Marker   string `json:"marker"`
	Counter  int64  `json:"counter"`
	Hostname string `json:"hostname"`
	IP       string `json:"ip"`
	BootID   string `json:"boot_id"`
}

// mark is what the marker check found of one replica.
type mark struct {
	Mode string `json:"mode,omitempty"`
	Run  int    `json:"run"`
	Pod  string `json:"pod"`
	said
	// Forked says that the replica has the memory of the first one.
	Forked bool `json:"forked"`
	// Wrong is what it has of another pod's and must not have.
	Wrong string `json:"wrong,omitempty"`
}

// markers asks some replicas who they are, and compares them with the one they may be forks of.
func (b *bench) markers(ctx context.Context, source *corev1.Pod, pods []*corev1.Pod) ([]mark, error) {
	ask := func(pod *corev1.Pod) (is said, err error) {
		wrote, err := b.exec(ctx, pod, "curl", "-sf", "http://127.0.0.1:8080/marker")
		if err == nil {
			err = json.Unmarshal(wrote, &is)
		}
		if err == nil && is.Marker == "" {
			err = errors.New("it has no marker")
		}
		return is, err
	}
	first, err := ask(source)
	if err != nil {
		return nil, fmt.Errorf("the marker of %s: %w", source.Name, err)
	}
	marks := make([]mark, len(pods))
	return marks, each(pods, func(i int, pod *corev1.Pod) error {
		is, err := ask(pod)
		if err != nil {
			return fmt.Errorf("its marker: %w", err)
		}
		marks[i] = mark{Pod: pod.Name, said: is, Forked: is.Marker == first.Marker}
		switch {
		case is.Hostname != pod.Name:
			marks[i].Wrong = fmt.Sprintf("its host name is %s", is.Hostname)
		case is.IP != pod.Status.PodIP || is.IP == first.IP:
			marks[i].Wrong = fmt.Sprintf("its address is %s, and Kubernetes says %s", is.IP, pod.Status.PodIP)
		}
		return nil
	})
}

// verdict is what the marks say of a run: each new replica has the memory of the first, or none has, and each is
// itself.
func verdict(marks []mark, fork bool) error {
	var failed []error
	for _, one := range marks {
		switch {
		case one.Wrong != "":
			failed = append(failed, fmt.Errorf("%s: %s", one.Pod, one.Wrong))
		case fork && !one.Forked:
			failed = append(failed, fmt.Errorf("%s was not forked: its marker is not that of the first replica", one.Pod))
		case !fork && one.Forked:
			failed = append(failed, fmt.Errorf("%s should have started cold, and has the marker of the first replica", one.Pod))
		}
	}
	return errors.Join(failed...)
}

// markerCheck prints whether each replica of the Deployment has the memory of the oldest.
func (b *bench) markerCheck(ctx context.Context, stdout io.Writer) error {
	of, err := b.kube.AppsV1().Deployments(b.namespace).Get(ctx, b.deployment, metav1.GetOptions{})
	if err != nil {
		return err
	}
	watched, err := b.watch(ctx, of)
	if err != nil {
		return err
	}
	var pods []*corev1.Pod
	for _, pod := range watched.list() {
		if isReady(pod) {
			pods = append(pods, pod)
		}
	}
	if len(pods) < 2 {
		return fmt.Errorf("%d replicas are ready, and the check compares at least two", len(pods))
	}
	marks, err := b.markers(ctx, pods[0], pods[1:])
	if err != nil {
		return err
	}
	fmt.Fprintf(stdout, "compared with %s:\n", pods[0].Name)
	for _, one := range marks {
		result := "forked"
		if !one.Forked {
			result = "started cold"
		}
		if one.Wrong != "" {
			result += ", WRONG: " + one.Wrong
		}
		fmt.Fprintf(stdout, "%-50s %-16s counter %-6d %s\n", one.Pod, one.IP, one.Counter, result)
	}
	return verdict(marks, true)
}

// streamIn runs commands as kubectl exec does.
func streamIn(config *rest.Config, kube kubernetes.Interface) func(context.Context, *corev1.Pod, io.Reader, io.Writer, ...string) error {
	return func(ctx context.Context, pod *corev1.Pod, stdin io.Reader, stdout io.Writer, command ...string) error {
		url := kube.CoreV1().RESTClient().Post().Resource("pods").Namespace(pod.Namespace).Name(pod.Name).SubResource("exec").
			VersionedParams(&corev1.PodExecOptions{Container: pod.Spec.Containers[0].Name, Command: command, Stdin: stdin != nil, Stdout: true, Stderr: true}, scheme.ParameterCodec).URL()
		executor, err := remotecommand.NewSPDYExecutor(config, "POST", url)
		if err != nil {
			return err
		}
		var errs bytes.Buffer
		if err := executor.StreamWithContext(ctx, remotecommand.StreamOptions{Stdin: stdin, Stdout: stdout, Stderr: &errs}); err != nil {
			return fmt.Errorf("%w: %s", err, bytes.TrimSpace(errs.Bytes()))
		}
		return nil
	}
}
