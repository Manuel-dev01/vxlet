package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"github.com/Manuel-dev01/vxlet/bench/load"
)

// generatorAt is where the load generator is in its pod.
const generatorAt = "/tmp/loadgen"

// generator makes a pod that sends requests from inside the cluster. remove takes it away.
func (b *bench) generator(ctx context.Context) (pod *corev1.Pod, remove func(), err error) {
	binary, err := b.loadgen()
	if err != nil {
		return nil, nil, fmt.Errorf("the load generator: %w", err)
	}
	pods := b.kube.CoreV1().Pods(b.namespace)
	pod, err = pods.Create(ctx, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{GenerateName: "bench-load-"},
		Spec: corev1.PodSpec{
			TerminationGracePeriodSeconds: ptr.To(int64(1)), AutomountServiceAccountToken: ptr.To(false),
			Containers: []corev1.Container{{Name: "main", Image: b.toolbox, Command: []string{"sleep", "infinity"}}},
		},
	}, metav1.CreateOptions{})
	if err != nil {
		return nil, nil, err
	}
	remove = func() { b.removePod(ctx, pod.Name) }
	err = b.until(ctx, "the pod for the load is ready", func() (bool, error) {
		now, err := pods.Get(ctx, pod.Name, metav1.GetOptions{})
		return err == nil && isReady(now), err
	})
	if err == nil {
		err = b.stream(ctx, pod, bytes.NewReader(binary), io.Discard, "sh", "-c", "cat >"+generatorAt+" && chmod +x "+generatorAt)
	}
	if err != nil {
		remove()
		return nil, nil, err
	}
	return pod, remove, nil
}

func (b *bench) removePod(ctx context.Context, name string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	if err := b.kube.CoreV1().Pods(b.namespace).Delete(ctx, name, metav1.DeleteOptions{}); err != nil {
		b.log.Error("a pod is left", "pod", name, "error", err)
	}
}

// loads has the generator send requests until stop is called, which gives its report.
func (b *bench) loads(ctx context.Context, from *corev1.Pod) (stop func() (load.Report, error)) {
	input, end := io.Pipe()
	var said bytes.Buffer
	ended := make(chan error, 1)
	go func() {
		ended <- b.stream(ctx, from, input, &said, generatorAt, "-url", b.url, "-rate", fmt.Sprint(b.rate), "-body", b.body)
		_ = input.Close()
	}()
	return func() (is load.Report, err error) {
		_ = end.Close()
		if err := <-ended; err != nil {
			return is, fmt.Errorf("the load generator: %w", err)
		}
		if err := json.Unmarshal(said.Bytes(), &is); err != nil {
			return is, fmt.Errorf("the load generator: %w", err)
		}
		if is.Sent == 0 {
			return is, errors.New("the load generator sent nothing")
		}
		return is, nil
	}
}

// buildLoadgen builds the generator for the pods' Linux. The bench runs in the repository.
func buildLoadgen() ([]byte, error) {
	dir, err := os.MkdirTemp("", "vxlet-bench")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "loadgen")
	build := exec.Command("go", "build", "-trimpath", "-ldflags", "-s -w", "-o", path, "github.com/Manuel-dev01/vxlet/bench/loadgen")
	build.Env = append(os.Environ(), "CGO_ENABLED=0", "GOOS=linux")
	if text, err := build.CombinedOutput(); err != nil {
		return nil, fmt.Errorf("%w: %s", err, bytes.TrimSpace(text))
	}
	return os.ReadFile(path)
}
