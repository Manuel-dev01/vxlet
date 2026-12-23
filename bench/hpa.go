package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	autoscalingv2 "k8s.io/api/autoscaling/v2"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
)

// The figures of an autoscaler run.
const (
	figureDetect  = "hpa.detect"  // from the first request until the autoscaler asks for more replicas
	figureActuate = "hpa.actuate" // from then until as many as it asked for are ready
	figureTotal   = "hpa.total"
	figureWanted  = "hpa.wanted" // how many it asked for first
)

// hpaCPU is the use of the processors that the autoscaler aims at, in percent of what the pods ask for.
const hpaCPU = 50

// hpa measures how long a HorizontalPodAutoscaler takes from load to replicas that are ready. The fork changes only
// what comes after the autoscaler has seen the load.
func (b *bench) hpa(ctx context.Context) error {
	of, err := b.kube.AppsV1().Deployments(b.namespace).Get(ctx, b.deployment, metav1.GetOptions{})
	if err != nil {
		return err
	}
	mode := modeOf(of)
	out, err := openResults(b.out)
	if err != nil {
		return err
	}
	defer out.close()
	pods, err := b.watch(ctx, of)
	if err != nil {
		return err
	}
	b.from = 1
	if err := out.describe(ctx, b, of.Spec.Template.Spec.Containers[0], map[string]any{
		"scenario": "hpa", "deployment": b.deployment, "mode": mode, "most": b.to, "runs": b.runs, "url": b.url, "rate": b.rate, "body": b.body, "cpu_percent": hpaCPU,
	}); err != nil {
		return err
	}
	from, remove, err := b.generator(ctx)
	if err != nil {
		return err
	}
	defer remove()
	defer func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		if err := errors.Join(b.removeHPA(ctx), b.replicas(ctx, 1)); err != nil {
			b.log.Error("the Deployment could not be left as it was", "error", err)
		}
	}()
	for i := range b.runs {
		if err := b.hpaOnce(ctx, out, pods, from, mode, i); err != nil {
			return fmt.Errorf("run %d: %w", i, err)
		}
	}
	return nil
}

func (b *bench) hpaOnce(ctx context.Context, out *results, pods *watched, from *corev1.Pod, mode string, run int) error {
	if err := b.replicas(ctx, 1); err != nil {
		return err
	}
	err := b.until(ctx, "one replica is ready, and the others are gone", func() (bool, error) {
		there := pods.list()
		if len(there) != 1 || !isReady(there[0]) {
			return false, nil
		}
		if mode == modeFork {
			return b.hasPoint(ctx, there[0])
		}
		return true, nil
	})
	if err != nil {
		return err
	}
	scalers := b.kube.AutoscalingV2().HorizontalPodAutoscalers(b.namespace)
	_, err = scalers.Create(ctx, &autoscalingv2.HorizontalPodAutoscaler{
		ObjectMeta: metav1.ObjectMeta{Name: b.scaler()},
		Spec: autoscalingv2.HorizontalPodAutoscalerSpec{
			ScaleTargetRef: autoscalingv2.CrossVersionObjectReference{APIVersion: "apps/v1", Kind: "Deployment", Name: b.deployment},
			MinReplicas:    ptr.To(int32(1)), MaxReplicas: int32(b.to),
			Metrics: []autoscalingv2.MetricSpec{{Type: autoscalingv2.ResourceMetricSourceType, Resource: &autoscalingv2.ResourceMetricSource{
				Name: corev1.ResourceCPU, Target: autoscalingv2.MetricTarget{Type: autoscalingv2.UtilizationMetricType, AverageUtilization: ptr.To(int32(hpaCPU))},
			}}},
		},
	}, metav1.CreateOptions{})
	if err != nil {
		return err
	}
	desired := func() (int, error) {
		now, err := scalers.Get(ctx, b.scaler(), metav1.GetOptions{})
		if err != nil {
			return 0, err
		}
		if now.Status.CurrentMetrics == nil {
			return 0, errors.New("the autoscaler has no metrics yet (is metrics-server there?)")
		}
		return int(now.Status.DesiredReplicas), nil
	}
	if err := b.until(ctx, "the autoscaler has metrics and is content with one replica", func() (bool, error) { n, err := desired(); return n == 1, err }); err != nil {
		return err
	}
	if err := wait(ctx, b.quiet); err != nil {
		return err
	}

	before := pods.list()
	stop := b.loads(ctx, from)
	began := time.Now()
	wanted := 0
	err = b.until(ctx, "the autoscaler asks for more replicas", func() (bool, error) {
		wanted, err = desired()
		return wanted > 1, err
	})
	detected := time.Since(began)
	var times []time.Duration
	if err == nil {
		b.log.Info("the autoscaler asks for more", "run", run, "mode", mode, "replicas", wanted, "after", detected)
		_, times, err = b.ready(ctx, pods, before, wanted-1, began)
	}
	_, failed := stop()
	if err := errors.Join(err, failed, b.removeHPA(ctx)); err != nil {
		return err
	}
	slices.Sort(times) // the autoscaler may have asked for yet more meanwhile
	total := times[wanted-2]
	sample := func(figure string, value float64, unit string) error {
		return out.sample(sample{Figure: figure, Mode: mode, From: 1, N: b.to, Run: run, Value: value, Unit: unit, T: time.Now().UTC()})
	}
	if err := errors.Join(
		sample(figureDetect, detected.Seconds(), "s"), sample(figureActuate, max(0, total-detected).Seconds(), "s"),
		sample(figureTotal, total.Seconds(), "s"), sample(figureWanted, float64(wanted), "replicas"),
	); err != nil {
		return err
	}
	if err := b.replicas(ctx, 1); err != nil {
		return err
	}
	return wait(ctx, b.settle)
}

func (b *bench) scaler() string { return "bench-" + b.deployment }

func (b *bench) removeHPA(ctx context.Context) error {
	err := b.kube.AutoscalingV2().HorizontalPodAutoscalers(b.namespace).Delete(ctx, b.scaler(), metav1.DeleteOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}
