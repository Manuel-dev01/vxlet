package stats

import (
	"context"
	"time"

	dto "github.com/prometheus/client_model/go"
	"google.golang.org/protobuf/proto"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	statsv1alpha1 "k8s.io/kubelet/pkg/apis/stats/v1alpha1"
)

// GetMetricsResource is what the kubelet serves at /metrics/resource, under the kubelet's own names
// (kubernetes v1.37.1, pkg/kubelet/metrics/collectors/resource_metrics.go).
//
// metrics-server v0.9.2 makes its rates from the counters and their timestamps. It drops a pod whose
// processor or memory figure is missing or 0, and it compares two samples of a pod only when the container
// started before the first of them.
func (s *Source) GetMetricsResource(ctx context.Context) ([]*dto.MetricFamily, error) {
	r, err := s.round(ctx)
	if err != nil {
		return nil, err
	}
	return families(r.summary, r.failed), nil
}

func families(summary *statsv1alpha1.Summary, failed bool) []*dto.MetricFamily {
	counter, gauge := dto.MetricType_COUNTER, dto.MetricType_GAUGE
	var (
		nodeCPU         = family("node_cpu_usage_seconds_total", "Cumulative cpu time consumed by the node in core-seconds", counter)
		nodeMemory      = family("node_memory_working_set_bytes", "Current working set of the node in bytes", gauge)
		containerCPU    = family("container_cpu_usage_seconds_total", "Cumulative cpu time consumed by the container in core-seconds", counter)
		containerMemory = family("container_memory_working_set_bytes", "Current working set of the container in bytes", gauge)
		containerStart  = family("container_start_time_seconds", "Start time of the container since unix epoch in seconds", gauge)
		podCPU          = family("pod_cpu_usage_seconds_total", "Cumulative cpu time consumed by the pod in core-seconds", counter)
		podMemory       = family("pod_memory_working_set_bytes", "Current working set of the pod in bytes", gauge)
		scrapeError     = family("resource_scrape_error", "1 if there was an error while getting container metrics, 0 otherwise", gauge)
	)
	addCPU(nodeCPU, summary.Node.CPU)
	addMemory(nodeMemory, summary.Node.Memory)
	for _, pod := range summary.Pods {
		ofPod := []string{"namespace", pod.PodRef.Namespace, "pod", pod.PodRef.Name}
		addCPU(podCPU, pod.CPU, ofPod...)
		addMemory(podMemory, pod.Memory, ofPod...)
		for _, container := range pod.Containers {
			ofContainer := append([]string{"container", container.Name}, ofPod...)
			addCPU(containerCPU, container.CPU, ofContainer...)
			addMemory(containerMemory, container.Memory, ofContainer...)
			if !container.StartTime.IsZero() {
				add(containerStart, seconds(uint64(container.StartTime.UnixNano())), metav1.Time{}, ofContainer...)
			}
		}
	}
	failures := 0.0
	if failed {
		failures = 1
	}
	add(scrapeError, failures, metav1.Time{})

	var filled []*dto.MetricFamily
	for _, f := range []*dto.MetricFamily{
		containerCPU, containerMemory, containerStart, nodeCPU, nodeMemory, podCPU, podMemory, scrapeError,
	} {
		if len(f.Metric) > 0 { // the text format has no family without a metric
			filled = append(filled, f)
		}
	}
	return filled
}

func family(name, help string, kind dto.MetricType) *dto.MetricFamily {
	return &dto.MetricFamily{Name: &name, Help: &help, Type: &kind}
}

func addCPU(f *dto.MetricFamily, cpu *statsv1alpha1.CPUStats, labels ...string) {
	if cpu != nil && cpu.UsageCoreNanoSeconds != nil {
		add(f, seconds(*cpu.UsageCoreNanoSeconds), cpu.Time, labels...)
	}
}

func addMemory(f *dto.MetricFamily, memory *statsv1alpha1.MemoryStats, labels ...string) {
	if memory != nil && memory.WorkingSetBytes != nil {
		add(f, float64(*memory.WorkingSetBytes), memory.Time, labels...)
	}
}

func seconds(nanoseconds uint64) float64 { return float64(nanoseconds) / float64(time.Second) }

// add adds a metric. labels are names, each followed by its value. at is left out when it is zero, as the
// kubelet does for what is no sample.
func add(f *dto.MetricFamily, value float64, at metav1.Time, labels ...string) {
	metric := &dto.Metric{}
	for i := 0; i < len(labels); i += 2 {
		metric.Label = append(metric.Label, &dto.LabelPair{Name: &labels[i], Value: &labels[i+1]})
	}
	if !at.IsZero() {
		metric.TimestampMs = proto.Int64(at.UnixMilli())
	}
	if f.GetType() == dto.MetricType_COUNTER {
		metric.Counter = &dto.Counter{Value: &value}
	} else {
		metric.Gauge = &dto.Gauge{Value: &value}
	}
	f.Metric = append(f.Metric, metric)
}
