// Package metricstest reads metrics as Prometheus does, for tests.
package metricstest

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"

	"github.com/Manuel-dev01/vxlet/internal/metrics"
)

// Values are the metrics by name and labels, such as `vxlet_pods{phase="Running"}`. A histogram is there with its
// _count and its _sum.
type Values map[string]float64

// Read gives the metrics as they are now.
func Read(t testing.TB, m *metrics.Metrics) Values {
	t.Helper()
	answer := httptest.NewRecorder()
	m.Handler().ServeHTTP(answer, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if answer.Code != http.StatusOK {
		t.Fatalf("/metrics gives %d: %s", answer.Code, answer.Body)
	}
	return Parse(t, answer.Body)
}

// Parse reads the text format, and fails the test when it is not in it.
func Parse(t testing.TB, text io.Reader) Values {
	t.Helper()
	parser := expfmt.NewTextParser(model.LegacyValidation)
	families, err := parser.TextToMetricFamilies(text)
	if err != nil {
		t.Fatalf("the metrics cannot be read: %v", err)
	}
	values := Values{}
	for name, family := range families {
		for _, one := range family.GetMetric() {
			switch family.GetType() {
			case dto.MetricType_HISTOGRAM:
				values[name+"_count"+labelsOf(one)] = float64(one.GetHistogram().GetSampleCount())
				values[name+"_sum"+labelsOf(one)] = one.GetHistogram().GetSampleSum()
			case dto.MetricType_COUNTER:
				values[name+labelsOf(one)] = one.GetCounter().GetValue()
			case dto.MetricType_GAUGE:
				values[name+labelsOf(one)] = one.GetGauge().GetValue()
			default:
				t.Errorf("%s is a %v", name, family.GetType())
			}
		}
	}
	return values
}

func labelsOf(one *dto.Metric) string {
	var labels []string
	for _, label := range one.GetLabel() {
		labels = append(labels, label.GetName()+`="`+label.GetValue()+`"`)
	}
	if len(labels) == 0 {
		return ""
	}
	return "{" + strings.Join(labels, ",") + "}"
}
