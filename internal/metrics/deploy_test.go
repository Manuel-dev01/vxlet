package metrics_test

import (
	"fmt"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	corev1listers "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
	"sigs.k8s.io/yaml"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/internal/metrics"
	"github.com/Manuel-dev01/vxlet/internal/metrics/metricstest"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
)

// described is a metric's type and its labels, in the order of the alphabet.
type described struct {
	kind   string
	labels []string
}

// all are the metrics that there can be.
func all(t *testing.T) map[string]described {
	m := metrics.New("v1")
	m.Watch(corev1listers.NewPodLister(cache.NewIndexer(cache.MetaNamespaceKeyFunc, nil)), func() *agentv1.ServiceTable { return nil })
	m.Leads(time.Now())
	m.Call(client.Call{Method: machinepb.Machine_Get_FullMethodName})
	m.Call(client.Call{Method: agentv1.Agent_Status_FullMethodName, Guest: agentv1.ServiceName, Err: &client.Failure{Code: "x"}})
	found := map[string]described{}
	for name, family := range metricstest.Families(t, m) {
		one := described{kind: strings.ToLower(family.GetType().String())}
		for _, label := range family.GetMetric()[0].GetLabel() {
			one.labels = append(one.labels, label.GetName())
		}
		found[name] = one
	}
	return found
}

func read(t *testing.T, file string) string {
	t.Helper()
	text, err := os.ReadFile("../../deploy/" + file)
	if err != nil {
		t.Fatal(err)
	}
	return string(text)
}

// The table in deploy/README.md has each metric, with its type and labels, and no other.
func TestReadme(t *testing.T) {
	quoted := regexp.MustCompile("`([a-z_]+)`")
	told := map[string]described{}
	for line := range strings.Lines(read(t, "README.md")) {
		cells := strings.Split(line, "|")
		if len(cells) != 6 || !strings.HasPrefix(cells[1], " `vxlet_") {
			continue
		}
		one := described{kind: strings.TrimSpace(cells[2])}
		for _, label := range quoted.FindAllStringSubmatch(cells[3], -1) {
			one.labels = append(one.labels, label[1])
		}
		slices.Sort(one.labels)
		told[strings.Trim(cells[1], " `")] = one
	}
	if got, want := fmt.Sprint(told), fmt.Sprint(all(t)); got != want {
		t.Errorf("deploy/README.md has\n%s\nand there are\n%s", got, want)
	}
}

// The rules are about metrics, labels and outcomes that there are. Whether Prometheus takes the expressions is for
// promtool to say.
func TestRules(t *testing.T) {
	var file struct {
		Groups []struct {
			Name  string `json:"name"`
			Rules []struct {
				Record      string            `json:"record"`
				Alert       string            `json:"alert"`
				Expr        string            `json:"expr"`
				For         string            `json:"for"`
				Labels      map[string]string `json:"labels"`
				Annotations map[string]string `json:"annotations"`
			} `json:"rules"`
		} `json:"groups"`
	}
	if err := yaml.UnmarshalStrict([]byte(read(t, "prometheus/rules.yml")), &file); err != nil {
		t.Fatal(err)
	}
	there := all(t)
	selector := regexp.MustCompile(`(vxlet_[a-z_]+)(?:\{([^}]*)\})?`)
	matcher := regexp.MustCompile(`([a-z_]+)=~?"([^"]*)"`)
	n := 0
	for _, rule := range file.Groups[0].Rules {
		n++
		if (rule.Record == "") == (rule.Alert == "") || rule.Expr == "" || rule.Alert != "" && (rule.For == "" || rule.Annotations["summary"] == "" || rule.Labels["severity"] == "") {
			t.Errorf("a rule lacks something: %+v", rule)
		}
		for _, one := range selector.FindAllStringSubmatch(rule.Expr, -1) {
			metric, ok := there[one[1]]
			for _, suffix := range []string{"_bucket", "_count", "_sum"} {
				if base, cut := strings.CutSuffix(one[1], suffix); cut && there[base].kind == "histogram" {
					metric, ok = there[base], true
				}
			}
			if !ok {
				t.Errorf("%s%s: there is no metric %s", rule.Record, rule.Alert, one[1])
			}
			for _, match := range matcher.FindAllStringSubmatch(one[2], -1) {
				if !slices.Contains(metric.labels, match[1]) {
					t.Errorf("%s: %s has no label %s", rule.Alert, one[1], match[1])
				}
				for value := range strings.SplitSeq(match[2], "|") {
					if strings.HasPrefix(one[1], "vxlet_virtax_call") && match[1] == "outcome" && value != "ok" && !(&client.Failure{Code: value}).Known() {
						t.Errorf("%s: no call has the outcome %s", rule.Alert, value)
					}
				}
			}
		}
	}
	if n == 0 {
		t.Error("there are no rules")
	}
}

// Prometheus is sent to where vxlet listens when nothing else is said.
func TestScrape(t *testing.T) {
	var file struct {
		RuleFiles []string `json:"rule_files"`
		Scrape    []struct {
			Job    string `json:"job_name"`
			Static []struct {
				Targets []string `json:"targets"`
			} `json:"static_configs"`
		} `json:"scrape_configs"`
	}
	if err := yaml.Unmarshal([]byte(read(t, "prometheus/scrape.yml")), &file); err != nil {
		t.Fatal(err)
	}
	if len(file.Scrape) != 1 || file.Scrape[0].Job != "vxlet" || !slices.Equal(file.Scrape[0].Static[0].Targets, []string{"127.0.0.1:9464"}) || !slices.Equal(file.RuleFiles, []string{"rules.yml"}) {
		t.Errorf("the configuration is %+v", file)
	}
}
