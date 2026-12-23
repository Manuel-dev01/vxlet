package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const goOutput = `{"Action":"start","Package":"p"}
{"Action":"run","Test":"TestEndToEnd"}
{"Action":"run","Test":"TestEndToEnd/TestA"}
{"Action":"output","Test":"TestEndToEnd/TestA","Output":"=== RUN   TestEndToEnd/TestA\n"}
{"Action":"pass","Test":"TestEndToEnd/TestA","Elapsed":1.25}
{"Action":"output","Test":"TestEndToEnd/TestB","Output":"    basic.go:90: the pod has 3 containers | one is run\n"}
{"Action":"fail","Test":"TestEndToEnd/TestB","Elapsed":120}
{"Action":"output","Test":"TestEndToEnd/TestC","Output":"    x.go:1: not here\n"}
{"Action":"skip","Test":"TestEndToEnd/TestC","Elapsed":0}
{"Action":"run","Test":"TestEndToEnd/TestD"}
{"Action":"fail","Test":"TestEndToEnd","Elapsed":121}
`

const junit = `<?xml version="1.0" encoding="UTF-8"?>
<testsuites tests="4"><testsuite name="Kubernetes e2e suite">
<testcase name="[ReportBeforeSuite]" status="passed" time="0"></testcase>
<testcase name="[It] [sig-node] Pods a" status="passed" time="2.5"></testcase>
<testcase name="[It] [sig-node] Pods b" status="failed" time="3"><failure message="no port" type="failed">long</failure></testcase>
<testcase name="[It] [sig-node] Pods c" status="skipped" time="0"><skipped message="skipped"></skipped></testcase>
<testcase name="[It] [sig-node] Pods d" status="skipped" time="0"><skipped message="skipped - needs two nodes"></skipped></testcase>
</testsuite></testsuites>`

func report(t *testing.T, text, why string) (string, error) {
	dir := t.TempDir()
	input := filepath.Join(dir, "in")
	args := []string{input}
	if err := os.WriteFile(input, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	if why != "" {
		file := filepath.Join(dir, "why")
		if err := os.WriteFile(file, []byte(why), 0o600); err != nil {
			t.Fatal(err)
		}
		args = []string{"-why", file, input}
	}
	var out bytes.Buffer
	err := run(args, &out, &out)
	return out.String(), err
}

func TestReport(t *testing.T) {
	for _, c := range []struct {
		name, text, why string
		want            []string
	}{
		{"go", goOutput, "", []string{
			"| 4 | 1 | 2 | 1 |", `| TestB | **unexplained**: basic.go:90: the pod has 3 containers \| one is run |`,
			"| TestD | **unexplained**: it did not end |", "| TestC | x.go:1: not here |", "| TestA | 1.2 |"}},
		{"explained", goOutput, "# a note\nTestB = unsupported: vxlet runs one container per pod\n", []string{"| TestB | unsupported: vxlet runs one container per pod |"}},
		{"junit", junit, "", []string{"| 3 | 1 | 1 | 1 |", "| [sig-node] Pods b | **unexplained**: no port |", "| [sig-node] Pods d | skipped - needs two nodes |", "| [sig-node] Pods a | 2.5 |"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, err := report(t, c.text, c.why)
			if err != nil {
				t.Fatal(err)
			}
			for _, line := range c.want {
				if !strings.Contains(got, line+"\n") {
					t.Errorf("no line %q in\n%s", line, got)
				}
			}
		})
	}
	for name, why := range map[string]string{"it passed": "TestA = bug: x", "no such test": "TestX = bug: x", "no class": "TestB = who knows", "no reason": "TestB"} {
		if got, err := report(t, goOutput, why); err == nil {
			t.Errorf("%s: it takes %q:\n%s", name, why, got)
		}
	}
	if _, err := report(t, `{"Action":"start"}`, ""); err == nil {
		t.Error("a run without tests is a report")
	}
}
