// Command report makes a Markdown table of what a test suite did, from the output of go test -json or from a JUnit
// file, as the conformance tests write one:
//
//	go run ./test/report results/vk-e2e/<run>.jsonl
//	go run ./test/report -why results/conformance/why.txt results/conformance/junit.xml
//
// Every test that failed is in it. The file of -why explains some of them, with a line for each:
//
//	<name of the test> = <bug|unsupported|environment>: <why>
//
// A failure that it does not explain is shown as unexplained, and a line for a test that did not fail is an error, so
// that the explanations cannot outlive what they explain.
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"encoding/xml"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
)

func main() {
	if err := run(os.Args[1:], os.Stdout, os.Stderr); err != nil {
		if !errors.Is(err, flag.ErrHelp) {
			fmt.Fprintln(os.Stderr, "report:", err)
		}
		os.Exit(1)
	}
}

type result string

const (
	passed  result = "passed"
	failed  result = "failed"
	skipped result = "skipped"
)

type test struct {
	name    string
	result  result
	seconds float64
	said    string // what a failed one said first
}

func run(args []string, stdout, stderr io.Writer) error {
	flags := flag.NewFlagSet("report", flag.ContinueOnError)
	flags.SetOutput(stderr)
	why := flags.String("why", "", "the `file` that explains failures")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 1 {
		return errors.New("which file?")
	}
	text, err := os.ReadFile(flags.Arg(0))
	if err != nil {
		return err
	}
	read := goTests
	if bytes.HasPrefix(bytes.TrimSpace(text), []byte("<")) {
		read = junitTests
	}
	tests, err := read(text)
	if err != nil {
		return fmt.Errorf("%s: %w", flags.Arg(0), err)
	}
	if len(tests) == 0 {
		return fmt.Errorf("%s has no tests", flags.Arg(0))
	}
	reasons := map[string]string{}
	if *why != "" {
		text, err := os.ReadFile(*why)
		if err != nil {
			return err
		}
		if reasons, err = explained(string(text), tests); err != nil {
			return fmt.Errorf("%s: %w", *why, err)
		}
	}
	return table(stdout, tests, reasons)
}

// goTests reads the output of go test -json. A test that has others in it is not one itself, and one without an end
// has failed: the process ended first.
func goTests(text []byte) ([]test, error) {
	var tests []*test
	find := func(name string) *test {
		for _, one := range tests {
			if one.name == name {
				return one
			}
		}
		one := &test{name: name}
		tests = append(tests, one)
		return one
	}
	lines := bufio.NewScanner(bytes.NewReader(text))
	lines.Buffer(nil, 1<<20)
	for n := 1; lines.Scan(); n++ {
		var event struct {
			Action, Test, Output string
			Elapsed              float64
		}
		if err := json.Unmarshal(lines.Bytes(), &event); err != nil {
			return nil, fmt.Errorf("line %d: %w", n, err)
		}
		if event.Test == "" {
			continue
		}
		one := find(event.Test)
		switch event.Action {
		case "pass":
			one.result, one.seconds = passed, event.Elapsed
		case "fail":
			one.result, one.seconds = failed, event.Elapsed
		case "skip":
			one.result, one.seconds = skipped, event.Elapsed
		case "output":
			said := strings.TrimSpace(event.Output)
			if one.said == "" && said != "" && !strings.HasPrefix(said, "=== ") && !strings.HasPrefix(said, "--- ") {
				one.said = said
			} else if strings.Contains(strings.ToLower(said), "fail") && !strings.HasPrefix(said, "--- ") {
				one.said = said
			}
		}
	}
	if err := lines.Err(); err != nil {
		return nil, err
	}
	var all []test
	for _, one := range tests {
		if slices.ContainsFunc(tests, func(other *test) bool { return strings.HasPrefix(other.name, one.name+"/") }) {
			continue
		}
		if one.result == "" {
			one.result, one.said = failed, "it did not end"
		}
		one.name = one.name[strings.LastIndex(one.name, "/")+1:]
		all = append(all, *one)
	}
	return all, nil
}

// junitTests reads what Ginkgo writes. The tests that its focus left out are not in what was selected.
func junitTests(text []byte) ([]test, error) {
	type problem struct {
		Message string `xml:"message,attr"`
	}
	var suites struct {
		Suites []struct {
			Cases []struct {
				Name    string   `xml:"name,attr"`
				Status  string   `xml:"status,attr"`
				Time    float64  `xml:"time,attr"`
				Failure *problem `xml:"failure"`
				Error   *problem `xml:"error"`
				Skipped *problem `xml:"skipped"`
			} `xml:"testcase"`
		} `xml:"testsuite"`
	}
	if err := xml.Unmarshal(text, &suites); err != nil {
		return nil, err
	}
	var all []test
	for _, suite := range suites.Suites {
		for _, one := range suite.Cases {
			is := test{name: strings.TrimPrefix(one.Name, "[It] "), result: passed, seconds: one.Time}
			switch bad := or(one.Failure, one.Error); {
			case bad != nil:
				is.result, is.said = failed, bad.Message
			case !strings.HasPrefix(one.Name, "[It] ") && one.Status != "":
				continue // the suite's own steps
			case one.Skipped != nil && one.Skipped.Message == "skipped":
				continue // not in the focus
			case one.Skipped != nil:
				is.result, is.said = skipped, one.Skipped.Message
			}
			all = append(all, is)
		}
	}
	return all, nil
}

func or[T any](a, b *T) *T {
	if a != nil {
		return a
	}
	return b
}

// explained reads the reasons for failures.
func explained(text string, tests []test) (map[string]string, error) {
	reasons := map[string]string{}
	for line := range strings.Lines(text) {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		name, why, ok := strings.Cut(line, " = ")
		class, _, _ := strings.Cut(why, ":")
		if !ok || !slices.Contains([]string{"bug", "unsupported", "environment"}, class) {
			return nil, fmt.Errorf("%q is not <test> = <bug|unsupported|environment>: <why>", line)
		}
		if !slices.ContainsFunc(tests, func(t test) bool { return t.name == name && t.result == failed }) {
			return nil, fmt.Errorf("it explains %q, which did not fail", name)
		}
		reasons[name] = why
	}
	return reasons, nil
}

func table(to io.Writer, tests []test, reasons map[string]string) error {
	count := map[result]int{}
	for _, one := range tests {
		count[one.result]++
	}
	var text strings.Builder
	fmt.Fprintf(&text, "| Selected | Passed | Failed | Skipped |\n|---|---|---|---|\n| %d | %d | %d | %d |\n",
		len(tests), count[passed], count[failed], count[skipped])
	cell := func(s string) string {
		return strings.ReplaceAll(strings.Join(strings.Fields(s), " "), "|", `\|`)
	}
	for _, kind := range []result{failed, skipped} {
		if count[kind] == 0 {
			continue
		}
		fmt.Fprintf(&text, "\n| %s | Why |\n|---|---|\n", strings.ToUpper(string(kind[:1]))+string(kind[1:]))
		for _, one := range tests {
			if one.result != kind {
				continue
			}
			why := one.said
			if kind == failed {
				if why = reasons[one.name]; why == "" {
					why = "**unexplained**: " + one.said
				}
			}
			fmt.Fprintf(&text, "| %s | %s |\n", cell(one.name), cell(why))
		}
	}
	text.WriteString("\n| Passed | Seconds |\n|---|---|\n")
	for _, one := range tests {
		if one.result == passed {
			fmt.Fprintf(&text, "| %s | %.1f |\n", cell(one.name), one.seconds)
		}
	}
	_, err := io.WriteString(to, text.String())
	return err
}
