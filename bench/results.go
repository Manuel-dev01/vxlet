package main

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"

	"github.com/Manuel-dev01/vxlet/bench/figures"
	clusterapi "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/cluster"
)

// sample is one measurement, as samples.jsonl keeps it.
type sample struct {
	Figure string    `json:"figure"`
	Mode   string    `json:"mode"`
	From   int       `json:"from"`
	N      int       `json:"n"`
	Run    int       `json:"run"`
	Sample int       `json:"sample"`
	Value  float64   `json:"value"`
	Unit   string    `json:"unit"`
	Pod    string    `json:"pod,omitempty"`
	T      time.Time `json:"t"`
}

// about is what a measurement was made on and with. It has nothing of who made it.
type about struct {
	T          time.Time         `json:"t"`
	Args       map[string]any    `json:"args"`
	Hardware   map[string]string `json:"hardware"`
	Kernel     string            `json:"kernel"`
	KSM        string            `json:"ksm"`
	Virtax     string            `json:"virtax"`
	Rules      uint32            `json:"rules"`
	Overcommit []string          `json:"overcommit"`
	Kubernetes string            `json:"kubernetes"`
	Vxlet      string            `json:"vxlet"`
	Image      string            `json:"image"`
	Resources  string            `json:"resources"`
}

// results is the directory that a measurement is kept in.
type results struct {
	dir                      string
	samples, markers, events *os.File
}

func openResults(dir string) (*results, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	samples, err := appendTo(dir, "samples.jsonl")
	if err != nil {
		return nil, err
	}
	markers, err := appendTo(dir, "markers.jsonl")
	if err != nil {
		return nil, errors.Join(err, samples.Close())
	}
	events, err := appendTo(dir, "events.jsonl")
	if err != nil {
		return nil, errors.Join(err, samples.Close(), markers.Close())
	}
	return &results{dir, samples, markers, events}, nil
}

func appendTo(dir, name string) (*os.File, error) {
	return os.OpenFile(filepath.Join(dir, name), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
}

func (r *results) close() { _, _, _ = r.samples.Close(), r.markers.Close(), r.events.Close() }

func (r *results) sample(s sample) error { return json.NewEncoder(r.samples).Encode(s) }

func (r *results) marker(m mark) error { return json.NewEncoder(r.markers).Encode(m) }

func (r *results) event(e event) error { return json.NewEncoder(r.events).Encode(e) }

// describe adds what this measurement is made with to meta.jsonl.
func (r *results) describe(ctx context.Context, b *bench, container corev1.Container, args map[string]any) error {
	virtax, err := b.virtax.Cluster.Version(ctx, &clusterapi.VersionRequest{})
	if err != nil {
		return err
	}
	nodes, err := b.virtax.Cluster.Nodes(ctx, &clusterapi.NodesRequest{})
	if err != nil {
		return err
	}
	kubernetes, err := b.kube.Discovery().ServerVersion()
	if err != nil {
		return err
	}
	resources, err := json.Marshal(container.Resources)
	if err != nil {
		return err
	}
	is := about{
		T:        time.Now().UTC(),
		Args:     args,
		Hardware: hardware(), Kernel: command("uname", "-r"), KSM: file("/sys/kernel/mm/ksm/run"),
		Virtax: virtax.GetBuild(), Rules: virtax.GetRules(), Kubernetes: kubernetes.GitVersion, Vxlet: commit(),
		Image: container.Image, Resources: string(resources),
	}
	for _, member := range nodes.GetMembers() {
		if member.GetNode().GetWorker() == nil {
			continue
		}
		most := "disabled"
		if !member.GetOvercommit().GetDisabled() {
			most = fmt.Sprint(member.GetOvercommit().GetTimes())
		}
		is.Overcommit = append(is.Overcommit, most)
	}
	meta, err := appendTo(r.dir, "meta.jsonl")
	if err != nil {
		return err
	}
	return errors.Join(json.NewEncoder(meta).Encode(is), meta.Close())
}

func file(path string) string {
	text, err := os.ReadFile(path)
	if err != nil {
		return "unknown"
	}
	return strings.TrimSpace(string(text))
}

func command(name string, args ...string) string {
	text, err := exec.Command(name, args...).Output()
	if err != nil {
		return "unknown"
	}
	return strings.TrimSpace(string(text))
}

// commit is that of vxlet, in whose repository this runs. Raw results do not make it dirty.
func commit() string {
	is := command("git", "rev-parse", "HEAD")
	if command("git", "status", "--porcelain", "--", ":/", ":(top,exclude)bench/results") != "" {
		is += "-dirty"
	}
	return is
}

func hardware() map[string]string {
	has := map[string]string{"disks": command("lsblk", "-dn", "-e", "7", "-o", "NAME,SIZE,MODEL")}
	lscpu := command("lscpu")
	for _, name := range []string{"Model name", "Socket(s)", "Core(s) per socket", "CPU(s)"} {
		if found := regexp.MustCompile(`(?m)^` + regexp.QuoteMeta(name) + `:\s+(.+)$`).FindStringSubmatch(lscpu); found != nil {
			has[name] = found[1]
		}
	}
	if bytes, err := memInfo("MemTotal"); err == nil {
		has["memory"] = fmt.Sprintf("%.1f GiB", float64(bytes)/(1<<30))
	}
	return has
}

func memAvailable() (uint64, error) { return memInfo("MemAvailable") }

// memInfo is a line of /proc/meminfo, in bytes.
func memInfo(name string) (uint64, error) {
	text, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return 0, err
	}
	for line := range strings.Lines(string(text)) {
		if fields := strings.Fields(line); len(fields) == 3 && fields[0] == name+":" {
			kib, err := strconv.ParseUint(fields[1], 10, 64)
			return kib << 10, err
		}
	}
	return 0, fmt.Errorf("/proc/meminfo has no %s", name)
}

// readSamples reads all samples of some directories.
func readSamples(dirs []string) (all []sample, err error) {
	for _, dir := range dirs {
		text, err := os.ReadFile(filepath.Join(dir, "samples.jsonl"))
		if err != nil {
			return nil, err
		}
		lines := bufio.NewScanner(bytes.NewReader(text))
		for n := 1; lines.Scan(); n++ {
			var one sample
			if err := json.Unmarshal(lines.Bytes(), &one); err != nil {
				return nil, fmt.Errorf("%s: line %d of samples.jsonl: %w", dir, n, err)
			}
			all = append(all, one)
		}
		if err := lines.Err(); err != nil {
			return nil, err
		}
	}
	return all, nil
}

// kind is what samples are summarised by.
type kind struct {
	from, n int
	mode    string
}

// printFigures prints the tables that the samples are enough for.
func printFigures(to io.Writer, dirs []string) error {
	all, err := readSamples(dirs)
	if err != nil {
		return err
	}
	values := map[string]map[kind][]float64{}
	var kinds []kind
	for _, one := range all {
		k := kind{one.From, one.N, one.Mode}
		if values[one.Figure] == nil {
			values[one.Figure] = map[kind][]float64{}
		}
		values[one.Figure][k] = append(values[one.Figure][k], one.Value)
		if !slices.Contains(kinds, k) {
			kinds = append(kinds, k)
		}
	}
	var notes []string
	get := func(figure string, k kind) (figures.Summary, bool) {
		summary, err := figures.Summarize(values[figure][k])
		return summary, err == nil
	}
	printOthers(to, values, kinds)
	kinds = slices.DeleteFunc(kinds, func(k kind) bool { return len(values[figureAllReady][k]) == 0 })
	if len(kinds) == 0 {
		return nil
	}
	slices.SortFunc(kinds, func(a, b kind) int { return cmp.Or(a.from-b.from, a.n-b.n, strings.Compare(a.mode, b.mode)) }) // cold first
	cell := func(figure string, k kind, format string, slowest bool) string {
		is, ok := get(figure, k)
		if !ok {
			return "not measured"
		}
		if slowest {
			return fmt.Sprintf(format, is.Slowest)
		}
		for _, out := range is.Outliers {
			notes = append(notes, fmt.Sprintf("%s, %s, %d → %d: "+format+" was left out as more than three times the median.", figure, k.mode, k.from, k.n, out))
		}
		return fmt.Sprintf(format, is.Median)
	}
	times := func(figure string, k kind) string {
		other := k
		other.mode = modeCold
		is, ok := get(figure, k)
		cold, both := get(figure, other)
		if k.mode == modeCold || !ok || !both || is.Median <= 0 {
			return "–"
		}
		return fmt.Sprintf("%.1f×", cold.Median/is.Median)
	}

	fmt.Fprintln(to, "| Scale | Mode | Runs | All ready, median | All ready, slowest | Per replica ready, median | Forked | Speed-up |\n|---|---|---|---|---|---|---|---|")
	for _, k := range kinds {
		runs := values[figureAllReady][k]
		forked := 0.0
		for _, n := range values[figureForked][k] {
			forked += n
		}
		fmt.Fprintf(to, "| %d → %d | %s | %d | %s | %s | %s | %.0f of %d | %s |\n", k.from, k.n, k.mode, len(runs),
			cell(figureAllReady, k, "%.2f s", false), cell(figureAllReady, k, "%.2f s", true), cell(figurePodReady, k, "%.2f s", false),
			forked, len(runs)*(k.n-k.from), times(figureAllReady, k))
	}
	fmt.Fprintln(to, "\nMemory per extra replica, from the server's MemAvailable; in brackets virtax's own count, which does not measure what a fork takes.\n\n| Scale | Mode | Idle, MiB | After work, MiB | Replicas per GiB (idle) | Density against cold |\n|---|---|---|---|---|---|")
	for _, k := range kinds {
		density := "not measured"
		if is, ok := get(figureHostIdle, k); ok && is.Median > 0 {
			density = fmt.Sprintf("%.1f", 1024/is.Median)
		}
		fmt.Fprintf(to, "| %d → %d | %s | %s (%s) | %s (%s) | %s | %s |\n", k.from, k.n, k.mode,
			cell(figureHostIdle, k, "%.0f", false), cell(figureUsedIdle, k, "%.0f", false),
			cell(figureHostWork, k, "%.0f", false), cell(figureUsedWork, k, "%.0f", false), density, times(figureHostIdle, k))
	}
	headed := false
	for _, k := range kinds {
		if len(values[figureFirst][k]) == 0 {
			continue
		}
		if !headed {
			headed = true
			fmt.Fprintln(to, "\nRequests to the new replicas, from inside each and to at most eight at once, when all have been ready for some time.\n\n| Scale | Mode | Replicas | First request, median | First request, slowest | Later requests, median |\n|---|---|---|---|---|---|")
		}
		fmt.Fprintf(to, "| %d → %d | %s | %d | %s | %s | %s |\n", k.from, k.n, k.mode, len(values[figureFirst][k]),
			cell(figureFirst, k, "%.3f s", false), cell(figureFirst, k, "%.3f s", true), cell(figureLater, k, "%.3f s", false))
	}
	headed = false
	for _, k := range kinds {
		for _, s := range stages {
			if len(values[s.figure][k]) == 0 {
				continue
			}
			if !headed {
				headed = true
				fmt.Fprintln(to, "\nWhere the time of a new replica goes, by vxlet's own clock. The stages follow on one another.\n\n| Scale | Mode | Stage | Median | Slowest |\n|---|---|---|---|---|")
			}
			fmt.Fprintf(to, "| %d → %d | %s | %s | %s | %s |\n", k.from, k.n, k.mode, s.name, cell(s.figure, k, "%.3f s", false), cell(s.figure, k, "%.3f s", true))
		}
	}
	for _, note := range notes {
		fmt.Fprintln(to, "\n"+note)
	}
	return nil
}
