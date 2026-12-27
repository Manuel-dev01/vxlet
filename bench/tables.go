package main

import (
	"cmp"
	"fmt"
	"io"
	"slices"

	"github.com/Manuel-dev01/vxlet/bench/figures"
)

// docsSay is what docs.virtax.dev says of each step on virtax's own server, for build e446862e, in seconds.
var docsSay = []struct {
	figure, name string
	seconds      float64
}{
	{figureBoot, "Cold boot, `oci`, until it answers a command", 0.685},
	{figureCapture, "Capture, until the point is ready", 0.118},
	{figureStart, "Start from a point, until it answers a command", 0.087},
	{figureCopy, "Disk copy, until it is ready", 0.052},
}

// printOthers prints the tables of all scenarios but scale, for which there are samples.
func printOthers(to io.Writer, values map[string]map[kind][]float64, kinds []kind) {
	p := &tables{to: to, values: values}
	kinds = slices.SortedFunc(slices.Values(kinds), func(a, b kind) int { return cmp.Or(cmp.Compare(a.mode, b.mode), a.n-b.n, a.from-b.from) })
	for _, k := range kinds {
		if n := len(values[figureTotal][k]); n > 0 {
			p.row("Load until enough replicas are ready, with a HorizontalPodAutoscaler.",
				[]string{"Mode", "Runs", "Detect, median", "Actuate, median", "Total, median", "Total, slowest"},
				k.mode, n, p.median(figureDetect, k, "%.1f s"), p.median(figureActuate, k, "%.1f s"), p.median(figureTotal, k, "%.1f s"), p.slowest(figureTotal, k, "%.1f s"))
		}
	}
	for _, k := range kinds {
		if moves := values[figureMoved][k]; len(moves) > 0 {
			p.moves(k, len(moves))
		}
	}
	for _, k := range kinds {
		for _, one := range []struct{ figure, name string }{{figureSnapshot, "VolumeSnapshot until it can be used"}, {figureRestore, "Claim of the snapshot until a pod with it is ready"}} {
			if n := len(values[one.figure][k]); n > 0 {
				p.row("Volume snapshots.", []string{"Action", "Runs", "Median", "Slowest"}, one.name, n, p.median(one.figure, k, "%.2f s"), p.slowest(one.figure, k, "%.2f s"))
			}
		}
	}
	for _, k := range kinds {
		for _, one := range docsSay {
			if n := len(values[one.figure][k]); n > 0 {
				p.row("virtax itself on this server, beside what its docs say of theirs (build e446862e).", []string{"Action", "Runs", "Here, median", "Here, slowest", "docs.virtax.dev"},
					one.name, n, p.median(one.figure, k, "%.3f s"), p.slowest(one.figure, k, "%.3f s"), fmt.Sprintf("%.3f s", one.seconds))
			}
		}
	}
	for _, note := range p.notes {
		fmt.Fprintln(to, "\n"+note)
	}
	if p.title != "" {
		fmt.Fprintln(to)
	}
}

type tables struct {
	to     io.Writer
	values map[string]map[kind][]float64
	title  string // of the table that is being printed
	notes  []string
}

// row prints a row, and before the first of a table its head.
func (p *tables) row(title string, head []string, cells ...any) {
	line := func(cells ...any) {
		for _, cell := range cells {
			fmt.Fprintf(p.to, "| %v ", cell)
		}
		fmt.Fprintln(p.to, "|")
	}
	if p.title != title {
		if p.title != "" {
			fmt.Fprintln(p.to)
		}
		p.title = title
		fmt.Fprintf(p.to, "%s\n\n", title)
		var names, rule []any
		for _, name := range head {
			names, rule = append(names, name), append(rule, "---")
		}
		line(names...)
		line(rule...)
	}
	line(cells...)
}

func (p *tables) median(figure string, k kind, format string) string {
	is, err := figures.Summarize(p.values[figure][k])
	if err != nil {
		return "not measured"
	}
	for _, out := range is.Outliers {
		p.notes = append(p.notes, fmt.Sprintf("%s, %s: "+format+" was left out of the median as more than three times it.", figure, k.mode, out))
	}
	return fmt.Sprintf(format, is.Median)
}

func (p *tables) slowest(figure string, k kind, format string) string {
	is, err := figures.Summarize(p.values[figure][k])
	if err != nil {
		return "not measured"
	}
	return fmt.Sprintf(format, is.Slowest)
}

func (p *tables) moves(k kind, moves int) {
	sum := func(figure string) (all float64) {
		for _, one := range p.values[figure][k] {
			all += one
		}
		return all
	}
	pause := p.values[figurePause][k]
	head := []string{"Moves", "Pause, median", "Pause, slowest"}
	cells := []any{moves, p.median(figurePause, k, "%.0f ms"), p.slowest(figurePause, k, "%.0f ms")}
	if is, err := figures.Summarize(pause); err == nil && is.Percentiles != nil {
		head = []string{"Moves", "Pause p50", "Pause p90", "Pause p99", "Pause, slowest"}
		cells = []any{moves, cells[1], fmt.Sprintf("%.0f ms", is.Percentiles.P90), fmt.Sprintf("%.0f ms", is.Percentiles.P99), cells[2]}
	}
	head = append(head, "Whole move, median", "Failed requests", "Slowest request", "Same pod, address and restarts")
	cells = append(cells, p.median(figureMoved, k, "%.2f s"), fmt.Sprintf("%.0f of %.0f", sum(figureFailed), sum(figureRequests)),
		p.slowest(figureWorst, k, "%.0f ms"), fmt.Sprintf("%.0f of %d", sum(figureSame), moves))
	p.row("Moves of a running pod from worker to worker, while requests go to it through its Service.", head, cells...)
	if off := len(p.values[figureStayed][k]); off > 0 {
		p.notes = append(p.notes, fmt.Sprintf("Called off by virtax, with the pod going on where it was: %d more moves. The requests count these too.", off))
	}
	if len(pause) < moves {
		p.notes = append(p.notes, fmt.Sprintf("The pause was heard of %d of the %d moves, and the figures are of these.", len(pause), moves))
	}
}
