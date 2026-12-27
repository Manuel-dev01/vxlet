package main

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/duration"

	"github.com/Manuel-dev01/vxlet/internal/report"
)

// none is what kubectl shows for what is not there.
const none = "<none>"

// noStatus explains why there is no status to read.
func noStatus(err error) error {
	if apierrors.IsNotFound(err) {
		return fmt.Errorf("vxlet has written no status in this cluster: the ConfigMap %s/%s is not there. Is it the right --context, and does vxlet up run?", report.Namespace, report.Name)
	}
	return fmt.Errorf("the status of vxlet cannot be read: %w", err)
}

// stale explains what an old status means.
func stale(node report.Status, now time.Time) string {
	return fmt.Sprintf("the status of the node %s is %s old, and vxlet writes it every minute: vxlet does not run, or cannot reach virtax or Kubernetes. Its log says more: journalctl -u vxlet",
		node.Node, age(node.WrittenAt, now))
}

// view is what a table shows of the status.
type view struct {
	all, json bool // all namespaces, as JSON
}

// openStatus reads the command line of a table and the status, without the namespaces that were not asked for. What is
// wrong with the status is told on stderr.
func (c *call) openStatus(ctx context.Context, args []string) (report.Report, view, error) {
	var v view
	var output string
	c.access()
	c.flags.BoolVar(&v.all, "all-namespaces", false, "show all namespaces")
	c.flags.BoolVar(&v.all, "A", false, "short for --all-namespaces")
	c.flags.StringVar(&output, "output", "", "the `format`: json, or a table when empty")
	c.flags.StringVar(&output, "o", "", "short for --output")
	if err := c.parseNone(args); err != nil {
		return report.Report{}, v, err
	}
	if v.json = output == "json"; output != "" && !v.json {
		return report.Report{}, v, c.bad("--output %s is not known: it is json, or a table when left out", output)
	}
	if err := c.open(); err != nil {
		return report.Report{}, v, err
	}
	status, err := report.Read(ctx, c.kube)
	if err != nil {
		return status, v, noStatus(err)
	}
	now := time.Now()
	for i := range status.Nodes {
		node := &status.Nodes[i]
		if node.Stale(now) {
			c.note("warning: %s", stale(*node, now))
		}
		if node.PodsLeftOut > 0 {
			c.note("warning: %d more pods of the node %s had no room in the status", node.PodsLeftOut, node.Node)
		}
		if node.PointsLeftOut > 0 {
			c.note("warning: %d more ready-points of the node %s had no room in the status", node.PointsLeftOut, node.Node)
		}
		if !v.all {
			node.Pods = slices.DeleteFunc(node.Pods, func(p report.Pod) bool { return p.Namespace != c.namespace })
			node.Points = slices.DeleteFunc(node.Points, func(p report.Point) bool { return p.Namespace != c.namespace })
			node.Moves = slices.DeleteFunc(node.Moves, func(m report.Move) bool { return m.Namespace != c.namespace })
		}
	}
	for key, why := range status.Unreadable {
		c.note("warning: %s in the ConfigMap %s/%s cannot be read, and is left out: %s", key, report.Namespace, report.Name, why)
	}
	if len(status.Nodes) == 0 {
		return status, v, fmt.Errorf("the ConfigMap %s/%s has the status of no node", report.Namespace, report.Name)
	}
	return status, v, nil
}

// nothing says that a table has no rows, as kubectl does.
func (c *call) nothing(what string, v view) {
	if v.all {
		c.note("No %s found", what)
	} else {
		c.note("No %s found in %s namespace.", what, c.namespace)
	}
}

func runPoints(ctx context.Context, c *call, args []string) error {
	status, v, err := c.openStatus(ctx, args)
	if err != nil {
		return err
	}
	type item struct {
		Node string `json:"node"`
		report.Point
	}
	items := []item{}
	for _, node := range status.Nodes {
		for _, point := range node.Points {
			items = append(items, item{node.Node, point})
		}
	}
	if v.json {
		return printJSON(c.stdout, map[string]any{"items": items})
	}
	if len(items) == 0 {
		c.nothing("ready-points", v)
		return nil
	}
	t := newTable(v, "NAME", "REPLICASET", "STATE", "MEMORY", "PINNED", "FORKS", "AGE", "NODE", "WHY")
	for _, p := range items {
		t.row(p.Namespace, p.Name, p.ReplicaSet, p.State, memory(p.MemoryBytes), fmt.Sprintf("%d/%d", len(p.PinnedOn), p.Workers),
			strconv.Itoa(p.Forks), age(p.MadeAt, time.Now()), p.Node, p.Why)
	}
	return t.print(c.stdout)
}

func runStatus(ctx context.Context, c *call, args []string) error {
	status, v, err := c.openStatus(ctx, args)
	if err != nil {
		return err
	}
	if v.json {
		return printJSON(c.stdout, status)
	}
	now := time.Now()
	nodes := newTable(view{}, "NODE", "CLUSTER", "VERSION", "WRITTEN")
	primes := slices.ContainsFunc(status.Nodes, func(node report.Status) bool {
		return slices.ContainsFunc(node.Pods, func(p report.Pod) bool { return p.Prime != "" })
	})
	head := []string{"NAME", "PHASE", "WORKER", "MACHINE", "FORKED FROM"}
	if primes { // most clusters have none
		head = append(head, "PRIMED")
	}
	pods := newTable(v, head...)
	moves := newTable(v, "MOVED POD", "FROM", "TO", "HELD STILL", "AGE", "ERROR")
	for _, node := range status.Nodes {
		nodes.row("", node.Node, node.Cluster, node.Version, age(node.WrittenAt, now)+" ago")
		for _, p := range node.Pods {
			row := []string{p.Name, p.Phase, p.Worker, p.Machine, p.ForkedFrom}
			if primes {
				row = append(row, primed(p, now))
			}
			pods.row(p.Namespace, row...)
		}
		for _, m := range node.Moves {
			still := none
			if m.HeldStillMS != nil && m.Error == "" { // of a machine that was not moved, the time says nothing
				still = fmt.Sprintf("%d ms", *m.HeldStillMS)
			}
			moves.row(m.Namespace, m.Pod, m.From, m.To, still, age(m.At, now), m.Error)
		}
	}
	if err := nodes.print(c.stdout); err != nil {
		return err
	}
	if len(pods.rows) == 0 {
		c.nothing("pods", v)
	}
	for _, t := range []*table{pods, moves} {
		if len(t.rows) == 0 {
			continue
		}
		fmt.Fprintln(c.stdout)
		if err := t.print(c.stdout); err != nil {
			return err
		}
	}
	return nil
}

// primed is how the prime command of a pod went, and how long ago that was over.
func primed(p report.Pod, now time.Time) string {
	if p.Prime == "" || p.Prime == "waiting" {
		return p.Prime
	}
	return p.Prime + ", " + age(p.PrimeAt, now) + " ago"
}

func printJSON(w io.Writer, what any) error {
	encoder := json.NewEncoder(w)
	encoder.SetIndent("", "    ") // as kubectl
	return encoder.Encode(what)
}

// table is a table as kubectl prints one. The last column may be long and is often empty, so nothing stands in it for
// what is not there.
type table struct {
	namespaces bool
	head       []string
	rows       [][]string
}

func newTable(v view, head ...string) *table { return &table{namespaces: v.all, head: head} }

func (t *table) row(namespace string, cells ...string) {
	for i := range cells {
		// An error can have lines and tabs of its own, which would break the table.
		cells[i] = strings.Join(strings.Fields(cells[i]), " ")
		if i < len(cells)-1 {
			cells[i] = cmp.Or(cells[i], none)
		}
	}
	if t.namespaces {
		cells = append([]string{namespace}, cells...)
	}
	t.rows = append(t.rows, cells)
}

func (t *table) print(w io.Writer) error {
	out := tabwriter.NewWriter(w, 0, 8, 3, ' ', 0)
	head := t.head
	if t.namespaces {
		head = append([]string{"NAMESPACE"}, head...)
	}
	for _, cells := range append([][]string{head}, t.rows...) {
		fmt.Fprintln(out, strings.Join(cells, "\t"))
	}
	return out.Flush()
}

func age(since, now time.Time) string {
	if since.IsZero() {
		return "<unknown>"
	}
	return duration.HumanDuration(max(now.Sub(since), 0)) // the clocks of two computers can differ
}

func memory(bytes uint64) string {
	const mi, gi = 1 << 20, 1 << 30
	if bytes >= gi {
		return strings.TrimSuffix(strconv.FormatFloat(float64(bytes)/gi, 'f', 1, 64), ".0") + "Gi"
	}
	return strconv.FormatUint(bytes/mi, 10) + "Mi"
}
