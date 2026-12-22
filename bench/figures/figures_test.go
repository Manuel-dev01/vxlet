package figures

import (
	"encoding/json"
	"errors"
	"math"
	"os"
	"slices"
	"testing"
)

// The vectors were worked out by hand; bench/s2/figures.test.ts reads the same file.
type vectors struct {
	Percentile []struct {
		Name    string    `json:"name"`
		Samples []float64 `json:"samples"`
		P       float64   `json:"p"`
		Want    *float64  `json:"want"` // Null means it must be refused.
	} `json:"percentile"`
	Summarize []struct {
		Name    string    `json:"name"`
		Samples []float64 `json:"samples"`
		Want    *Summary  `json:"want"`
	} `json:"summarize"`
}

func load(t *testing.T) vectors {
	t.Helper()
	raw, err := os.ReadFile("testdata/vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	var v vectors
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatal(err)
	}
	if len(v.Percentile) == 0 || len(v.Summarize) == 0 {
		t.Fatal("testdata/vectors.json holds no cases")
	}
	return v
}

func near(a, b float64) bool { return math.Abs(a-b) < 1e-9 }

func TestPercentile(t *testing.T) {
	for _, c := range load(t).Percentile {
		t.Run(c.Name, func(t *testing.T) {
			before := slices.Clone(c.Samples)
			got, err := Percentile(c.Samples, c.P)
			if c.Want == nil {
				if err == nil {
					t.Fatalf("got %v, want it refused", got)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !near(got, *c.Want) {
				t.Errorf("got %v, want %v", got, *c.Want)
			}
			if !slices.Equal(before, c.Samples) {
				t.Error("the caller's samples were reordered")
			}
		})
	}
}

func TestSummarize(t *testing.T) {
	for _, c := range load(t).Summarize {
		t.Run(c.Name, func(t *testing.T) {
			got, err := Summarize(c.Samples)
			if c.Want == nil {
				if err == nil {
					t.Fatalf("got %+v, want it refused", got)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			want := *c.Want
			if got.N != want.N || !near(got.Median, want.Median) || !near(got.Slowest, want.Slowest) {
				t.Errorf("got %+v, want %+v", got, want)
			}
			if !slices.Equal(got.Outliers, want.Outliers) {
				t.Errorf("left out %v, want %v", got.Outliers, want.Outliers)
			}
			g, w := got.Percentiles, want.Percentiles
			switch {
			case (g == nil) != (w == nil):
				t.Errorf("percentiles %+v, want %+v", g, w)
			case g != nil && !(near(g.P50, w.P50) && near(g.P90, w.P90) && near(g.P99, w.P99)):
				t.Errorf("percentiles %+v, want %+v", *g, *w)
			}
		})
	}
}

// JSON cannot carry these, so they are not in the shared vectors.
func TestNotFinite(t *testing.T) {
	for _, bad := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		if _, err := Summarize([]float64{1, bad}); !errors.Is(err, ErrNotFinite) {
			t.Errorf("Summarize with %v: got %v, want ErrNotFinite", bad, err)
		}
		if _, err := Percentile([]float64{1, bad}, 0.5); !errors.Is(err, ErrNotFinite) {
			t.Errorf("Percentile with %v: got %v, want ErrNotFinite", bad, err)
		}
	}
	if _, err := Percentile([]float64{1}, math.NaN()); !errors.Is(err, ErrShare) {
		t.Errorf("Percentile at NaN: got %v, want ErrShare", err)
	}
}
