// Package figures turns samples into the figures vxlet publishes. The rules are
// those of docs.virtax.dev/internals/performance, so the two can be compared:
//
//   - percentiles interpolate linearly between the two nearest samples;
//   - below 100 samples a figure is its median and its slowest, and p50, p90 and
//     p99 are given only at 100 or more;
//   - a sample more than three times the median is left out and counted;
//   - the slowest is of all samples, those left out included.
//
// bench/s2/figures.ts follows the same rules. testdata/vectors.json tests both.
package figures

import (
	"errors"
	"math"
	"slices"
)

const (
	// ManySamples is how many samples a figure needs before it shows percentiles.
	ManySamples = 100
	// OutlierTimes is how many times the median a sample may be before it is left out.
	OutlierTimes = 3
)

var (
	// ErrNoSamples is returned for an empty set: it has no median, and 0 would read as a result.
	ErrNoSamples = errors.New("figures: no samples")
	// ErrNotFinite is returned when a sample is NaN or infinite.
	ErrNotFinite = errors.New("figures: a sample is not a finite number")
	// ErrShare is returned for a percentile outside 0 to 1.
	ErrShare = errors.New("figures: a percentile is asked for as a share from 0 to 1")
)

// Percentiles are the figures of a set of 100 samples or more.
type Percentiles struct {
	P50 float64 `json:"p50"`
	P90 float64 `json:"p90"`
	P99 float64 `json:"p99"`
}

// Summary is one figure.
type Summary struct {
	// N counts every sample, those left out included.
	N int `json:"n"`
	// Median is of the samples that were kept.
	Median float64 `json:"median"`
	// Slowest is the largest of all samples, those left out included.
	Slowest float64 `json:"slowest"`
	// Percentiles are of the samples that were kept. Nil below 100 samples.
	Percentiles *Percentiles `json:"percentiles,omitempty"`
	// Outliers are the samples left out, smallest first, so a table can name each.
	Outliers []float64 `json:"outliers"`
}

// Percentile returns the value below which the share p (0 to 1) of the samples
// lies, by linear interpolation: with the samples sorted, it reads position
// p*(n-1). It leaves the samples as they are.
func Percentile(samples []float64, p float64) (float64, error) {
	sorted, err := sortedCopy(samples)
	if err != nil {
		return 0, err
	}
	if !(p >= 0 && p <= 1) { // Written so that NaN fails too.
		return 0, ErrShare
	}
	return at(sorted, p), nil
}

// Summarize applies the package's rules to one set of samples.
func Summarize(samples []float64) (Summary, error) {
	sorted, err := sortedCopy(samples)
	if err != nil {
		return Summary{}, err
	}
	kept := sorted
	// Three times a median of zero or less is no upper bound, so nothing is left
	// out then. Only a difference, such as memory lost in noise, can get there.
	if limit := OutlierTimes * at(sorted, 0.5); limit > 0 {
		first, _ := slices.BinarySearchFunc(sorted, limit, func(x, limit float64) int {
			if x > limit {
				return 1
			}
			return -1
		})
		kept = sorted[:first]
	}
	s := Summary{
		N:        len(sorted),
		Median:   at(kept, 0.5),
		Slowest:  sorted[len(sorted)-1],
		Outliers: slices.Clone(sorted[len(kept):]),
	}
	if s.N >= ManySamples {
		s.Percentiles = &Percentiles{P50: s.Median, P90: at(kept, 0.9), P99: at(kept, 0.99)}
	}
	return s, nil
}

func sortedCopy(samples []float64) ([]float64, error) {
	if len(samples) == 0 {
		return nil, ErrNoSamples
	}
	for _, x := range samples {
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return nil, ErrNotFinite
		}
	}
	sorted := slices.Clone(samples)
	slices.Sort(sorted)
	return sorted, nil
}

// at reads a sorted set that is not empty.
func at(sorted []float64, p float64) float64 {
	pos := p * float64(len(sorted)-1)
	low := math.Floor(pos)
	below := sorted[int(low)]
	above := sorted[int(math.Ceil(pos))]
	return below + (pos-low)*(above-below)
}
