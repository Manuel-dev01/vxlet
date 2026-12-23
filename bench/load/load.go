// Package load is what the load generator tells the bench.
package load

import "time"

// MostFailures is how many failures are told one by one.
const MostFailures = 100

// Report is of all requests that were sent.
type Report struct {
	Sent     int       `json:"sent"`
	Failed   int       `json:"failed"` // no answer in time, or one that says so
	Seconds  float64   `json:"seconds"`
	MedianMS float64   `json:"median_ms"`
	WorstMS  float64   `json:"worst_ms"`
	Failures []Failure `json:"failures,omitempty"`
}

// Failure is a request that failed.
type Failure struct {
	At     time.Time `json:"at"`
	TookMS float64   `json:"took_ms"`
	Why    string    `json:"why"`
}
