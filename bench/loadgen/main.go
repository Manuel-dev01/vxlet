// Command loadgen sends requests at a steady rate, whatever becomes of those before, until its input ends. Then it
// writes a report as one line of JSON. The bench copies it into a pod, so that the requests go where those of pods go.
//
//	loadgen -url http://web/ -rate 200 < <(sleep 10)
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/Manuel-dev01/vxlet/bench/load"
)

func main() {
	if err := run(os.Args[1:], os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "loadgen:", err)
		os.Exit(1)
	}
}

func run(args []string, stdin io.Reader, stdout io.Writer) error {
	flags := flag.NewFlagSet("loadgen", flag.ContinueOnError)
	url := flags.String("url", "", "where to")
	rate := flags.Float64("rate", 200, "requests a second")
	body := flags.String("body", "", "JSON to post; without it the requests are GETs")
	timeout := flags.Duration("timeout", 5*time.Second, "after which a request has failed")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *url == "" || *rate <= 0 {
		return errors.New("-url and a -rate above 0 are needed")
	}
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	go func() {
		_, _ = io.Copy(io.Discard, stdin)
		stop()
	}()
	return json.NewEncoder(stdout).Encode(send(ctx, *url, *body, *rate, *timeout))
}

// send makes every second request on a connection of its own, and the others on kept ones: a move of the server must
// break neither.
func send(ctx context.Context, url, body string, rate float64, timeout time.Duration) load.Report {
	kept := http.DefaultTransport.(*http.Transport).Clone()
	kept.Proxy, kept.MaxIdleConnsPerHost = nil, 256
	fresh := kept.Clone()
	fresh.DisableKeepAlives = true
	clients := []*http.Client{{Transport: kept, Timeout: timeout}, {Transport: fresh, Timeout: timeout}}

	var (
		mu     sync.Mutex
		report load.Report
		took   []float64
		all    sync.WaitGroup
	)
	began := time.Now()
	for n := 0; ; n++ {
		at := time.NewTimer(time.Until(began.Add(time.Duration(float64(n) / rate * float64(time.Second)))))
		select {
		case <-ctx.Done():
		case <-at.C:
		}
		if at.Stop(); ctx.Err() != nil {
			break
		}
		all.Go(func() {
			sent := time.Now()
			err := one(clients[n%2], url, body)
			span := time.Since(sent)
			mu.Lock()
			defer mu.Unlock()
			report.Sent++
			took = append(took, float64(span.Microseconds())/1000)
			if err != nil {
				report.Failed++
				if len(report.Failures) < load.MostFailures {
					report.Failures = append(report.Failures, load.Failure{At: sent, TookMS: float64(span.Microseconds()) / 1000, Why: err.Error()})
				}
			}
		})
	}
	all.Wait()
	report.Seconds = time.Since(began).Seconds()
	if slices.Sort(took); len(took) > 0 {
		report.MedianMS, report.WorstMS = took[len(took)/2], took[len(took)-1]
	}
	return report
}

func one(client *http.Client, url, body string) error {
	method, content := http.MethodGet, io.Reader(nil)
	if body != "" {
		method, content = http.MethodPost, strings.NewReader(body)
	}
	request, err := http.NewRequest(method, url, content)
	if err != nil {
		return err
	}
	if body != "" {
		request.Header.Set("Content-Type", "application/json")
	}
	answer, err := client.Do(request)
	if err != nil {
		return err
	}
	defer answer.Body.Close()
	if _, err := io.Copy(io.Discard, answer.Body); err != nil {
		return err
	}
	if answer.StatusCode >= 400 {
		return errors.New(answer.Status)
	}
	return nil
}
