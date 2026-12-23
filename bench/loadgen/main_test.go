package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/Manuel-dev01/vxlet/bench/load"
)

func TestLoad(t *testing.T) {
	var mu sync.Mutex
	asked, connections := 0, map[string]bool{}
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		text, _ := io.ReadAll(r.Body)
		mu.Lock()
		asked++
		n := asked
		mu.Unlock()
		if r.Method != http.MethodPost || string(text) != `{"a":1}` {
			t.Errorf("%s %q", r.Method, text)
		}
		if n%10 == 0 {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	server.Config.ConnState = func(c net.Conn, _ http.ConnState) {
		mu.Lock()
		connections[c.RemoteAddr().String()] = true
		mu.Unlock()
	}
	server.Start()
	defer server.Close()

	input, stop := io.Pipe()
	time.AfterFunc(time.Second, func() { _ = stop.Close() })
	var out bytes.Buffer
	if err := run([]string{"-url", server.URL, "-rate", "100", "-body", `{"a":1}`}, input, &out); err != nil {
		t.Fatal(err)
	}
	var is load.Report
	if err := json.Unmarshal(out.Bytes(), &is); err != nil {
		t.Fatal(err)
	}
	if is.Sent != asked || is.Sent < 80 || is.Sent > 102 || is.Failed != asked/10 || len(is.Failures) != is.Failed || is.Failures[0].Why != "503 Service Unavailable" {
		t.Errorf("%d were asked, and it says %+v", asked, is)
	}
	if half := asked / 2; len(connections) < half || len(connections) > half+20 {
		t.Errorf("%d requests came on %d connections", asked, len(connections))
	}
	if is.MedianMS <= 0 || is.WorstMS < is.MedianMS || is.Seconds < 0.9 {
		t.Errorf("times %+v", is)
	}
}

// A server that does not answer is counted, and holds up no other request.
func TestNoAnswer(t *testing.T) {
	hold := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-hold }))
	defer server.Close()
	defer close(hold)
	input, stop := io.Pipe()
	time.AfterFunc(300*time.Millisecond, func() { _ = stop.Close() })
	var out bytes.Buffer
	if err := run([]string{"-url", server.URL, "-rate", "50", "-timeout", "200ms"}, input, &out); err != nil {
		t.Fatal(err)
	}
	var is load.Report
	if err := json.Unmarshal(out.Bytes(), &is); err != nil || is.Sent < 10 || is.Failed != is.Sent {
		t.Errorf("it says %+v, %v", is, err)
	}
	for _, args := range [][]string{{}, {"-url", "http://x", "-rate", "0"}} {
		if run(args, bytes.NewReader(nil), io.Discard) == nil {
			t.Errorf("%q was taken", args)
		}
	}
}
