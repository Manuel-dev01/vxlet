package guest

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
)

func portOf(t *testing.T, address string) uint32 {
	t.Helper()
	_, port, err := net.SplitHostPort(strings.TrimPrefix(strings.TrimPrefix(address, "https://"), "http://"))
	n, bad := strconv.ParseUint(port, 10, 16)
	if err != nil || bad != nil {
		t.Fatal(err, bad)
	}
	return uint32(n)
}

func probing(t *testing.T) *pod {
	p := newPod(t)
	p.kernel.address = "127.0.0.1"
	p.configure(configOf("web", sourceUID, "a", 1))
	return p
}

func TestProbeHTTP(t *testing.T) {
	handler := http.NewServeMux()
	handler.HandleFunc("/ok", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery != "deep=1" || r.Host != "app.example" || r.Header.Get("User-Agent") != "kube-probe/vxlet" || len(r.Header["X-Two"]) != 2 {
			http.Error(w, "not the probe that was asked for", 500)
		}
	})
	handler.HandleFunc("/bad", func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "still loading", http.StatusServiceUnavailable)
	})
	handler.HandleFunc("/away", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://elsewhere.invalid/", http.StatusFound)
	})
	handler.HandleFunc("/to-bad", func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, "/bad", http.StatusFound) })
	handler.HandleFunc("/slow", func(_ http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
		}
	})
	plain, secure := httptest.NewServer(handler), httptest.NewTLSServer(handler)
	defer plain.Close()
	defer secure.Close()
	p := probing(t)

	headers := []*agentv1.HTTPHeader{{Name: "host", Value: "app.example"}, {Name: "X-Two", Value: "1"}, {Name: "X-Two", Value: "2"}}
	for _, c := range []struct {
		path, scheme string
		server       *httptest.Server
		success      bool
		status       int32
		message      string
	}{
		{"/ok?deep=1", "HTTP", plain, true, 200, ""},
		{"ok?deep=1", "", plain, true, 200, ""},
		{"/ok?deep=1", "HTTPS", secure, true, 200, ""},
		{"/bad", "", plain, false, 503, "statuscode: 503: still loading"},
		{"/away", "", plain, true, 302, ""},
		{"/to-bad", "", plain, false, 503, "still loading"},
		{"/slow", "", plain, false, 0, "deadline"},
	} {
		got, err := p.Probe(t.Context(), &agentv1.ProbeRequest{TimeoutMs: 1000, Kind: &agentv1.ProbeRequest_Http{Http: &agentv1.HTTPGet{
			Scheme: c.scheme, Port: portOf(t, c.server.URL), Path: c.path, Headers: headers,
		}}})
		if err != nil || got.Success != c.success || got.Status != c.status || !strings.Contains(got.Message, c.message) {
			t.Errorf("%s %s: got %v, %v", c.scheme, c.path, got, err)
		}
	}
	if u, _ := url.Parse(plain.URL); u.Hostname() != "127.0.0.1" {
		t.Skip("the test server is not on 127.0.0.1")
	}
}

func TestProbeTCPAndGRPC(t *testing.T) {
	p := probing(t)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := portOf(t, listener.Addr().String())
	server, checks := grpc.NewServer(), health.NewServer()
	healthpb.RegisterHealthServer(server, checks)
	checks.SetServingStatus("down", healthpb.HealthCheckResponse_NOT_SERVING)
	go server.Serve(listener)

	ask := func(request *agentv1.ProbeRequest) *agentv1.ProbeResult {
		t.Helper()
		got, err := p.Probe(t.Context(), request)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	tcp := &agentv1.ProbeRequest{TimeoutMs: 2000, Kind: &agentv1.ProbeRequest_Tcp{Tcp: &agentv1.TCPSocket{Port: port}}}
	rpc := func(service string) *agentv1.ProbeRequest {
		return &agentv1.ProbeRequest{TimeoutMs: 2000, Kind: &agentv1.ProbeRequest_Grpc{Grpc: &agentv1.GRPC{Port: port, Service: service}}}
	}
	if got := ask(tcp); !got.Success {
		t.Errorf("tcp: %v", got)
	}
	if got := ask(rpc("")); !got.Success {
		t.Errorf("grpc: %v", got)
	}
	if got := ask(rpc("down")); got.Success || !strings.Contains(got.Message, "NOT_SERVING") {
		t.Errorf("grpc of a service that is down: %v", got)
	}
	server.Stop()
	if got := ask(tcp); got.Success || got.Message == "" {
		t.Errorf("tcp to a closed port: %v", got)
	}
	_, err = p.Probe(t.Context(), &agentv1.ProbeRequest{})
	wantCode(t, err, codes.InvalidArgument)
}

// An answer whose body never comes whole is a failure, as with the kubelet.
func TestProbeBodyThatHangs(t *testing.T) {
	stop := make(chan bool)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		<-stop
	}))
	defer server.Close()
	defer close(stop)
	at := netip.MustParseAddrPort(server.Listener.Addr().String())
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	got := probeHTTP(ctx, &agentv1.HTTPGet{Port: uint32(at.Port())}, at.Addr().String())
	if got.Success || got.Status != 200 || got.Message == "" {
		t.Errorf("got %v", got)
	}
}
