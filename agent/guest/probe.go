package guest

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
)

// Probe runs a probe as the kubelet would, from inside the pod. A probe that fails is an answer and
// not an error. The errors are for a request that is no probe.
func (s *Server) Probe(ctx context.Context, request *agentv1.ProbeRequest) (*agentv1.ProbeResult, error) {
	if request.GetKind() == nil {
		return nil, status.Error(codes.InvalidArgument, "the probe is of no kind")
	}
	s.mu.Lock()
	why := s.notReady()
	s.mu.Unlock()
	if why != "" {
		return &agentv1.ProbeResult{Message: why}, nil
	}

	// The kubelet probes the pod's address, so an app that listens on loopback alone fails here too.
	host := "127.0.0.1"
	if address, err := s.system.Address(); err == nil {
		host = address.String()
	}
	timeout := time.Duration(request.GetTimeoutMs()) * time.Millisecond
	if timeout <= 0 {
		timeout = time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	began := time.Now()
	result := &agentv1.ProbeResult{}
	switch kind := request.GetKind().(type) {
	case *agentv1.ProbeRequest_Http:
		result = probeHTTP(ctx, kind.Http, host)
	case *agentv1.ProbeRequest_Tcp:
		result = probeTCP(ctx, kind.Tcp, host)
	case *agentv1.ProbeRequest_Grpc:
		result = probeGRPC(ctx, kind.Grpc, host)
	}
	result.TookUs = uint32(time.Since(began).Microseconds())
	return result, nil
}

func failed(format string, args ...any) *agentv1.ProbeResult {
	return &agentv1.ProbeResult{Message: fmt.Sprintf(format, args...)}
}

func join(host, fallback string, port uint32) string {
	if host == "" {
		host = fallback
	}
	return net.JoinHostPort(host, strconv.FormatUint(uint64(port), 10))
}

func probeHTTP(ctx context.Context, probe *agentv1.HTTPGet, host string) *agentv1.ProbeResult {
	// The path may have a query in it.
	target, err := url.Parse("/" + strings.TrimPrefix(probe.GetPath(), "/"))
	if err != nil {
		return failed("the path cannot be read: %v", err)
	}
	target.Scheme = "http"
	if strings.EqualFold(probe.GetScheme(), "https") {
		target.Scheme = "https"
	}
	target.Host = join(probe.GetHost(), host, probe.GetPort())
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
	if err != nil {
		return failed("%v", err)
	}
	for _, header := range probe.GetHeaders() {
		if strings.EqualFold(header.GetName(), "Host") {
			request.Host = header.GetValue()
			continue
		}
		request.Header.Add(header.GetName(), header.GetValue())
	}
	for name, value := range map[string]string{"User-Agent": "kube-probe/vxlet", "Accept": "*/*"} {
		if _, given := request.Header[name]; !given {
			request.Header.Set(name, value)
		}
	}

	// A connection of its own each time, straight to the pod, and any certificate: as the kubelet does.
	transport := &http.Transport{
		DisableKeepAlives:  true,
		DisableCompression: true,
		TLSClientConfig:    &tls.Config{InsecureSkipVerify: true},
	}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, CheckRedirect: func(next *http.Request, via []*http.Request) error {
		if next.URL.Hostname() != via[0].URL.Hostname() {
			return http.ErrUseLastResponse // the pod has answered, and another host is not the pod
		}
		if len(via) >= 10 {
			return errors.New("stopped after 10 redirects")
		}
		return nil
	}}
	response, err := client.Do(request)
	if err != nil {
		return failed("%v", err)
	}
	defer response.Body.Close()
	// The kubelet reads as much, and fails a probe whose answer does not come whole.
	body, err := io.ReadAll(io.LimitReader(response.Body, 10<<10))
	result := &agentv1.ProbeResult{Status: int32(response.StatusCode)}
	if err != nil {
		result.Message = err.Error()
		return result
	}
	body = body[:min(len(body), 1024)]
	if response.StatusCode >= 200 && response.StatusCode < 400 {
		result.Success = true
		return result
	}
	result.Message = fmt.Sprintf("HTTP probe failed with statuscode: %d", response.StatusCode)
	if text := strings.TrimSpace(strings.ToValidUTF8(string(body), "?")); text != "" {
		result.Message += ": " + text
	}
	return result
}

func probeTCP(ctx context.Context, probe *agentv1.TCPSocket, host string) *agentv1.ProbeResult {
	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "tcp", join(probe.GetHost(), host, probe.GetPort()))
	if err != nil {
		return failed("%v", err)
	}
	conn.Close()
	return &agentv1.ProbeResult{Success: true}
}

func probeGRPC(ctx context.Context, probe *agentv1.GRPC, host string) *agentv1.ProbeResult {
	conn, err := grpc.NewClient("passthrough:///"+join("", host, probe.GetPort()),
		grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithUserAgent("kube-probe/vxlet"), grpc.WithNoProxy())
	if err != nil {
		return failed("%v", err)
	}
	defer conn.Close()
	answer, err := healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{Service: probe.GetService()})
	switch {
	case status.Code(err) == codes.Unimplemented:
		return failed("the server does not have the gRPC health service (grpc.health.v1.Health)")
	case err != nil:
		return failed("the gRPC health check failed: %v", err)
	case answer.GetStatus() != healthpb.HealthCheckResponse_SERVING:
		return failed("the gRPC service %q is %s", probe.GetService(), answer.GetStatus())
	}
	return &agentv1.ProbeResult{Success: true}
}
