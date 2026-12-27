package metrics_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	corev1listers "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/internal/metrics"
	"github.com/Manuel-dev01/vxlet/internal/metrics/metricstest"
	"github.com/Manuel-dev01/vxlet/internal/report"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

// check compares the metrics with what is wanted of some of them.
func check(t *testing.T, m *metrics.Metrics, want metricstest.Values) {
	t.Helper()
	got := metricstest.Read(t, m)
	for _, name := range slices.Sorted(maps.Keys(want)) {
		if value, there := got[name]; !there || value != want[name] {
			t.Errorf("%s is %v (there: %v), want %v", name, value, there, want[name])
		}
	}
}

// The calls of a client made as in production, with the outcomes that their callers got.
func TestVirtaxCalls(t *testing.T) {
	m, control := metrics.New("v1"), fakecontrol.New(t)
	api, err := client.Connect(client.Config{Endpoint: control.Endpoint(), Observe: m.Call})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = api.Close() }()
	ctx := t.Context()

	control.FailNext("Machine.List", fakecontrol.NoLeader(), 1)
	if _, err := api.Machine.List(ctx, &machinepb.ListRequest{}); err != nil {
		t.Fatal(err)
	}
	_, _ = api.Machine.Get(ctx, &machinepb.GetRequest{Machine: "none"})
	control.Override("Machine.Get", func(context.Context, proto.Message) (proto.Message, error) {
		return nil, status.Error(codes.Internal, "the password hunter2 is wrong")
	})
	_, _ = api.Machine.Get(ctx, &machinepb.GetRequest{Machine: "none"})
	control.Override("Machine.Get", func(context.Context, proto.Message) (proto.Message, error) {
		return nil, status.Error(codes.Unimplemented, "unknown method Get")
	})
	_, _ = api.Machine.Get(ctx, &machinepb.GetRequest{Machine: "none"})
	check(t, m, metricstest.Values{
		`vxlet_virtax_call_seconds_count{outcome="ok",rpc="Machine.List"}`:             1, // that it was repeated shows in its time
		`vxlet_virtax_call_seconds_count{outcome="no-such-machine",rpc="Machine.Get"}`: 1,
		`vxlet_virtax_call_seconds_count{outcome="other",rpc="Machine.Get"}`:           1,
		`vxlet_virtax_call_seconds_count{outcome="not-in-api",rpc="Machine.Get"}`:      1,
	})
	if sum := metricstest.Read(t, m)[`vxlet_virtax_call_seconds_sum{outcome="ok",rpc="Machine.List"}`]; sum < .05 {
		t.Errorf("a call that was tried again took %v s", sum)
	}
}

func TestAgentCalls(t *testing.T) {
	m := metrics.New("v1")
	const apply, stats = agentv1.Agent_ApplyServices_FullMethodName, agentv1.Agent_Stats_FullMethodName
	failure := &client.Failure{Code: client.CodeTimedOut, Message: "slow"}
	for _, call := range []client.Call{
		{Method: apply, Took: 2 * time.Second},
		{Method: apply, Took: 5 * time.Second, Err: failure}, // no push
		{Method: stats},
		{Method: stats, Err: failure},
		{Method: stats, Err: errors.New("anything")},
		{Method: stats, Err: &client.Failure{Code: client.CodeCancelled}}, // no error of the agent's
		{Method: stats, Err: context.Canceled},
	} {
		call.Guest = agentv1.ServiceName
		m.Call(call)
	}
	check(t, m, metricstest.Values{
		"vxlet_service_table_push_seconds_count":             1,
		"vxlet_service_table_push_seconds_sum":               2,
		`vxlet_agent_call_errors_total{rpc="ApplyServices"}`: 1,
		`vxlet_agent_call_errors_total{rpc="Stats"}`:         2,
	})
	for name := range metricstest.Read(t, m) {
		if strings.HasPrefix(name, "vxlet_virtax_call") {
			t.Errorf("%s: the connection tells of these calls itself", name)
		}
	}
}

func TestCounts(t *testing.T) {
	m := metrics.New("v1.2")
	check(t, m, metricstest.Values{ // before anything happened
		`vxlet_build_info{version="v1.2"}`:                    1,
		`vxlet_pod_create_seconds_count{mode="fork"}`:         0,
		`vxlet_forkscale_points{state="pinned"}`:              0,
		`vxlet_forkscale_forks_total{outcome="failed"}`:       0,
		`vxlet_forkscale_forks_total{outcome="no-point"}`:     0,
		`vxlet_forkscale_prime_seconds_count{outcome="late"}`: 0,
		`vxlet_gc_removed_total{kind="store"}`:                0,
	})
	m.PodReady(true, 125*time.Millisecond)
	m.PodReady(true, 375*time.Millisecond)
	m.PodReady(false, 4*time.Second)
	m.Captured(3 * time.Second)
	m.Forked(metrics.ForkOK)
	m.Forked(metrics.ForkUnavailable)
	m.Primed(metrics.PrimeOK, 3*time.Second)
	m.Primed(metrics.PrimeSkipped, 30*time.Second)
	m.Removed(metrics.KindPod)
	m.Points([]report.Point{{State: "ready"}, {State: "pinned"}, {State: "pinned"}, {State: "invalid"}})
	m.Points([]report.Point{{State: "pinned"}, {State: "capturing"}})
	check(t, m, metricstest.Values{
		`vxlet_pod_create_seconds_count{mode="fork"}`:            2,
		`vxlet_pod_create_seconds_sum{mode="fork"}`:              .5,
		`vxlet_pod_create_seconds_count{mode="cold"}`:            1,
		"vxlet_forkscale_capture_seconds_sum":                    3,
		`vxlet_forkscale_forks_total{outcome="ok"}`:              1,
		`vxlet_forkscale_forks_total{outcome="failed"}`:          0,
		`vxlet_forkscale_forks_total{outcome="unavailable"}`:     1,
		`vxlet_forkscale_prime_seconds_sum{outcome="ok"}`:        3,
		`vxlet_forkscale_prime_seconds_count{outcome="skipped"}`: 1,
		`vxlet_gc_removed_total{kind="pod"}`:                     1,
		`vxlet_forkscale_points{state="capturing"}`:              1,
		`vxlet_forkscale_points{state="ready"}`:                  0,
		`vxlet_forkscale_points{state="pinned"}`:                 1,
		`vxlet_forkscale_points{state="invalid"}`:                0,
	})
}

// The time of the Lease is there only with a Lease.
func TestLeads(t *testing.T) {
	const at = "vxlet_leader_renewed_timestamp_seconds"
	m := metrics.New("v1")
	check(t, m, metricstest.Values{"vxlet_leader": 0})
	m.Leads(time.Time{})
	check(t, m, metricstest.Values{"vxlet_leader": 1})
	if _, there := metricstest.Read(t, m)[at]; there {
		t.Error("a Lease is told of, and there is none")
	}
	m.Leads(time.UnixMilli(1766534400500))
	check(t, m, metricstest.Values{"vxlet_leader": 1, at: 1766534400.5})
}

func TestNode(t *testing.T) {
	m := metrics.New("v1")
	if _, there := metricstest.Read(t, m)["vxlet_service_table_version"]; there {
		t.Error("a version before anybody said where the table is")
	}
	pods := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
	var table *agentv1.ServiceTable
	m.Watch(corev1listers.NewPodLister(pods), func() *agentv1.ServiceTable { return table })
	check(t, m, metricstest.Values{"vxlet_service_table_version": 0, `vxlet_pods{phase="Running"}`: 0})

	for i, phase := range []corev1.PodPhase{"", corev1.PodPending, corev1.PodRunning, corev1.PodFailed, "hunter2"} {
		_ = pods.Add(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprint("p", i)}, Status: corev1.PodStatus{Phase: phase}})
	}
	table = &agentv1.ServiceTable{Version: 1766534400123}
	check(t, m, metricstest.Values{
		"vxlet_service_table_version":   1766534400123,
		`vxlet_pods{phase="Pending"}`:   2,
		`vxlet_pods{phase="Running"}`:   1,
		`vxlet_pods{phase="Succeeded"}`: 0,
		`vxlet_pods{phase="Failed"}`:    1,
		`vxlet_pods{phase="Unknown"}`:   1,
	})
}

// However many errors, names and states there are, the series stay few, and nothing that an error said is in them.
func TestLabelsAreBounded(t *testing.T) {
	m := metrics.New("v1")
	pods := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
	m.Watch(corev1listers.NewPodLister(pods), func() *agentv1.ServiceTable { return nil })
	fill := func(i int) {
		secret := fmt.Sprint("hunter2-", i)
		for _, err := range []error{
			errors.New(secret), status.Error(codes.Internal, secret), status.Error(codes.Unavailable, secret),
			client.FromError(status.Error(codes.NotFound, secret)), &client.Failure{Code: secret, Message: secret},
			fmt.Errorf("%s: %w", secret, &client.Failure{Code: "no-room"}),
		} {
			m.Call(client.Call{Method: machinepb.Machine_Get_FullMethodName, Err: err})
			m.Call(client.Call{Method: agentv1.Agent_Status_FullMethodName, Guest: agentv1.ServiceName, Err: err})
		}
		m.Points([]report.Point{{ID: secret, Name: secret, State: secret, Why: secret}})
		_ = pods.Add(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: secret}, Status: corev1.PodStatus{Phase: corev1.PodPhase(secret)}})
	}
	fill(0)
	few := len(metricstest.Read(t, m))
	for i := range 100 {
		fill(i)
	}
	if many := len(metricstest.Read(t, m)); many != few {
		t.Errorf("%d series, and %d after more errors", few, many)
	}
	answer := httptest.NewRecorder()
	m.Handler().ServeHTTP(answer, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if strings.Contains(answer.Body.String(), "hunter2") {
		t.Errorf("a secret is told:\n%s", answer.Body)
	}
}

// Two controllers in one process, as in tests, do not count for each other.
func TestRegistriesAreApart(t *testing.T) {
	one, other := metrics.New("v1"), metrics.New("v1")
	one.Forked(metrics.ForkOK)
	check(t, other, metricstest.Values{`vxlet_forkscale_forks_total{outcome="ok"}`: 0})
}

func TestNone(t *testing.T) {
	var m *metrics.Metrics
	m.Call(client.Call{})
	m.Leads(time.Now())
	m.PodReady(true, time.Second)
	m.Points(nil)
	m.Captured(time.Second)
	m.Forked(metrics.ForkOK)
	m.Removed(metrics.KindPod)
	m.Watch(nil, nil)
	answer := httptest.NewRecorder()
	if m.Handler().ServeHTTP(answer, httptest.NewRequest(http.MethodGet, "/metrics", nil)); answer.Code != http.StatusNotFound {
		t.Errorf("without metrics /metrics gives %d", answer.Code)
	}
}
