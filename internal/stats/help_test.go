package stats

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	"github.com/virtual-kubelet/virtual-kubelet/node/api"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	networkpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/network"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

const mib = 1 << 20

// guest is the agent of one machine. It uses the processor at a steady rate, and a fork of it goes on from
// what it had counted at the capture.
type guest struct {
	agentv1.UnimplementedAgentServer
	of *cluster

	mu      sync.Mutex
	counted time.Duration // of processor time, up to since
	since   time.Time
	cores   float64
	behind  time.Duration // how late its clock is
	silent  bool
	said    *agentv1.PodStats // what else it says
}

func (g *guest) use(cores float64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.counted, g.since, g.cores = g.usage(), time.Now(), cores
}

func (g *guest) usage() time.Duration {
	return g.counted + time.Duration(float64(time.Since(g.since))*g.cores)
}

// restart is a machine that stops and starts again: its counter begins anew.
func (g *guest) restart() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.counted, g.since = 0, time.Now()
}

func (g *guest) set(change func(*guest)) {
	g.mu.Lock()
	defer g.mu.Unlock()
	change(g)
}

func (g *guest) Stats(ctx context.Context, _ *agentv1.StatsRequest) (*agentv1.PodStats, error) {
	g.of.enter()
	defer g.of.leave()
	g.mu.Lock()
	silent := g.silent
	g.mu.Unlock()
	if silent {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if d := g.of.takes; d > 0 {
		time.Sleep(d)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	stats := proto.CloneOf(g.said)
	stats.TimeUnixNano = time.Now().Add(-g.behind).UnixNano()
	stats.CpuUsageCoreNanoseconds = uint64(g.usage())
	return stats, nil
}

func (g *guest) Register(to grpc.ServiceRegistrar) { agentv1.RegisterAgentServer(to, g) }

func (g *guest) Memory() any {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.usage()
}

// cluster is a fake cluster whose machines run guests.
type cluster struct {
	t       *testing.T
	control *fakecontrol.Control
	api     *client.Client
	disk    string
	net     string
	takes   time.Duration // each answer of an agent; set before the first

	mu     sync.Mutex
	guests map[string]*guest
	pods   []Pod
	asked  int // calls of Stats so far
	now    int // under way
	most   int
}

func newCluster(t *testing.T) *cluster {
	t.Helper()
	c := &cluster{t: t, guests: map[string]*guest{}}
	c.control = fakecontrol.New(t, fakecontrol.PointsReadyAtOnce(), fakecontrol.GuestService(agentv1.ServiceName,
		func(host fakecontrol.Host, memory any) fakecontrol.Guest {
			g := &guest{of: c, since: time.Now(), said: &agentv1.PodStats{MemoryWorkingSetBytes: 100 * mib}}
			if memory != nil {
				g.counted = memory.(time.Duration)
			}
			c.mu.Lock()
			defer c.mu.Unlock()
			c.guests[host.Machine()] = g
			return g
		}))
	c.control.CapacityMemory(1<<40, 2)
	c.control.MemoryInUse(3 << 30)
	c.api = c.control.Dial()
	disk, err := c.api.Disk.FromImage(t.Context(), &diskpb.FromImageRequest{Image: "docker.io/library/nginx:1"})
	if err != nil {
		t.Fatal(err)
	}
	c.disk = disk.Id
	net, err := c.api.Network.Create(t.Context(), &networkpb.CreateRequest{})
	if err != nil {
		t.Fatal(err)
	}
	c.net = net.Id
	return c
}

func (c *cluster) enter() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.asked++
	c.now++
	c.most = max(c.most, c.now)
}

func (c *cluster) leave() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now--
}

func (c *cluster) calls() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.asked
}

// copyOf gives a machine its own boot disk.
func (c *cluster) copyOf(disk string) string {
	c.t.Helper()
	made, err := c.api.Disk.Copy(c.t.Context(), &diskpb.CopyRequest{Disk: disk})
	if err != nil {
		c.t.Fatal(err)
	}
	return made.Id
}

// run starts the machine of a pod, and lists the pod.
func (c *cluster) run(name string, start *modelpb.Start) *guest {
	c.t.Helper()
	placed, err := c.api.Machine.Create(c.t.Context(), &machinepb.CreateRequest{
		Start:   start,
		Devices: []*modelpb.Device{{Kind: &modelpb.Device_Net{Net: &modelpb.NetDevice{Name: "eth0", Network: c.net}}}},
	})
	if err != nil {
		c.t.Fatal(err)
	}
	c.control.Idle()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pods = append(c.pods, Pod{
		Namespace: "shop", Name: name, UID: "uid-" + name, Container: "main", Machine: placed.Id,
		StartedAt: time.Now(), Forked: start.GetPoint() != nil,
	})
	return c.guests[placed.Id]
}

func (c *cluster) cold(name string) *guest {
	c.t.Helper()
	return c.run(name, &modelpb.Start{From: &modelpb.Start_Oci{Oci: &modelpb.FromOci{
		Disk: c.copyOf(c.disk), Size: &modelpb.Size{Cpus: 1, Memory: 128 * mib},
		Inside: &modelpb.Inside{Services: []*modelpb.UsesService{{Service: agentv1.ServiceName}}},
	}}})
}

func (c *cluster) fork(name, of string) *guest {
	c.t.Helper()
	point, err := c.api.Machine.Capture(c.t.Context(), &machinepb.CaptureRequest{Machine: c.pod(of).Machine})
	if err != nil {
		c.t.Fatal(err)
	}
	c.control.Idle()
	return c.run(name, &modelpb.Start{From: &modelpb.Start_Point{Point: &modelpb.FromPoint{
		Point: point.Id, Disk: c.copyOf(point.Disks[0].Disk),
	}}})
}

func (c *cluster) list() []Pod {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]Pod(nil), c.pods...)
}

func (c *cluster) pod(name string) Pod {
	c.t.Helper()
	for _, pod := range c.list() {
		if pod.Name == name {
			return pod
		}
	}
	c.t.Fatalf("there is no pod %s", name)
	return Pod{}
}

// gone takes a pod off the list.
func (c *cluster) gone(name string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	kept := c.pods[:0]
	for _, pod := range c.pods {
		if pod.Name != name {
			kept = append(kept, pod)
		}
	}
	c.pods = kept
}

func (c *cluster) source() *Source {
	return New(Config{
		Virtax: c.api, Node: "virtax-amd64", Architecture: modelpb.Architecture_ARCHITECTURE_X86_64, Pods: c.list,
	})
}

// scrape asks a Source over HTTP, through the handler that virtual-kubelet serves it with.
func scrape(t *testing.T, s *Source, path string) string {
	t.Helper()
	handler := api.PodHandler(api.PodHandlerConfig{
		GetStatsSummary: s.GetStatsSummary, GetMetricsResource: s.GetMetricsResource,
	}, false)
	answer := httptest.NewRecorder()
	handler.ServeHTTP(answer, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil))
	if answer.Code != http.StatusOK {
		t.Fatalf("GET %s: %d %s", path, answer.Code, answer.Body)
	}
	return answer.Body.String()
}

// figure is one metric of a scrape.
type figure struct {
	value float64
	at    time.Time // zero when it has no timestamp
	kind  dto.MetricType
}

// read gives the metrics of a scrape by name and pod, such as "node_cpu_usage_seconds_total" and
// "container_cpu_usage_seconds_total shop/web/main".
func read(t *testing.T, text string) map[string]figure {
	t.Helper()
	parser := expfmt.NewTextParser(model.LegacyValidation)
	families, err := parser.TextToMetricFamilies(strings.NewReader(text))
	if err != nil {
		t.Fatalf("%v in\n%s", err, text)
	}
	figures := map[string]figure{}
	for name, family := range families {
		for _, metric := range family.Metric {
			of := map[string]string{}
			for _, label := range metric.Label {
				of[label.GetName()] = label.GetValue()
			}
			key := name
			if of["pod"] != "" {
				key += " " + of["namespace"] + "/" + of["pod"]
			}
			if of["container"] != "" {
				key += "/" + of["container"]
			}
			if _, twice := figures[key]; twice {
				t.Errorf("%s is there twice", key)
			}
			f := figure{value: metric.GetGauge().GetValue() + metric.GetCounter().GetValue(), kind: family.GetType()}
			if metric.TimestampMs != nil {
				f.at = time.UnixMilli(metric.GetTimestampMs())
			}
			figures[key] = f
		}
	}
	return figures
}
