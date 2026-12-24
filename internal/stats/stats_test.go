package stats

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	dto "github.com/prometheus/client_model/go"
	statsv1alpha1 "k8s.io/kubelet/pkg/apis/stats/v1alpha1"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

func near(got, want, by float64) bool { return math.Abs(got-want) <= by }

func TestWhatIsServed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCluster(t)
		web := c.cold("web")
		web.use(0.25)
		web.set(func(g *guest) {
			g.said = &agentv1.PodStats{
				MemoryWorkingSetBytes: 100 * mib, MemoryAvailableBytes: 900 * mib, MemoryUsageBytes: 300 * mib,
				MemoryRssBytes: 50 * mib, PageFaults: 7, MajorPageFaults: 2,
				RxBytes: 1000, TxBytes: 2000, TxErrors: 3,
				FsCapacityBytes: 10 << 30, FsUsedBytes: 1 << 30, FsInodesUsed: 12, Processes: 9,
			}
		})
		started := c.pod("web").StartedAt
		s := c.source()
		began := time.Now()
		time.Sleep(20 * time.Second)

		// As metrics-server reads it: the kubelet's names, labels, units and timestamps.
		first := read(t, scrape(t, s, "/metrics/resource"))
		at := time.Now()
		for key, want := range map[string]figure{
			"container_cpu_usage_seconds_total shop/web/main":  {5, at, dto.MetricType_COUNTER},
			"container_memory_working_set_bytes shop/web/main": {100 * mib, at, dto.MetricType_GAUGE},
			"container_start_time_seconds shop/web/main":       {float64(started.Unix()), time.Time{}, dto.MetricType_GAUGE},
			"pod_cpu_usage_seconds_total shop/web":             {5, at, dto.MetricType_COUNTER},
			"pod_memory_working_set_bytes shop/web":            {100 * mib, at, dto.MetricType_GAUGE},
			"node_cpu_usage_seconds_total":                     {1e-9, at, dto.MetricType_COUNTER},
			"node_memory_working_set_bytes":                    {3 << 30, at, dto.MetricType_GAUGE},
			"resource_scrape_error":                            {0, time.Time{}, dto.MetricType_GAUGE},
		} {
			got, ok := first[key]
			if !ok || !near(got.value, want.value, want.value*1e-6) || !got.at.Equal(want.at.Truncate(time.Millisecond)) || got.kind != want.kind {
				t.Errorf("%s: got %+v, %t; want %+v", key, got, ok, want)
			}
		}
		if len(first) != 8 {
			t.Errorf("%d metrics, want 8: %v", len(first), first)
		}

		time.Sleep(10 * time.Second)
		var summary statsv1alpha1.Summary
		if err := json.Unmarshal([]byte(scrape(t, s, "/stats/summary")), &summary); err != nil {
			t.Fatal(err)
		}
		node, pod := summary.Node, summary.Pods[0]
		container := pod.Containers[0]
		if node.NodeName != "virtax-amd64" || node.StartTime.Unix() != began.Unix() || len(summary.Pods) != 1 ||
			pod.PodRef != (statsv1alpha1.PodReference{Name: "web", Namespace: "shop", UID: "uid-web"}) ||
			container.Name != "main" || pod.StartTime.Unix() != started.Unix() || container.StartTime.Unix() != started.Unix() {
			t.Errorf("the summary is of something else: %+v", summary)
		}
		for what, c := range map[string]struct {
			got  *uint64
			want float64
		}{
			"the node's rate":        {node.CPU.UsageNanoCores, 0.25e9},
			"the node's time":        {node.CPU.UsageCoreNanoSeconds, 2.5e9},
			"the node's memory":      {node.Memory.WorkingSetBytes, 3 << 30},
			"the node's free memory": {node.Memory.AvailableBytes, 1<<40 - 3<<30},
			"the pod's rate":         {pod.CPU.UsageNanoCores, 0.25e9},
			"the pod's time":         {pod.CPU.UsageCoreNanoSeconds, 7.5e9},
			"the pod's memory":       {pod.Memory.WorkingSetBytes, 100 * mib},
			"the container's rate":   {container.CPU.UsageNanoCores, 0.25e9},
			"available memory":       {container.Memory.AvailableBytes, 900 * mib},
			"memory in use":          {container.Memory.UsageBytes, 300 * mib},
			"rss":                    {container.Memory.RSSBytes, 50 * mib},
			"page faults":            {container.Memory.PageFaults, 7},
			"major page faults":      {container.Memory.MajorPageFaults, 2},
			"received":               {pod.Network.RxBytes, 1000},
			"sent":                   {pod.Network.Interfaces[0].TxBytes, 2000},
			"receive errors":         {pod.Network.RxErrors, 0},
			"send errors":            {pod.Network.TxErrors, 3},
			"disk":                   {container.Rootfs.UsedBytes, 1 << 30},
			"free disk":              {pod.EphemeralStorage.AvailableBytes, 9 << 30},
			"inodes":                 {container.Rootfs.InodesUsed, 12},
			"processes":              {pod.ProcessStats.ProcessCount, 9},
		} {
			if c.got == nil || !near(float64(*c.got), c.want, c.want*1e-6) {
				t.Errorf("%s: got %v, want %v", what, c.got, c.want)
			}
		}
	})
}

// One pod's agent hangs, one's file of /proc could not be read, and one has no machine yet.
func TestAPodThatDoesNotSayIsLeftOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCluster(t)
		c.cold("well").use(0.5)
		c.cold("hangs").set(func(g *guest) { g.silent = true })
		c.cold("odd").set(func(g *guest) { g.said = &agentv1.PodStats{} })
		c.pods = append(c.pods, Pod{Namespace: "shop", Name: "new", Container: "main"})
		time.Sleep(time.Minute)
		s := c.source()

		asked := time.Now()
		text := scrape(t, s, "/metrics/resource")
		if took := time.Since(asked); took != askTimeout {
			t.Errorf("it took %v, want the 2 s that one agent may take", took)
		}
		got := read(t, text)
		if got["container_cpu_usage_seconds_total shop/well/main"].value != 30 || got["resource_scrape_error"].value != 1 {
			t.Errorf("the pod that is well, or the error, is not told:\n%s", text)
		}
		if strings.Contains(text, `"hangs"`) || strings.Contains(text, `"new"`) || strings.Contains(text, "memory_working_set_bytes{container=\"main\",namespace=\"shop\",pod=\"odd\"") {
			t.Errorf("a figure that nobody gave:\n%s", text)
		}

		// The cluster itself does not answer: the pods are told all the same, and the node's memory is not 0.
		time.Sleep(keep)
		c.control.FailNext("Cluster.Totals", fakecontrol.NoLeader(), 1)
		got = read(t, scrape(t, s, "/metrics/resource"))
		if _, told := got["node_memory_working_set_bytes"]; told || got["pod_cpu_usage_seconds_total shop/well"].value == 0 {
			t.Errorf("without Totals: %v", got)
		}
	})
}

func TestScrapesShareARound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCluster(t)
		c.takes = time.Second
		c.cold("web").use(1)
		s := c.source()

		// The one that began the round gives up. The others do not notice.
		ctx, cancel := context.WithCancel(t.Context())
		gaveUp := make(chan error, 1)
		go func() {
			_, err := s.GetMetricsResource(ctx)
			gaveUp <- err
		}()
		synctest.Wait()
		var all sync.WaitGroup
		for range 20 {
			all.Go(func() {
				if summary, err := s.GetStatsSummary(t.Context()); err != nil || len(summary.Pods) != 1 {
					t.Errorf("got %v, %v", summary, err)
				}
			})
		}
		synctest.Wait()
		cancel()
		if err := <-gaveUp; !errors.Is(err, context.Canceled) {
			t.Errorf("the one that gave up got %v", err)
		}
		all.Wait()
		if got := c.calls(); got != 1 {
			t.Errorf("21 scrapes at once asked the pod %d times", got)
		}

		time.Sleep(keep - time.Millisecond)
		scrape(t, s, "/stats/summary")
		if got := c.calls(); got != 1 {
			t.Errorf("a scrape within 5 s asked the pod again")
		}
		time.Sleep(time.Millisecond)
		scrape(t, s, "/stats/summary")
		if got := c.calls(); got != 2 {
			t.Errorf("a scrape after 5 s: the pod was asked %d times in all, want 2", got)
		}
	})
}

func TestManyPodsAreAskedAFewAtATime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCluster(t)
		c.takes = 100 * time.Millisecond
		for i := range 2*atOnce + 10 {
			c.cold(fmt.Sprintf("web-%d", i)).use(0.01)
		}
		time.Sleep(time.Second)
		asked := time.Now()
		summary, err := c.source().GetStatsSummary(t.Context())
		if err != nil || len(summary.Pods) != 2*atOnce+10 {
			t.Fatalf("got %d pods, %v", len(summary.Pods), err)
		}
		if c.most > atOnce || c.most < atOnce/2 {
			t.Errorf("%d calls at once, want about %d", c.most, atOnce)
		}
		if took := time.Since(asked); took > time.Second {
			t.Errorf("it took %v", took)
		}
	})
}

// A round ends before metrics-server gives up, however many agents hang.
func TestARoundHasAnEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCluster(t)
		c.cold("web").set(func(g *guest) { g.silent = true })
		for range 6 * atOnce { // the same machine will do
			c.pods = append(c.pods, c.pods[0])
		}
		asked := time.Now()
		if _, err := c.source().GetStatsSummary(t.Context()); err != nil {
			t.Error(err)
		}
		if took := time.Since(asked); took > roundTimeout {
			t.Errorf("it took %v", took)
		}
	})
}

// metricsServer keeps what metrics-server v0.9.2 keeps of a pod or a node (pkg/storage), and works out the
// rate as it does. It is written from what that code does, to see that no rate it can come to is wrong.
type metricsServer struct {
	resolution time.Duration
	last, prev map[string]point
}

type point struct {
	start, at time.Time
	cpu       float64
}

func (m *metricsServer) store(t *testing.T, text string) {
	t.Helper()
	figures := read(t, text)
	last, prev := map[string]point{}, map[string]point{}
	for key, cpu := range figures {
		name, isPod := strings.CutPrefix(key, "container_cpu_usage_seconds_total ")
		memory := figures["container_memory_working_set_bytes "+name]
		if !isPod {
			if name = key; key != "node_cpu_usage_seconds_total" {
				continue
			}
			memory = figures["node_memory_working_set_bytes"]
		}
		if cpu.value == 0 || memory.value == 0 {
			continue // incomplete, so it is dropped
		}
		now := point{at: cpu.at, cpu: cpu.value}
		if start := figures["container_start_time_seconds "+name]; isPod && start.value > 0 {
			now.start = time.Unix(0, int64(start.value*1e9))
		}
		last[name] = now
		age := now.at.Sub(now.start)
		before, known := m.last[name]
		switch {
		case isPod && age > 0 && age < m.resolution && age >= 10*time.Second:
			prev[name] = point{start: now.start, at: now.start} // young: all of it was used since the start
		case !known || !now.start.Before(before.at): // new, or started again
		case now.at.After(before.at):
			prev[name] = before
		case m.prev[name].at.Before(now.at):
			prev[name] = m.prev[name]
		}
	}
	m.last, m.prev = last, prev
}

// cores is the processor use that kubectl top shows.
func (m *metricsServer) cores(name string) (float64, bool) {
	last, prev := m.last[name], m.prev[name]
	if prev.at.IsZero() || last.start.Before(prev.start) || last.cpu < prev.cpu {
		return 0, false
	}
	return (last.cpu - prev.cpu) / last.at.Sub(prev.at).Seconds(), true
}

// Pods come, go, start again and are forked, and this process starts again. No rate is ever one that a
// machine of one processor cannot have, and each is right again soon.
func TestNoRateIsAbsurd(t *testing.T) {
	const node = "node_cpu_usage_seconds_total"
	for _, every := range []time.Duration{10 * time.Second, 15 * time.Second, 60 * time.Second} {
		t.Run(every.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := newCluster(t)
				s := c.source()
				server := &metricsServer{resolution: every}
				cores := map[string]float64{} // what each pod uses
				guests := map[string]*guest{}
				add := func(name string, g *guest, uses float64) {
					g.use(uses)
					guests[name], cores[name] = g, uses
				}
				// round is one scrape, and how the pods should look in it: those named may be missing.
				round := func(when string, missing ...string) {
					t.Helper()
					time.Sleep(every)
					server.store(t, scrape(t, s, "/metrics/resource"))
					summary, err := s.GetStatsSummary(t.Context())
					if err != nil {
						t.Fatal(err)
					}
					missed := " " + strings.Join(missing, " ") + " "
					sum := 0.0
					for name, uses := range cores {
						sum += uses
						got, ok := server.cores("shop/" + name + "/main")
						if ok && got > uses+0.05 || !ok && !strings.Contains(missed, " "+name+" ") {
							t.Errorf("%s: %s uses %v processors, and metrics-server says %v, %t", when, name, uses, got, ok)
						}
						if ok && len(missing) == 0 && !near(got, uses, 0.02) {
							t.Errorf("%s: %s uses %v processors, and metrics-server says %v", when, name, uses, got)
						}
					}
					if got, ok := server.cores(node); ok && got > sum+0.05 {
						t.Errorf("%s: the pods use %v processors, and metrics-server says %v of the node", when, sum, got)
					}
					for _, pod := range summary.Pods {
						if rate := pod.CPU.UsageNanoCores; rate != nil && float64(*rate) > cores[pod.PodRef.Name]*1e9+5e7 {
							t.Errorf("%s: usageNanoCores of %s is %d", when, pod.PodRef.Name, *rate)
						}
					}
				}

				add("web", c.cold("web"), 0.9)
				round("the first", "web")
				for range 20 { // web counts minutes of use
					round("steady")
				}
				if got, _ := server.cores(node); !near(got, 0.9, 0.02) {
					t.Errorf("the node uses %v processors, want 0.9", got)
				}

				add("copy", c.fork("copy", "web"), 0.1)
				round("a fork comes", "copy")
				round("a fork is there")
				guests["copy"].set(func(g *guest) { g.behind = 200 * time.Second }) // its clock is off
				round("a clock jumps back")
				guests["copy"].set(func(g *guest) { g.behind = -time.Hour })
				round("a clock jumps ahead")

				guests["web"].restart()
				round("web starts again", "web")
				round("web is there again")
				guests["copy"].restart()
				round("the fork starts again", "copy")
				round("the fork is there again")

				guests["copy"].set(func(g *guest) { g.silent = true })
				round("the fork hangs", "copy")
				guests["copy"].set(func(g *guest) { g.silent = false })
				round("the fork answers", "copy")
				round("the fork is well")

				s = c.source() // a new vxlet, which remembers nothing
				// It does not know when the two started again, and says an earlier start of web and none of the
				// fork. metrics-server takes no start that goes back.
				round("vxlet starts again", "web", "copy")
				round("vxlet goes on")

				c.gone("web")
				delete(cores, "web")
				round("web goes")
				round("web is gone")
				if got, _ := server.cores(node); !near(got, 0.1, 0.02) {
					t.Errorf("the node uses %v processors, want 0.1", got)
				}
				if len(s.counters) != len(c.list()) {
					t.Errorf("%d machines are remembered, and %d are there", len(s.counters), len(c.list()))
				}
			})
		})
	}
}

func TestCounter(t *testing.T) {
	start := time.Unix(1000, 0)
	at := func(s float64) time.Time { return start.Add(time.Duration(s * float64(time.Second))) }
	type step struct {
		pod   Pod
		at    float64
		used  float64 // seconds
		rate  float64 // -1 for none
		since float64 // -1 for not known
	}
	cold, fork := Pod{StartedAt: start}, Pod{StartedAt: start, Forked: true}
	restarted := Pod{StartedAt: at(25)}
	for _, c := range []struct {
		name  string
		steps []step
	}{
		{"steady", []step{{cold, 10, 1, -1, 0}, {cold, 20, 3, 0.2, 0}, {cold, 25, 3, 0, 0}}},
		{"a fork begins with the counter of its source", []step{{fork, 1, 5000, -1, -1}, {fork, 11, 5001, 0.1, -1}}},
		{"the machine started again", []step{{cold, 20, 50, -1, 0}, {restarted, 30, 2, -1, 25}, {restarted, 40, 3, 0.1, 25}}},
		{"it started again, and the pod does not say so", []step{{cold, 20, 50, -1, 0}, {cold, 30, 2, -1, 20}, {cold, 40, 3, 0.1, 20}}},
		{"a fork started again", []step{{fork, 20, 5000, -1, -1}, {fork, 30, 2, -1, 20}}},
		// The container started again and the machine did not, so the counter did not either.
		{"the container started again", []step{{cold, 20, 50, -1, 0}, {restarted, 30, 51, 0.1, 0}}},
		{"no time passed", []step{{cold, 20, 1, -1, 0}, {cold, 20, 2, -1, 0}, {cold, 30, 3, 0.1, 0}}},
		{"the host's clock went back", []step{{cold, 20, 1, -1, 0}, {cold, 10, 2, -1, 0}, {cold, 20, 3, 0.1, 0}}},
		{"it could not be read once", []step{{cold, 10, 1, -1, 0}, {cold, 20, 0, -1, 0}, {cold, 30, 3, 0.1, 0}}},
	} {
		t.Run(c.name, func(t *testing.T) {
			var counter counter
			for i, step := range c.steps {
				counter.take(step.pod, at(step.at), uint64(step.used*1e9))
				rate, since := -1.0, -1.0
				if counter.rate != nil {
					rate = float64(*counter.rate) / 1e9
				}
				if !counter.since.IsZero() {
					since = counter.since.Sub(start).Seconds()
				}
				if !near(rate, step.rate, 1e-6) || since != step.since {
					t.Errorf("step %d: rate %v since %v, want %v since %v", i, rate, since, step.rate, step.since)
				}
			}
		})
	}
}

func TestBetween(t *testing.T) {
	asked := time.Unix(100, 0)
	answered := asked.Add(time.Second)
	for guest, want := range map[time.Time]time.Time{
		asked.Add(time.Millisecond): asked.Add(time.Millisecond),
		asked.Add(-time.Hour):       asked,
		asked.Add(time.Hour):        answered,
		time.Unix(0, 0):             asked, // it said nothing
	} {
		if got := between(guest, asked, answered); !got.Equal(want) {
			t.Errorf("a guest that says %v: got %v, want %v", guest, got, want)
		}
	}
}

// A pod whose machine is hibernated has figures all the same: its counter stands still, also for a controller that
// started meanwhile, and nobody asks its agent.
func TestAPodThatSleeps(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCluster(t)
		web := c.cold("web")
		web.use(0.5)
		s := c.source()
		time.Sleep(20 * time.Second)
		before := read(t, scrape(t, s, "/metrics/resource"))["pod_cpu_usage_seconds_total shop/web"].value
		c.pods[0].Asleep, c.pods[0].UsedBefore = true, uint64(before*1e9)
		web.set(func(g *guest) { g.silent = true })
		for _, source := range []*Source{s, c.source()} {
			for range 2 {
				time.Sleep(15 * time.Second)
				now := read(t, scrape(t, source, "/metrics/resource"))
				if cpu, there := now["pod_cpu_usage_seconds_total shop/web"]; !there || !near(cpu.value, before, 1e-6) || !cpu.at.Equal(time.Now().Truncate(time.Millisecond)) {
					t.Errorf("the processor is %+v, want %g", cpu, before)
				}
				if memory := now["pod_memory_working_set_bytes shop/web"].value; memory != 1 {
					t.Errorf("the memory is %g", memory)
				}
				if now["resource_scrape_error"].value != 0 {
					t.Error("a pod that sleeps counts as one that does not answer")
				}
			}
		}
	})
}

func TestSharesOfSeveralContainers(t *testing.T) {
	start := time.Unix(1000, 0)
	pod := Pod{Machine: "m", Container: "main", StartedAt: start, Others: []Container{{"log", start.Add(time.Second)}, {"idle", start}}}
	s := New(Config{})
	show := func(all []statsv1alpha1.ContainerStats) string {
		var text []string
		for _, one := range all {
			rate := "?"
			if one.CPU.UsageNanoCores != nil {
				rate = fmt.Sprint(*one.CPU.UsageNanoCores)
			}
			text = append(text, fmt.Sprint(one.Name, " ", *one.CPU.UsageCoreNanoSeconds, " at ", rate, " ", *one.Memory.WorkingSetBytes))
		}
		return strings.Join(text, ", ")
	}
	const second = uint64(time.Second)
	for i, c := range []struct {
		pod      Pod
		all, log uint64
		want     string
	}{
		// migrate has ended, and what it used is not the main container's
		{pod, 10 * second, 2 * second, "main 7000000000 at ? 70, log 2000000000 at ? 20, idle 1 at ? 1"},
		{pod, 20 * second, 7 * second, "main 12000000000 at 500000000 70, log 7000000000 at 500000000 20, idle 1 at 0 1"},
		// the main one's does not go back
		{pod, 20 * second, 8 * second, "main 12000000000 at 0 70, log 8000000000 at 100000000 20, idle 1 at 0 1"},
		// the machine started again
		{pod, 4 * second, second, "main 2000000000 at ? 70, log 1000000000 at ? 20, idle 1 at 0 1"},
		{Pod{Machine: "m", StartedAt: start, Others: pod.Others[:1]}, 14 * second, 6 * second, "log 6000000000 at 500000000 20"},
	} {
		sample := &sample{at: start.Add(time.Duration(i+1) * 10 * time.Second), said: &agentv1.PodStats{
			CpuUsageCoreNanoseconds: c.all, MemoryWorkingSetBytes: 100,
			Containers: []*agentv1.ContainerStats{
				{Name: "migrate", CpuUsageCoreNanoseconds: second, MemoryWorkingSetBytes: 10},
				{Name: "log", CpuUsageCoreNanoseconds: c.log, MemoryWorkingSetBytes: 20},
				{Name: "idle"},
			},
		}}
		total := s.counter(c.pod.Machine)
		before := total.used
		total.take(c.pod, sample.at, c.all)
		if got := show(s.shares(c.pod, sample, podStats(c.pod, sample, total).Containers[0], total.used < before)); got != c.want {
			t.Errorf("sample %d:\ngot  %s\nwant %s", i, got, c.want)
		}
	}
}

// Each container of a pod that sleeps keeps its counter, and none has a figure that is nothing.
func TestSharesWhileAsleep(t *testing.T) {
	start := time.Unix(1000, 0)
	pod := Pod{Machine: "m", Container: "main", StartedAt: start, UsedBefore: 5, Others: []Container{{"log", start}, {"idle", start}}}
	s := New(Config{})
	s.counter("m").used, s.counter("m/log").used = 100, 30
	sample := s.asleep(pod)
	got := map[string][2]uint64{}
	for _, one := range s.shares(pod, sample, podStats(pod, sample, s.counter("m")).Containers[0], false) {
		got[one.Name] = [2]uint64{*one.CPU.UsageCoreNanoSeconds, *one.Memory.WorkingSetBytes}
	}
	if want := map[string][2]uint64{"main": {70, 1}, "log": {30, 1}, "idle": {1, 1}}; !maps.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}
