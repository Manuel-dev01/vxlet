// Package stats tells what the pods of a node use, as a kubelet does: metrics-server reads it for
// kubectl top and for the autoscaler.
//
// The figures are the guests' own, asked of the agent in each pod's machine when somebody asks here. So a
// fork's memory counts in full, although it shares most of it with the point it was started from. What the
// workers really have in use is the node's memory figure.
package stats

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	statsv1alpha1 "k8s.io/kubelet/pkg/apis/stats/v1alpha1"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	clusterapi "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/cluster"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

const (
	// askTimeout is how long one agent may take.
	askTimeout = 2 * time.Second
	// roundTimeout is how long all of them may take. metrics-server waits 9 s for an answer when it asks
	// every 10 s, and what is known by then is worth more to it than nothing.
	roundTimeout = 8 * time.Second
	// keep is how long the answers are told again without asking.
	keep = 5 * time.Second
	// atOnce bounds the calls that are under way.
	atOnce = 64
)

// Pod is a pod that runs on the node, and the machine it runs in.
type Pod struct {
	Namespace, Name, UID string
	Container            string // the main one; empty when it does not run and others do
	Machine              string // virtax's id; a pod without one is left out
	// StartedAt is when the container started, and without one when the pod did.
	StartedAt time.Time
	// Others are the containers besides the main one that run.
	Others []Container
	// Forked says that the machine was started from a point. Its processor counter goes on from the one of
	// the machine that the point is of, so what it says was not used since StartedAt.
	Forked bool
	// Asleep says that the machine is hibernated, or about to be. Nobody can ask it, and it uses nothing.
	// UsedBefore is the processor time that it had used by then, and 0 when that is not known.
	Asleep     bool
	UsedBefore uint64
}

// Container is a container besides the main one.
type Container struct {
	Name      string
	StartedAt time.Time
}

// Config is what a Source is made from.
type Config struct {
	Virtax *client.Client
	// Node is the node's name, and Architecture that of its workers.
	Node         string
	Architecture modelpb.Architecture
	// Pods lists the node's pods that run. There is at most one of each namespace and name.
	Pods func() []Pod
	Log  *slog.Logger
}

// Source has the GetStatsSummary and the GetMetricsResource of virtual-kubelet's nodeutil.Provider. It is
// safe for use by several goroutines, and asks nothing of the cluster until one of them is called.
type Source struct {
	cfg  Config
	made time.Time

	mu   sync.Mutex
	last *round

	// Only the round under way uses these, and there is one at a time.
	counters map[string]*counter // by machine, and in a pod with several containers by machine/container as well
	node     nodeCounter
}

// New makes a Source.
func New(cfg Config) *Source {
	if cfg.Log == nil {
		cfg.Log = slog.New(slog.DiscardHandler)
	}
	return &Source{cfg: cfg, made: time.Now(), counters: map[string]*counter{}}
}

// round is one time that every pod is asked. Those who come while it is under way wait for its end.
type round struct {
	done chan struct{} // closed at the end, and then the rest is there and does not change

	ended   time.Time
	summary *statsv1alpha1.Summary
	failed  bool // somebody did not answer
}

// GetStatsSummary is what the kubelet serves at /stats/summary. Others may be given the same summary, so
// it is not to be changed.
func (s *Source) GetStatsSummary(ctx context.Context) (*statsv1alpha1.Summary, error) {
	r, err := s.round(ctx)
	if err != nil {
		return nil, err
	}
	return r.summary, nil
}

// round gives the last round if it is new enough, or else waits for a new one. The round does not end with
// ctx, since others may wait for it too.
func (s *Source) round(ctx context.Context) (*round, error) {
	s.mu.Lock()
	r := s.last
	if r == nil || r.old() {
		r = &round{done: make(chan struct{})}
		s.last = r
		go s.ask(context.WithoutCancel(ctx), r)
	}
	s.mu.Unlock()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-r.done:
		return r, nil
	}
}

func (r *round) old() bool {
	select {
	case <-r.done:
		return time.Since(r.ended) >= keep
	default:
		return false
	}
}

// ask is the work of a round. A pod that does not answer is left out: nobody knows what it uses, and 0
// would have the autoscaler take replicas away.
func (s *Source) ask(ctx context.Context, r *round) {
	defer close(r.done)
	ctx, cancel := context.WithTimeout(ctx, roundTimeout)
	defer cancel()

	pods := s.cfg.Pods()
	samples := make([]*sample, len(pods))
	var memory, used uint64
	var asking errgroup.Group
	asking.SetLimit(atOnce)
	asking.Go(func() (err error) {
		memory, used, err = s.memory(ctx)
		if err != nil {
			s.cfg.Log.Warn("the cluster does not say what memory it uses", "error", err)
		}
		return err
	})
	for i, pod := range pods {
		if pod.Machine == "" {
			continue
		}
		if pod.Asleep {
			samples[i] = s.asleep(pod)
			continue
		}
		asking.Go(func() (err error) {
			samples[i], err = s.sample(ctx, pod)
			if err != nil {
				s.cfg.Log.Debug("a pod does not say what it uses", "pod", pod.Namespace+"/"+pod.Name,
					"machine", pod.Machine, "error", err)
			}
			return err
		})
	}
	r.failed = asking.Wait() != nil
	r.ended = time.Now()

	r.summary = &statsv1alpha1.Summary{Pods: []statsv1alpha1.PodStats{}}
	var rates uint64
	there := map[string]bool{}
	for i, pod := range pods {
		there[pod.Machine] = true
		for _, name := range names(pod) {
			there[pod.Machine+"/"+name] = true
		}
		if samples[i] == nil {
			continue
		}
		c := s.counter(pod.Machine)
		before := c.used
		c.take(pod, samples[i].at, samples[i].said.GetCpuUsageCoreNanoseconds())
		if c.rate != nil {
			rates += *c.rate
		}
		stats := podStats(pod, samples[i], c)
		if len(samples[i].said.GetContainers()) > 0 && len(pod.Others) > 0 || pod.Container == "" { // not for ephemeral ones alone
			stats.Containers = s.shares(pod, samples[i], stats.Containers[0], c.used < before)
		}
		r.summary.Pods = append(r.summary.Pods, stats)
	}
	for of := range s.counters {
		if !there[of] {
			delete(s.counters, of)
		}
	}

	s.node.take(r.ended, rates)
	now := metav1.NewTime(r.ended)
	r.summary.Node = statsv1alpha1.NodeStats{
		NodeName: s.cfg.Node, StartTime: metav1.NewTime(s.made),
		CPU: &statsv1alpha1.CPUStats{Time: now, UsageCoreNanoSeconds: known(s.node.used), UsageNanoCores: s.node.rate},
	}
	if used > 0 {
		r.summary.Node.Memory = &statsv1alpha1.MemoryStats{
			Time: now, UsageBytes: &used, WorkingSetBytes: &used, AvailableBytes: known(memory - min(used, memory)),
		}
	}
}

func (s *Source) counter(of string) *counter {
	c := s.counters[of]
	if c == nil {
		c = &counter{}
		s.counters[of] = c
	}
	return c
}

// names lists the containers of a pod with several.
func names(pod Pod) (all []string) {
	if len(pod.Others) == 0 {
		return nil
	}
	for _, other := range pod.Others {
		all = append(all, other.Name)
	}
	return append(all, pod.Container)
}

// shares divides what a pod uses among its containers that run. all is the pod's own use. Each of the others
// has a cgroup that counts for it, and the rest is the main container's: the guest's system is in it too. A
// container never uses nothing at all here, since metrics-server drops a pod in which one does.
func (s *Source) shares(pod Pod, of *sample, all statsv1alpha1.ContainerStats, again bool) []statsv1alpha1.ContainerStats {
	at := metav1.NewTime(of.at)
	said := map[string]*agentv1.ContainerStats{}
	var processor, working, usage, rss uint64
	for _, one := range of.said.GetContainers() {
		said[one.GetName()] = one
		processor += one.GetCpuUsageCoreNanoseconds()
		working += one.GetMemoryWorkingSetBytes()
		usage += one.GetMemoryUsageBytes()
		rss += one.GetMemoryRssBytes()
	}
	var shares []statsv1alpha1.ContainerStats
	if pod.Container != "" {
		main := all
		if main.CPU != nil {
			c := s.counter(pod.Machine + "/" + pod.Container)
			rest := less(*main.CPU.UsageCoreNanoSeconds, processor)
			if !again { // the two are not read at the same moment, nor to the same precision
				rest = max(rest, c.used)
			}
			c.take(pod, of.at, rest)
			main.CPU = &statsv1alpha1.CPUStats{Time: at, UsageCoreNanoSeconds: &rest, UsageNanoCores: c.rate}
			main.StartTime = metav1.NewTime(c.since)
		}
		if main.Memory != nil {
			memory := *main.Memory
			memory.WorkingSetBytes = new(less(*memory.WorkingSetBytes, working))
			if memory.UsageBytes != nil {
				memory.UsageBytes = new(less(*memory.UsageBytes, usage))
			}
			if memory.RSSBytes != nil {
				memory.RSSBytes = new(less(*memory.RSSBytes, rss))
			}
			main.Memory = &memory
		}
		shares = append(shares, main)
	}
	for _, other := range pod.Others {
		one := said[other.Name]
		if one == nil {
			continue
		}
		used := max(one.GetCpuUsageCoreNanoseconds(), 1)
		c := s.counter(pod.Machine + "/" + other.Name)
		c.take(Pod{StartedAt: other.StartedAt}, of.at, used)
		shares = append(shares, statsv1alpha1.ContainerStats{
			Name: other.Name, StartTime: metav1.NewTime(c.since),
			CPU: &statsv1alpha1.CPUStats{Time: at, UsageCoreNanoSeconds: &used, UsageNanoCores: c.rate},
			Memory: &statsv1alpha1.MemoryStats{
				Time: at, WorkingSetBytes: new(max(one.GetMemoryWorkingSetBytes(), 1)),
				UsageBytes: known(one.GetMemoryUsageBytes()), RSSBytes: known(one.GetMemoryRssBytes()),
			},
		})
	}
	return shares
}

// less is what is left of all without some of it, and at least 1.
func less(all, some uint64) uint64 { return max(all-min(some, all), 1) }

// memory is what the workers of the node's architecture have, and what is in use of it.
func (s *Source) memory(ctx context.Context) (all, used uint64, err error) {
	ctx, cancel := context.WithTimeout(ctx, askTimeout)
	defer cancel()
	totals, err := s.cfg.Virtax.Cluster.Totals(ctx, &clusterapi.TotalsRequest{})
	if err != nil {
		return 0, 0, err
	}
	if len(totals.GetByArchitecture()) == 0 && s.cfg.Architecture == modelpb.Architecture_ARCHITECTURE_X86_64 {
		return totals.GetMemory(), totals.GetMemoryUsed(), nil // a cluster before rules 8
	}
	for _, t := range totals.GetByArchitecture() {
		if t.GetArchitecture() == s.cfg.Architecture {
			return t.GetMemory(), t.GetMemoryUsed(), nil
		}
	}
	return 0, 0, nil
}

// sample is what an agent said, and when.
type sample struct {
	at   time.Time
	said *agentv1.PodStats
}

func (s *Source) sample(ctx context.Context, pod Pod) (*sample, error) {
	ctx, cancel := context.WithTimeout(ctx, askTimeout)
	defer cancel()
	agent := agentv1.NewAgentClient(s.cfg.Virtax.GuestConn(pod.Machine, agentv1.ServiceName))
	asked := time.Now()
	said, err := agent.Stats(ctx, &agentv1.StatsRequest{})
	if err != nil {
		return nil, err
	}
	return &sample{at: between(time.Unix(0, said.GetTimeUnixNano()), asked, time.Now()), said: said}, nil
}

// asleep is the sample of a machine that is hibernated. Its counter stands still, and it uses the least memory that
// there is: metrics-server takes 0 for a figure that is missing, and without the pod's figures the autoscaler fails.
func (s *Source) asleep(pod Pod) *sample {
	said := &agentv1.PodStats{CpuUsageCoreNanoseconds: pod.UsedBefore, MemoryWorkingSetBytes: 1}
	if c := s.counters[pod.Machine]; c != nil {
		said.CpuUsageCoreNanoseconds = max(said.CpuUsageCoreNanoseconds, c.used)
	}
	for _, other := range pod.Others { // so that the counter of the main container does not take theirs
		one := &agentv1.ContainerStats{Name: other.Name, MemoryWorkingSetBytes: 1}
		if c := s.counters[pod.Machine+"/"+other.Name]; c != nil {
			one.CpuUsageCoreNanoseconds = c.used
		}
		said.Containers = append(said.Containers, one)
	}
	return &sample{at: time.Now().Round(0), said: said}
}

// between is the guest's time of a sample if it can be true. The clock of a fork may still show the time
// of the capture, and a rate over a time that did not pass would be wrong by any factor.
func between(guest, asked, answered time.Time) time.Time {
	switch {
	case guest.Before(asked):
		return asked.Round(0) // without the monotonic clock, as those that come from a guest
	case guest.After(answered):
		return answered.Round(0)
	}
	return guest
}

// counter follows the processor counter of one machine.
type counter struct {
	at   time.Time // of the last sample
	used uint64
	rate *uint64 // in billionths of a processor; nil until two samples can be compared
	// since is when the counter was at 0, as far as can be told, and else zero. metrics-server takes what a
	// young container has used since its start for a rate, so a start that the counter does not go with is
	// worse than none.
	since time.Time
}

// take adds a sample. used is 0 when the guest could not read its counter.
func (c *counter) take(pod Pod, at time.Time, used uint64) {
	c.rate = nil
	if used == 0 {
		return
	}
	switch {
	case c.at.IsZero():
		if !pod.Forked {
			c.since = pod.StartedAt
		}
	case used < c.used: // the machine was started again, after the last sample; that is so in a fork as well
		c.since = c.at
		if pod.StartedAt.After(c.at) {
			c.since = pod.StartedAt
		}
	case at.After(c.at):
		rate := uint64(float64(used-c.used) / at.Sub(c.at).Seconds())
		c.rate = &rate
	}
	c.at, c.used = at, used
}

// nodeCounter is the processor time of the whole node. It is not the sum of the machines' counters, which
// falls when a pod goes and jumps when a fork comes with the counter of its source. It adds up what the
// machines were seen to use, and starts from 0 with this process.
type nodeCounter struct {
	at   time.Time
	used uint64
	rate *uint64
}

func (n *nodeCounter) take(at time.Time, rate uint64) {
	switch {
	case n.at.IsZero():
		n.used = 1 // metrics-server takes 0 for a figure that is missing, and drops the node
	case at.After(n.at):
		n.used += uint64(float64(rate) * at.Sub(n.at).Seconds())
		n.rate = &rate
	}
	n.at = at
}

// podStats puts a sample in the kubelet's form. The agent leaves a figure it could not read at 0, and such
// a figure is left out here.
func podStats(pod Pod, s *sample, c *counter) statsv1alpha1.PodStats {
	said, at := s.said, metav1.NewTime(s.at)
	container := statsv1alpha1.ContainerStats{Name: pod.Container, StartTime: metav1.NewTime(c.since)}
	stats := statsv1alpha1.PodStats{
		PodRef:    statsv1alpha1.PodReference{Name: pod.Name, Namespace: pod.Namespace, UID: pod.UID},
		StartTime: metav1.NewTime(pod.StartedAt),
	}
	if used := said.GetCpuUsageCoreNanoseconds(); used > 0 {
		container.CPU = &statsv1alpha1.CPUStats{Time: at, UsageCoreNanoSeconds: &used, UsageNanoCores: c.rate}
	}
	if said.GetMemoryWorkingSetBytes() > 0 {
		container.Memory = &statsv1alpha1.MemoryStats{
			Time:            at,
			AvailableBytes:  known(said.GetMemoryAvailableBytes()),
			UsageBytes:      known(said.GetMemoryUsageBytes()),
			WorkingSetBytes: known(said.GetMemoryWorkingSetBytes()),
			RSSBytes:        known(said.GetMemoryRssBytes()),
			PageFaults:      known(said.GetPageFaults()),
			MajorPageFaults: known(said.GetMajorPageFaults()),
		}
	}
	if size := said.GetFsCapacityBytes(); size > 0 {
		used, inodes := said.GetFsUsedBytes(), said.GetFsInodesUsed()
		free := size - min(used, size)
		container.Rootfs = &statsv1alpha1.FsStats{
			Time: at, CapacityBytes: &size, UsedBytes: &used, AvailableBytes: &free, InodesUsed: known(inodes),
		}
	}
	if rx, tx := said.GetRxBytes(), said.GetTxBytes(); rx > 0 || tx > 0 {
		rxErrors, txErrors := said.GetRxErrors(), said.GetTxErrors()
		eth0 := statsv1alpha1.InterfaceStats{
			Name: "eth0", RxBytes: &rx, RxErrors: &rxErrors, TxBytes: &tx, TxErrors: &txErrors,
		}
		stats.Network = &statsv1alpha1.NetworkStats{
			Time: at, InterfaceStats: eth0, Interfaces: []statsv1alpha1.InterfaceStats{eth0},
		}
	}
	if n := uint64(said.GetProcesses()); n > 0 {
		stats.ProcessStats = &statsv1alpha1.ProcessStats{ProcessCount: &n}
	}
	// The pod is its machine. With several containers, shares divides this one.
	stats.Containers = []statsv1alpha1.ContainerStats{container}
	stats.CPU, stats.Memory, stats.EphemeralStorage = container.CPU, container.Memory, container.Rootfs
	return stats
}

func known(n uint64) *uint64 {
	if n == 0 {
		return nil
	}
	return &n
}
