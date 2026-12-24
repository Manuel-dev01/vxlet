package guest

import (
	"context"
	"os"
	"strconv"
	"strings"
	"time"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
)

// Stats reads the pod's use. A file that cannot be read leaves its figures at 0: the others still
// count.
func (s *Server) Stats(context.Context, *agentv1.StatsRequest) (*agentv1.PodStats, error) {
	stats := &agentv1.PodStats{TimeUnixNano: time.Now().UnixNano()}

	// user nice system idle iowait irq softirq steal, in hundredths of a second. Idle, iowait and steal
	// are no use of the pod's.
	if cpu := s.proc("stat")["cpu"]; len(cpu) >= 7 {
		ticks := cpu[0] + cpu[1] + cpu[2] + cpu[5] + cpu[6]
		stats.CpuUsageCoreNanoseconds = ticks * uint64(10*time.Millisecond)
	}

	memory := s.proc("meminfo")
	kib := func(name string) uint64 { return first(memory[name]) * 1024 }
	stats.MemoryAvailableBytes = kib("MemAvailable")
	stats.MemoryWorkingSetBytes = kib("MemTotal") - min(kib("MemAvailable"), kib("MemTotal"))
	stats.MemoryUsageBytes = kib("MemTotal") - min(kib("MemFree"), kib("MemTotal"))
	stats.MemoryRssBytes = kib("AnonPages")

	vm := s.proc("vmstat")
	stats.PageFaults, stats.MajorPageFaults = first(vm["pgfault"]), first(vm["pgmajfault"])

	// Received bytes, packets, errors and five more, then the same of what was sent.
	if eth0 := s.proc("net/dev")["eth0"]; len(eth0) >= 11 {
		stats.RxBytes, stats.RxErrors = eth0[0], eth0[2]
		stats.TxBytes, stats.TxErrors = eth0[8], eth0[10]
	}

	if disk, err := s.system.Disk(); err == nil {
		stats.FsCapacityBytes, stats.FsUsedBytes, stats.FsInodesUsed = disk.Capacity, disk.Used, disk.InodesUsed
	}

	if entries, err := os.ReadDir(s.path("/proc")); err == nil {
		for _, entry := range entries {
			if _, err := strconv.ParseUint(entry.Name(), 10, 32); err == nil {
				stats.Processes++
			}
		}
	}
	if text, err := os.ReadFile(s.path("/proc/sys/net/netfilter/nf_conntrack_count")); err == nil {
		stats.ConntrackEntries, _ = strconv.ParseUint(strings.TrimSpace(string(text)), 10, 64)
	}
	stats.ConnectionsAccepted = s.passiveOpens()
	if open, err := s.visitors(); err == nil {
		stats.ConnectionsOpen = &open
	}
	stats.Containers = s.containerStats()
	return stats, nil
}

// proc reads a file of /proc whose lines are a name and its numbers. Words that are not numbers, such
// as a unit, are left out.
func (s *Server) proc(name string) map[string][]uint64 {
	text, err := os.ReadFile(s.path("/proc/" + name))
	if err != nil {
		return nil
	}
	lines := map[string][]uint64{}
	for line := range strings.Lines(string(text)) {
		// In net/dev a long number can follow the colon at once.
		words := strings.Fields(strings.Replace(line, ":", " ", 1))
		if len(words) == 0 {
			continue
		}
		var numbers []uint64
		for _, word := range words[1:] {
			if n, err := strconv.ParseUint(word, 10, 64); err == nil {
				numbers = append(numbers, n)
			}
		}
		lines[words[0]] = numbers
	}
	return lines
}

func first(numbers []uint64) uint64 {
	if len(numbers) == 0 {
		return 0
	}
	return numbers[0]
}

// passiveOpens is how many TCP connections were accepted since the boot. net/snmp has a line of names
// and then a line of numbers for each protocol.
func (s *Server) passiveOpens() uint64 {
	text, err := os.ReadFile(s.path("/proc/net/snmp"))
	if err != nil {
		return 0
	}
	var names []string
	for line := range strings.Lines(string(text)) {
		words := strings.Fields(line)
		if len(words) == 0 || words[0] != "Tcp:" {
			continue
		}
		if names == nil {
			names = words
			continue
		}
		for i, name := range names {
			if name == "PassiveOpens" && i < len(words) {
				n, _ := strconv.ParseUint(words[i], 10, 64)
				return n
			}
		}
	}
	return 0
}
