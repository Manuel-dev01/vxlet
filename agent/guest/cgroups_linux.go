package guest

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

const (
	// cgroupDir is where the agent mounts cgroup2, which nothing else in the machine does.
	cgroupDir = RunDir + "/cgroup"
	// shimsCgroup is for the shims, so that what ends the agent's own cgroup leaves them.
	shimsCgroup      = cgroupDir + "/vxlet/shims"
	containersCgroup = cgroupDir + "/vxlet/containers"

	cpuPeriod = 100_000 // µs; the kernel's own
	leastCPU  = 1_000   // µs; the kernel takes no less
	// killedTime is how long processes may take to be gone once they were killed.
	killedTime = 5 * time.Second
)

func containerCgroup(name string) string { return containersCgroup + "/" + name }

// MakeCgroups mounts cgroup2 and gives the containers' part of it what limits them.
func (l Linux) MakeCgroups() error {
	if err := os.MkdirAll(cgroupDir, 0o755); err != nil {
		return err
	}
	if !l.Mounted(cgroupDir) {
		if err := unix.Mount("cgroup2", cgroupDir, "cgroup2", unix.MS_NOSUID|unix.MS_NODEV|unix.MS_NOEXEC, ""); err != nil {
			return fmt.Errorf("cgroup2 could not be mounted: %w", err)
		}
	}
	if err := errors.Join(os.MkdirAll(shimsCgroup, 0o755), os.MkdirAll(containersCgroup, 0o755)); err != nil {
		return err
	}
	var failed []error
	for _, dir := range []string{cgroupDir, cgroupDir + "/vxlet", containersCgroup} {
		// One by one, since a kernel without one of them refuses all that are named with it.
		for _, controller := range []string{"memory", "cpu"} {
			if err := write(dir+"/cgroup.subtree_control", "+"+controller); err != nil {
				failed = append(failed, err)
			}
		}
	}
	return errors.Join(failed...)
}

// LimitContainer makes a container's cgroup. 0 is no limit.
func (Linux) LimitContainer(name string, memoryBytes, cpuMillis int64) error {
	dir := containerCgroup(name)
	if _, err := os.Stat(containersCgroup); err != nil {
		if memoryBytes == 0 && cpuMillis == 0 {
			return nil
		}
		return err
	}
	if err := os.Mkdir(dir, 0o755); err != nil && !errors.Is(err, fs.ErrExist) {
		return err
	}
	memory, cpu := "max", "max"
	if memoryBytes > 0 {
		memory = strconv.FormatInt(memoryBytes, 10)
	}
	if cpuMillis > 0 {
		cpu = strconv.FormatInt(max(cpuMillis*cpuPeriod/1000, leastCPU), 10)
	}
	var failed []error
	set := func(file, value string, limits bool) {
		// Without the controller the file is not there, and there is nothing to take back.
		if err := write(dir+"/"+file, value); err != nil && (limits || !errors.Is(err, fs.ErrNotExist)) {
			failed = append(failed, err)
		}
	}
	set("memory.max", memory, memoryBytes > 0)
	set("cpu.max", cpu+" "+strconv.Itoa(cpuPeriod), cpuMillis > 0)
	// All of it ends when one process has to: a container that goes on with a part of it is of no use, and does not
	// start again.
	set("memory.oom.group", "1", memoryBytes > 0)
	return errors.Join(failed...)
}

// write writes a file of the kernel's, which is there already.
func write(path, text string) error {
	file, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	_, err = file.WriteString(text)
	return errors.Join(err, file.Close())
}

// JoinShims takes this process out of the agent's cgroup.
func JoinShims() error { return write(shimsCgroup+"/cgroup.procs", "0") }

// ContainerProcs is the file that a process writes 0 to, to be the container's. Without cgroups there is none.
func ContainerProcs(name string) (*os.File, error) {
	return os.OpenFile(containerCgroup(name)+"/cgroup.procs", os.O_WRONLY, 0)
}

// OOMKills counts the container's processes that were killed for want of memory.
func OOMKills(name string) uint64 {
	return numbers(containerCgroup(name) + "/memory.events")["oom_kill"]
}

// numbers reads a file of names and numbers. One that cannot be read has none.
func numbers(path string) map[string]uint64 {
	text, _ := os.ReadFile(path)
	all := map[string]uint64{}
	for line := range strings.Lines(string(text)) {
		if words := strings.Fields(line); len(words) == 2 {
			all[words[0]], _ = strconv.ParseUint(words[1], 10, 64)
		}
	}
	return all
}

// ContainerUse reads a container's cgroup.
func (Linux) ContainerUse(name string) (ContainerUse, error) {
	dir := containerCgroup(name)
	if _, err := os.Stat(dir); err != nil {
		return ContainerUse{}, err
	}
	text, _ := os.ReadFile(dir + "/memory.current")
	current, _ := strconv.ParseUint(strings.TrimSpace(string(text)), 10, 64)
	memory := numbers(dir + "/memory.stat")
	return ContainerUse{
		CPUNanoseconds: numbers(dir + "/cpu.stat")["usage_usec"] * 1000,
		Memory:         current, WorkingSet: current - min(memory["inactive_file"], current), RSS: memory["anon"],
	}, nil
}

// KillContainer kills a container's cgroup, and waits until nothing of it is left. Without cgroups, and for the main
// command, it kills the command and what belongs to it by its parent, its group or its session.
func (Linux) KillContainer(name string) error {
	if name != "" {
		dir := containerCgroup(name)
		if write(dir+"/cgroup.kill", "1") == nil {
			for late := time.Now().Add(killedTime); numbers(dir + "/cgroup.events")["populated"] != 0; time.Sleep(time.Millisecond) {
				if time.Now().After(late) {
					return errors.New("some of its processes do not end")
				}
			}
			return nil
		}
	}
	command, all, err := commandOf(name)
	if err != nil {
		return err
	}
	return killFamily(command, all)
}

// SignalContainer signals the command itself, as a container runtime does.
func (Linux) SignalContainer(name, signal string) error {
	number, unknown := signalNumber(signal)
	command, _, err := commandOf(name)
	if err != nil {
		return err
	}
	return errors.Join(unknown, unix.Kill(command, number))
}

// signalNumber reads a name such as SIGQUIT, QUIT or SIGRTMIN+3, or a number. One that it does not know is TERM.
func signalNumber(name string) (unix.Signal, error) {
	if name == "" {
		return unix.SIGTERM, nil
	}
	const most = 64
	if n, err := strconv.Atoi(name); err == nil && n > 0 && n <= most {
		return unix.Signal(n), nil
	}
	full := "SIG" + strings.TrimPrefix(strings.ToUpper(name), "SIG")
	if number := unix.SignalNum(full); number != 0 {
		return number, nil
	}
	// As libc counts them, which keeps the first two for itself.
	for from, first := range map[string]int{"SIGRTMIN": 34, "SIGRTMAX": most} {
		if more, is := strings.CutPrefix(full, from); is {
			n, err := strconv.Atoi(more)
			if more == "" {
				n, err = 0, nil
			}
			if n += first; err == nil && n >= 34 && n <= most {
				return unix.Signal(n), nil
			}
		}
	}
	return unix.SIGTERM, fmt.Errorf("the stop signal %q is none, so it is SIGTERM", name)
}

// process is what /proc/PID/stat says.
type process struct{ pid, parent, group, session int }

func processes() (all []process) {
	entries, _ := os.ReadDir("/proc")
	for _, entry := range entries {
		pid, err := strconv.Atoi(entry.Name())
		if err != nil {
			continue
		}
		text, err := os.ReadFile(filepath.Join("/proc", entry.Name(), "stat"))
		if err != nil {
			continue
		}
		// The name before it is in brackets, and can have anything in it.
		one := process{pid: pid}
		var state string
		if _, err := fmt.Sscan(string(text[bytes.LastIndexByte(text, ')')+1:]), &state, &one.parent, &one.group, &one.session); err == nil && state != "Z" {
			all = append(all, one)
		}
	}
	return all
}

// commandOf finds a container's command: the child of its shim.
func commandOf(name string) (command int, all []process, err error) {
	all = processes()
	shims := shimsOf(name, all)
	for _, one := range all {
		if slices.Contains(shims, one.parent) {
			return one.pid, all, nil
		}
	}
	return 0, all, errors.New("its command does not run")
}

// Command is the process of a container's command, the main one's for an empty name.
func Command(name string) (int, error) {
	command, _, err := commandOf(name)
	return command, err
}

// MainEnvironment is what the machine's own command was given by init, and so every other one in the machine that init
// starts. It is empty when the command has no shim.
func MainEnvironment() []string {
	for _, shim := range shimsOf("", processes()) {
		if text, err := os.ReadFile("/proc/" + strconv.Itoa(shim) + "/environ"); err == nil {
			return strings.Split(strings.TrimSuffix(string(text), "\x00"), "\x00")
		}
	}
	return nil
}

// shimsOf finds a container's shim, the main one's for an empty name, by its program and arguments.
func shimsOf(name string, all []process) (shims []int) {
	self, err := os.Stat("/proc/self/exe")
	if err != nil {
		return nil
	}
	for _, one := range all {
		dir := "/proc/" + strconv.Itoa(one.pid)
		words, err := os.ReadFile(dir + "/cmdline")
		if err != nil {
			continue
		}
		args := strings.Split(string(words), "\x00")
		is := len(args) > 1 && args[1] == ShimMain
		if name != "" {
			is = len(args) > 2 && args[1] == ShimContainer && args[2] == "--container="+name
		}
		if !is {
			continue
		}
		if exe, err := os.Stat(dir + "/exe"); err == nil && os.SameFile(self, exe) {
			shims = append(shims, one.pid)
		}
	}
	return shims
}

// ShimMain and ShimContainer are the agent's subcommands that run the main command and those of other containers.
const (
	ShimMain      = "exec"
	ShimContainer = "run"
)

// KillLeft kills what a container's command left running. Without a cgroup that is what is still in its session.
func KillLeft(name string, command int) error {
	if err := (Linux{}).KillContainer(name); err == nil {
		return nil
	}
	return killFamily(command, processes())
}

// killFamily kills a command with its descendants and those in its group or session.
func killFamily(command int, all []process) error {
	family := map[int]bool{command: true}
	for grew := true; grew; {
		grew = false
		for _, one := range all {
			if !family[one.pid] && (family[one.parent] || one.group == command || one.session == command) {
				family[one.pid], grew = true, true
			}
		}
	}
	var failed []error
	for _, one := range all {
		if !family[one.pid] {
			continue
		}
		if err := unix.Kill(one.pid, unix.SIGKILL); err != nil && !errors.Is(err, unix.ESRCH) {
			failed = append(failed, err)
		}
	}
	return errors.Join(failed...)
}
