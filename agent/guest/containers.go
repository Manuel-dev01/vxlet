package guest

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
)

const (
	// containersRun has a directory for each container besides the main one, for root alone.
	containersRun = RunDir + "/containers"
	// namesDir has the pod's /etc/hosts and the like as the containers have them.
	namesDir = RunDir + "/etc"
	// initializedFile says that the init containers are done, and endFile that the pod ends.
	initializedFile = RunDir + "/initialized"
	endFile         = RunDir + "/end"

	// servicesTime is how long the first container waits for the pod's Services, as the main command does.
	servicesTime = 5 * time.Second
	// lookAtEnd is how often it is looked whether a run has ended that was told to.
	lookAtEnd = 20 * time.Millisecond
	// killAgain is after what time a KILL is sent once more, and killTime after what time nothing is expected of it.
	killAgain, killTime = 500 * time.Millisecond, 10 * time.Second
	// quietTime is how long the main command has not to run to be taken for ended. Its shim may be about to start it.
	quietTime = 200 * time.Millisecond
	// failedGrace is what the sidecars of a pod that failed are given. It is Kubernetes' own default.
	failedGrace = 30 * time.Second
)

// sharedNames are the files that every container has from the pod.
var sharedNames = []string{"hosts", "hostname", "resolv.conf"}

// Runtime is what the agent does to the pod's containers.
type Runtime interface {
	// MakeCgroups makes what limits containers. Without it they run without limits.
	MakeCgroups() error
	// LimitContainer sets how much memory and processor a container may use.
	LimitContainer(name string, memoryBytes, cpuMillis int64) error
	// PrepareContainer readies a container's root file system. What is there already stays.
	PrepareContainer(container agentv1.ConfigContainer) error
	// StartShim starts a container's next run, by a process that does not end with the agent. It returns when the run
	// goes on or could not be started, and is written down.
	StartShim(ctx context.Context, name string) error
	// AwaitShim waits until no such process of the container is there.
	AwaitShim(ctx context.Context, name string) error
	// SignalContainer sends a signal, such as SIGTERM, to a container's command. An empty name is the main one.
	SignalContainer(name, signal string) error
	// KillContainer ends every process of a container. An empty name is the main one.
	KillContainer(name string) error
	ContainerUse(name string) (ContainerUse, error)
}

// ContainerUse is what a container uses, by its cgroup.
type ContainerUse struct{ CPUNanoseconds, WorkingSet, Memory, RSS uint64 }

// crew is the pod's containers besides the main one.
type crew struct {
	work sync.WaitGroup // what goes on by itself until the server is closed

	cgroups sync.Once // made what limits the containers

	mu   sync.Mutex
	news chan struct{} // closed, and made anew, when something changes
	all  []*container  // in the configuration's order

	conducting bool
	over       chan struct{} // closed when no container is started any more
	isOver     bool
	awaits     string // what the main command waits for
	ending     *ending
}

type container struct {
	config  agentv1.ConfigContainer
	problem string
	tended  bool // tend was called
	called  bool // startEphemeral has it started
	began   bool // a run of it was seen to go on
	started bool // the controller said that it is up
	held    bool // it is not started again
}

// ending is an End that goes on.
type ending struct {
	deadline time.Time
	killed   []string
	done     chan struct{}
}

func (c *crew) tell() {
	close(c.news)
	c.news = make(chan struct{})
}

// take takes a configuration. What is new in it goes for a container's next run.
func (c *crew) take(configs []agentv1.ConfigContainer, started func(name string) bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, config := range configs {
		if one := c.find(config.Name); one != nil {
			one.config = config
		} else if !c.conducting || config.Kind == agentv1.KindEphemeral {
			c.all = append(c.all, &container{config: config, started: started(config.Name)})
		}
	}
}

func (c *crew) find(name string) *container {
	for _, one := range c.all {
		if one.config.Name == name {
			return one
		}
	}
	return nil
}

func (c *crew) waits() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.awaits
}

func (c *crew) ended() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.isOver
}

// checkContainers refuses names that are none: they become part of paths.
func checkContainers(all, ephemeral []agentv1.ConfigContainer) error {
	seen := map[string]bool{}
	for i, one := range slices.Concat(all, ephemeral) {
		if !ContainerName(one.Name) || seen[one.Name] {
			return fmt.Errorf("the configuration has a container with the name %q, which is none or is there twice", one.Name)
		}
		seen[one.Name] = true
		if len(one.Command) == 0 {
			return fmt.Errorf("the container %s has no command", one.Name)
		}
		kinds := []string{agentv1.KindInit, agentv1.KindSidecar, agentv1.KindApp}
		if i >= len(all) {
			kinds = []string{agentv1.KindEphemeral}
		}
		if !slices.Contains(kinds, one.Kind) {
			return fmt.Errorf("the container %s is of the kind %q, which this agent does not know", one.Name, one.Kind)
		}
	}
	return nil
}

// ContainerName says whether a name can be a container's.
func ContainerName(name string) bool {
	return name != "" && name[0] != '.' && !strings.ContainsAny(name, `/\`)
}

// ContainerDir is where the agent keeps what is of this boot about a container.
func ContainerDir(name string) string { return containersRun + "/" + name }

func startedFile(name string) string { return ContainerDir(name) + "/started" }

// ContainerWord is the file that a container has at its termination log.
func ContainerWord(name string) string {
	return agentv1.ContainersDir + "/" + name + "/termination-log"
}

// ContainerLogs is the directory of a container's logs.
func ContainerLogs(name string) string { return agentv1.ContainersDir + "/" + name + "/logs" }

// ReadContainer gives a container's configuration as its runs have it.
func ReadContainer(root, name string) (config agentv1.ConfigContainer, err error) {
	text, err := os.ReadFile(filepath.Join(root, ContainerDir(name), "container.json"))
	if err == nil {
		err = json.Unmarshal(text, &config)
	}
	return config, err
}

// ReadContainerRuns gives a container's runs of this boot.
func ReadContainerRuns(root, boot, name string) Runs {
	return readRuns(filepath.Join(root, ContainerDir(name), "runs.json"), boot)
}

// KeepContainer writes them down, as a container's.
func (r *Runs) KeepContainer(root, name string) error {
	return r.keep(filepath.Join(root, ContainerDir(name), "runs.json"))
}

// Ending says whether the pod ends, so that no container is to be started any more.
func Ending(root, boot string) bool { return marked(root, endFile, boot) }

// AwaitsContainers says whether the main command must wait for the pod's init containers. The machine has the places
// where their disks are mounted, also when its agent has not been told of them yet.
func AwaitsContainers(root, boot string) bool {
	entries, err := os.ReadDir(filepath.Join(root, agentv1.ContainersDir))
	return err == nil && len(entries) > 0 && !marked(root, initializedFile, boot)
}

func (s *Server) containerRuns(name string) Runs {
	return ReadContainerRuns(s.root, s.system.BootID(), name)
}

// runsOf gives the runs of a container, the main one's for an empty name.
func (s *Server) runsOf(name string) Runs {
	if name == "" {
		return s.runs()
	}
	return s.containerRuns(name)
}

// shareNames gives the containers those of the pod's names that are given. They have the files themselves mounted, so these are written over
// and never replaced.
func (s *Server) shareNames(names map[string][]byte) error {
	var failed []error
	for name, text := range names {
		path := s.path(namesDir + "/" + name)
		if was, err := os.ReadFile(path); err == nil && string(was) == string(text) {
			continue
		}
		failed = append(failed, os.MkdirAll(filepath.Dir(path), 0o755), os.WriteFile(path, text, 0o644), os.Chmod(path, 0o644))
	}
	return errors.Join(failed...)
}

// assemble has the containers started, once the pod has its volumes and its names, and says whether the main command
// may start as well. The server's lock is held.
func (s *Server) assemble() bool {
	s.crew.mu.Lock()
	defer s.crew.mu.Unlock()
	passed := marked(s.root, initializedFile, s.system.BootID())
	if !s.crew.conducting {
		s.crew.conducting = true
		if !passed {
			s.crew.awaits = "the containers of the pod are not started yet"
		}
		s.crew.work.Go(func() { s.conduct(passed) })
	}
	return passed
}

func (s *Server) makeCgroups() {
	s.crew.cgroups.Do(func() {
		if err := s.system.MakeCgroups(); err != nil {
			s.warn("the containers run without limits", err)
		}
	})
}

// startEphemeral starts the ephemeral containers that are new. The server's lock is held.
func (s *Server) startEphemeral() {
	s.crew.mu.Lock()
	defer s.crew.mu.Unlock()
	for _, one := range s.crew.all {
		if one.config.Kind == agentv1.KindEphemeral && !one.called {
			one.called = true
			s.crew.work.Go(func() {
				s.makeCgroups()
				s.tend(one)
			})
		}
	}
}

// begunFile is on the container's place on the root disk, and has the boot in which an ephemeral container was started.
func begunFile(name string) string { return agentv1.ContainersDir + "/" + name + "/begun" }

// ranBefore says whether an ephemeral container was started in another boot of the machine. It is not started again.
func (s *Server) ranBefore(name string) bool {
	boot, err := os.ReadFile(s.path(begunFile(name)))
	return err == nil && string(boot) != s.system.BootID()
}

// conduct starts the containers in Kubernetes' order: init containers one after the other, each when the one before is
// done, a sidecar among them when the one before is, and then the others. An agent before this one may have done a
// part of it, or all (passed).
func (s *Server) conduct(passed bool) {
	s.makeCgroups()
	s.crew.mu.Lock()
	all := slices.Clone(s.crew.all)
	s.crew.mu.Unlock()

	if Ending(s.root, s.system.BootID()) {
		s.stopStarting()
		return
	}
	s.awaitServices()
	if !passed {
		// What came before a container that failed may still run, and must not be started again now.
		for _, one := range all {
			config, _ := s.crew.look(one)
			if runs := s.containerRuns(config.Name); config.Kind == agentv1.KindInit && len(runs.Last) > 0 {
				if last := runs.Last[len(runs.Last)-1]; last.Ended != 0 && last.Code != 0 && !again(config, last) {
					s.fail(config.Name)
					return
				}
			}
		}
	}
	for _, one := range all {
		config, _ := s.crew.look(one)
		switch {
		case config.Kind == agentv1.KindSidecar:
			s.await("the sidecar "+config.Name+" to start", passed)
			s.crew.work.Go(func() { s.tend(one) })
			if !passed && !s.awaitStart(one) {
				return
			}
		case config.Kind == agentv1.KindInit && !passed:
			s.await("the init container "+config.Name, passed)
			if well := s.tend(one); s.life.Err() != nil || s.crew.ended() {
				return
			} else if !well {
				s.fail(config.Name)
				return
			}
		}
	}
	if s.crew.ended() {
		return
	}
	if !passed {
		if err := put(s.path(initializedFile), []byte(s.system.BootID()), 0o644); err != nil {
			s.warn("that the init containers are done could not be kept", err)
		}
		s.await("", passed)
		s.mu.Lock()
		s.settle()
		s.mu.Unlock()
	}
	for _, one := range all {
		if config, _ := s.crew.look(one); config.Kind == agentv1.KindApp {
			s.crew.work.Go(func() { s.tend(one) })
		}
	}
}

// await says what the main command waits for.
func (s *Server) await(what string, passed bool) {
	if passed {
		return
	}
	if what != "" {
		what = "the pod waits for " + what
	}
	s.crew.mu.Lock()
	s.crew.awaits = what
	s.crew.mu.Unlock()
}

// look gives a container's configuration, and whether it is up for what waits for it.
func (c *crew) look(one *container) (config agentv1.ConfigContainer, up bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return one.config, one.began && (one.started || !one.config.AwaitsStart)
}

func (s *Server) awaitServices() {
	late := time.Now().Add(servicesTime)
	for time.Now().Before(late) {
		s.mu.Lock()
		served := s.served || s.config.Cluster.ServiceCIDR == ""
		s.mu.Unlock()
		if served || !s.rest(5*time.Millisecond) {
			return
		}
	}
}

// awaitStart waits until a sidecar is up. It says whether what comes after it is to start.
func (s *Server) awaitStart(one *container) bool {
	for {
		s.crew.mu.Lock()
		news, over := s.crew.news, s.crew.isOver
		s.crew.mu.Unlock()
		if _, up := s.crew.look(one); over || up {
			return !over
		}
		select {
		case <-news:
		case <-s.life.Done():
			return false
		}
	}
}

// rest waits, unless the pod ends or the agent does. It says whether it did.
func (s *Server) rest(wait time.Duration) bool {
	late := time.NewTimer(wait)
	defer late.Stop()
	select {
	case <-late.C:
		return true
	case <-s.crew.over:
	case <-s.life.Done():
	}
	return false
}

// again says whether a container is started again after a run.
func again(config agentv1.ConfigContainer, last Run) bool {
	switch {
	case config.Kind == agentv1.KindSidecar:
		return true
	case config.Restart == agentv1.RestartNever, config.Kind == agentv1.KindEphemeral:
		return false
	case config.Kind == agentv1.KindInit, config.Restart == agentv1.RestartOnFailure:
		return last.Code != 0
	}
	return true
}

// isAgain says whether a container is started again for the controller's sake: see Kill.
func (s *Server) isAgain(config agentv1.ConfigContainer, last Run) bool {
	return config.Restart != agentv1.RestartNever && config.Kind != agentv1.KindInit && config.Kind != agentv1.KindEphemeral && Again(s.root, s.system.BootID(), config.Name, last)
}

// tend starts a container, and starts it again, until it is not to be any more or the pod ends. It says whether the
// last run ended well. A run that an agent before this one started goes on.
func (s *Server) tend(one *container) bool {
	s.crew.mu.Lock()
	if one.tended {
		s.crew.mu.Unlock()
		return false
	}
	one.tended = true
	name := one.config.Name
	s.crew.mu.Unlock()
	for {
		if runs := s.containerRuns(name); len(runs.Last) > 0 {
			_, going := runs.going()
			s.note(func() { one.began = one.began || going })
		}
		if err := s.system.AwaitShim(s.life, name); s.life.Err() != nil {
			return false
		} else if err != nil {
			s.note(func() { one.problem = err.Error() })
			if !s.rest(volumeRetry) && s.life.Err() != nil {
				return false
			}
			if !s.crew.ended() {
				continue
			}
		}
		config, _ := s.crew.look(one)
		runs := s.containerRuns(name)
		if _, going := runs.going(); going {
			// Its shim was killed, and could not say how the run ended.
			if err := s.system.KillContainer(name); err != nil {
				s.log.Warn("what is left of a container could not be killed", "container", name, "error", err)
			}
			runs.End(time.Now(), 137, 9, "the process that ran the container was killed")
			s.keepContainer(&runs, name)
		}
		var last Run
		if len(runs.Last) > 0 {
			last = runs.Last[len(runs.Last)-1]
		}
		if !runs.Held && (s.crew.ended() || last.Started == 0 && config.Kind == agentv1.KindEphemeral && s.ranBefore(name) || last.Started != 0 && !again(config, last) && !s.isAgain(config, last)) {
			runs.Held = true
			s.keepContainer(&runs, name)
			s.log.Info("a container has ended", "container", name, "exit", last.Code, "runs", runs.Total)
		}
		if runs.Held {
			s.note(func() { one.held, one.problem = true, "" })
			return last.Started != 0 && last.Code == 0
		}
		s.note(nil) // the run before has ended
		if wait := runs.Wait(time.Now()); wait > 0 && !s.rest(wait) {
			continue
		}
		err := s.ready(config)
		if err == nil && s.crew.ended() {
			continue
		}
		if err == nil {
			s.log.Info("starts a container", "container", name, "kind", config.Kind, "run", runs.Total+1)
			if config.Kind == agentv1.KindEphemeral {
				err = put(s.path(begunFile(name)), []byte(s.system.BootID()), 0o600)
			}
		}
		if err == nil {
			err = s.system.StartShim(s.life, name)
		}
		if err == nil && s.containerRuns(name).Total == runs.Total {
			err = errors.New("the process that was to run it ended at once")
		}
		s.note(func() {
			one.problem = ""
			if err != nil {
				one.problem = err.Error()
			}
		})
		if err != nil {
			s.log.Warn("a container could not be made ready", "container", name, "error", err)
			s.rest(volumeRetry)
		}
	}
}

// note changes what is known of the containers, and tells those who wait for it.
func (s *Server) note(change func()) {
	s.crew.mu.Lock()
	defer s.crew.mu.Unlock()
	if change != nil {
		change()
	}
	s.crew.tell()
}

func (s *Server) keepContainer(runs *Runs, name string) {
	if err := runs.KeepContainer(s.root, name); err != nil {
		s.warn("how a container ends cannot be kept", err)
	}
}

// ready makes what a container's next run needs.
func (s *Server) ready(config agentv1.ConfigContainer) error {
	for name, file := range config.SecretEnv {
		if info, err := os.Stat(s.path(file)); err != nil {
			return fmt.Errorf("the value of its variable %s is not there: %w", name, err)
		} else if info.IsDir() {
			return fmt.Errorf("the value of its variable %s is a directory", name)
		}
	}
	config.Binds = slices.Clone(config.Binds)
	slices.SortStableFunc(config.Binds, func(a, b agentv1.ConfigBind) int { return strings.Compare(a.Path, b.Path) }) // one inside another goes on top of it
	dir := s.path(ContainerDir(config.Name))
	text, err := json.Marshal(config)
	// Its variables can say what is nobody's business.
	err = errors.Join(err, os.MkdirAll(dir, 0o700), os.Chmod(filepath.Dir(dir), 0o700), put(filepath.Join(dir, "container.json"), text, 0o600))
	if err == nil && config.TerminationLog != "" {
		err = openToAll(s.path(ContainerWord(config.Name)))
	}
	if err != nil {
		return err
	}
	if err := s.system.LimitContainer(config.Name, config.MemoryBytes, config.CPUMillis); err != nil {
		s.warn("the container "+config.Name+" runs without its limits", err)
	}
	return s.system.PrepareContainer(config)
}

// stopStarting has no container started any more. Those that nothing was done for yet are held as they are.
func (s *Server) stopStarting() {
	s.crew.mu.Lock()
	defer s.crew.mu.Unlock()
	if s.crew.isOver {
		return
	}
	s.crew.isOver = true
	close(s.crew.over)
	s.crew.tell()
	for _, one := range s.crew.all {
		if !one.tended {
			s.crew.work.Go(func() { s.tend(one) })
		}
	}
}

// fail is for an init container that failed and is not started again. Nothing after it starts, the main command
// neither, and the sidecars before it end.
func (s *Server) fail(name string) {
	s.log.Warn("the pod failed", "container", name)
	s.crew.mu.Lock()
	s.crew.awaits = "the init container " + name + " failed"
	s.crew.mu.Unlock()
	s.stopStarting()
	end := time.Now().Add(failedGrace)
	s.finishSidecars(func() time.Time { return end }, func(string) {})
}

// goes gives a container's run that goes on, the main one's for an empty name.
func (s *Server) goes(name string) (Run, bool) {
	runs := s.runsOf(name)
	return runs.going()
}

// stopRun ends a container's run, and says whether it had to be killed. An empty name is the main one. When only is not
// 0 the run is ended only if it began then.
func (s *Server) stopRun(name, signal string, only int64, deadline func() time.Time) (killed bool) {
	run, goes := s.goes(name)
	if !goes || only != 0 && run.Started != only {
		return false
	}
	if err := s.system.SignalContainer(name, signal); err != nil {
		s.log.Warn("a container did not get its stop signal", "container", name, "error", err)
	}
	var last time.Time
	for {
		if now, goes := s.goes(name); !goes || now.Started != run.Started {
			return killed
		}
		if now := time.Now(); now.After(deadline().Add(killTime)) {
			s.warn("a container could not be killed", errors.New(name))
			return true
		} else if !now.Before(deadline()) && now.Sub(last) > killAgain {
			if err := s.system.KillContainer(name); err != nil {
				s.log.Warn("a container was not killed", "container", name, "error", err)
			}
			last, killed = now, true
		}
		select {
		case <-time.After(lookAtEnd):
		case <-s.life.Done():
			return killed
		}
	}
}

// finish ends a container that is not started any more.
func (s *Server) finish(one *container, deadline func() time.Time, killed func(string)) {
	for {
		config, _ := s.crew.look(one)
		if s.stopRun(config.Name, config.StopSignal, 0, deadline) {
			killed(config.Name)
		}
		s.crew.mu.Lock()
		held := one.held
		s.crew.mu.Unlock()
		if held || time.Now().After(deadline().Add(killTime)) {
			return
		}
		select {
		case <-time.After(lookAtEnd):
		case <-s.life.Done():
			return
		}
	}
}

// finishSidecars ends them one after the other, the last one first.
func (s *Server) finishSidecars(deadline func() time.Time, killed func(string)) {
	s.crew.mu.Lock()
	all := slices.Clone(s.crew.all)
	s.crew.mu.Unlock()
	for _, one := range slices.Backward(all) {
		if config, _ := s.crew.look(one); config.Kind == agentv1.KindSidecar {
			s.finish(one, deadline, killed)
		}
	}
}

// finishMain ends the main command. Its shim sees that the pod ends, and holds the machine.
func (s *Server) finishMain(deadline func() time.Time, killed func(string)) {
	name, signal := s.main()
	for quiet := time.Now(); time.Since(quiet) < quietTime; {
		if runs := s.runs(); runs.Held {
			return
		} else if _, goes := runs.going(); goes {
			if s.stopRun("", signal, 0, deadline) {
				killed(name)
			}
			if time.Now().After(deadline().Add(killTime)) {
				return
			}
			quiet = time.Now()
		}
		select {
		case <-time.After(lookAtEnd):
		case <-s.life.Done():
			return
		}
	}
}

// main gives the main container's name, when it is known, and its stop signal.
func (s *Server) main() (name, signal string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.config == nil {
		return "", ""
	}
	if s.config.Main == nil {
		return "", s.config.StopSignal
	}
	return s.config.Main.Name, s.config.Main.StopSignal
}

// End ends the pod's containers. Called again, also of another agent, it waits for the same end, which a shorter grace
// brings nearer.
func (s *Server) End(ctx context.Context, request *agentv1.EndRequest) (*agentv1.EndAnswer, error) {
	s.mu.Lock()
	err := s.allowed(request.GetToken())
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	deadline := time.Now().Add(time.Duration(request.GetGraceMs()) * time.Millisecond)
	s.crew.mu.Lock()
	end := s.crew.ending
	if end == nil {
		// The shims look for it, and an agent after this one.
		if err := put(s.path(endFile), []byte(s.system.BootID()), 0o644); err != nil {
			s.crew.mu.Unlock()
			return nil, status.Errorf(codes.Internal, "that the pod ends could not be kept: %v", err)
		}
		end = &ending{deadline: deadline, done: make(chan struct{})}
		s.crew.ending = end
		s.crew.work.Go(func() { s.finishAll(end) })
	} else if deadline.Before(end.deadline) {
		end.deadline = deadline
	}
	s.crew.mu.Unlock()
	select {
	case <-end.done:
		return &agentv1.EndAnswer{Killed: end.killed}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

const (
	// followersTime is how long those who follow a container's log get to read its last lines, and sentTime is for what
	// they have read to leave the machine.
	followersTime, sentTime = 500 * time.Millisecond, 50 * time.Millisecond
)

// lastLines waits for those who follow the log of a container that has ended. The machine is stopped after it.
func (s *Server) lastLines(all []*container) {
	until := time.Now().Add(followersTime)
	waited := false
	for _, one := range all {
		config, _ := s.crew.look(one)
		for s.system.Followed(s.path(ContainerLogs(config.Name))) && time.Now().Before(until) {
			waited = true
			time.Sleep(10 * time.Millisecond)
		}
	}
	if waited {
		time.Sleep(sentTime)
	}
}

func (s *Server) finishAll(end *ending) {
	s.log.Info("the pod ends")
	s.stopStarting()
	deadline := func() time.Time {
		s.crew.mu.Lock()
		defer s.crew.mu.Unlock()
		return end.deadline
	}
	killed := func(name string) {
		s.crew.mu.Lock()
		defer s.crew.mu.Unlock()
		if !slices.Contains(end.killed, name) {
			end.killed = append(end.killed, name)
		}
	}
	s.crew.mu.Lock()
	all := slices.Clone(s.crew.all)
	s.crew.mu.Unlock()
	var together sync.WaitGroup
	together.Go(func() { s.finishMain(deadline, killed) })
	for _, one := range all {
		if config, _ := s.crew.look(one); config.Kind != agentv1.KindSidecar {
			together.Go(func() { s.finish(one, deadline, killed) })
		}
	}
	together.Wait()
	s.finishSidecars(deadline, killed)
	s.lastLines(all)
	if s.life.Err() == nil {
		close(end.done)
	}
}

// Kill ends the run of one container.
func (s *Server) Kill(ctx context.Context, request *agentv1.KillRequest) (*agentv1.ContainerAnswer, error) {
	s.mu.Lock()
	err := s.allowed(request.GetToken())
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	name := request.GetName()
	main, signal := s.main()
	if name == main {
		name = ""
	}
	if name != "" {
		s.crew.mu.Lock()
		one := s.crew.find(name)
		s.crew.mu.Unlock()
		if one == nil {
			return nil, status.Errorf(codes.NotFound, "the pod has no container %q", name)
		}
		config, _ := s.crew.look(one)
		signal = config.StopSignal
	}
	deadline := time.Now().Add(time.Duration(request.GetGraceMs()) * time.Millisecond)
	run, goes := s.goes(name)
	only := request.GetStartedUnixMs()
	if only == 0 {
		only = run.Started
	}
	if request.GetAgain() && goes && run.Started == only {
		// Before the signal: it can end at once.
		if err := s.keepAgain(name, run); err != nil {
			return nil, status.Errorf(codes.Internal, "that it is started again could not be kept: %v", err)
		}
	}
	done := make(chan struct{})
	s.crew.work.Go(func() { // also when the caller goes away
		defer close(done)
		s.stopRun(name, signal, only, func() time.Time { return deadline })
	})
	select {
	case <-done:
		answer := &agentv1.ContainerAnswer{}
		if name == "" {
			answer.Left = s.mainLeft(only)
		}
		return answer, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Started takes the controller's word that a sidecar is up.
func (s *Server) Started(_ context.Context, request *agentv1.ContainerRequest) (*agentv1.ContainerAnswer, error) {
	s.mu.Lock()
	err := s.allowed(request.GetToken())
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	name := request.GetName()
	s.crew.mu.Lock()
	one := s.crew.find(name)
	s.crew.mu.Unlock()
	if one == nil {
		return nil, status.Errorf(codes.NotFound, "the pod has no container %q besides the main one", name)
	}
	if _, goes := s.goes(name); !goes {
		return nil, status.Errorf(codes.FailedPrecondition, "the container %s does not run now", name)
	}
	if err := put(s.path(startedFile(name)), []byte(s.system.BootID()), 0o600); err != nil {
		s.warn("that a sidecar is up could not be kept", err)
	}
	s.note(func() { one.began, one.started = true, true })
	return &agentv1.ContainerAnswer{}, nil
}

// tellContainers puts what is known of the containers into the pod's status.
func (s *Server) tellContainers(answer *agentv1.PodStatus) {
	s.crew.mu.Lock()
	for _, one := range s.crew.all {
		runs := s.containerRuns(one.config.Name)
		answer.Containers = append(answer.Containers, &agentv1.Container{
			Name: one.config.Name, Restarts: max(runs.Total, 1) - 1, Runs: told(runs), Held: one.held || runs.Held, Problem: one.problem,
		})
	}
	s.crew.mu.Unlock()
	answer.RunsDigest = digest(answer)
}

// digest is another one whenever a container has started, has ended, is held or has a problem.
func digest(of *agentv1.PodStatus) string {
	hash := sha256.New()
	add := func(name string, restarts uint32, runs []*agentv1.Run, held bool, problem string) {
		var started, ended int64
		if len(runs) > 0 {
			started, ended = runs[len(runs)-1].GetStartedUnixMs(), runs[len(runs)-1].GetEndedUnixMs()
		}
		fmt.Fprintf(hash, "%q %d %d %d %d %v %q\n", name, restarts, len(runs), started, ended, held, problem)
	}
	add("", of.GetMainRestarts(), of.GetRuns(), of.GetMainHeld(), "")
	for _, one := range of.GetContainers() {
		add(one.GetName(), one.GetRestarts(), one.GetRuns(), one.GetHeld(), one.GetProblem())
	}
	return hex.EncodeToString(hash.Sum(nil)[:8])
}

func (s *Server) awaitDigest(ctx context.Context, known string) (*agentv1.AwaitRunAnswer, error) {
	late := time.NewTimer(awaitTime)
	defer late.Stop()
	for {
		s.crew.mu.Lock()
		news := s.crew.news
		s.crew.mu.Unlock()
		now := &agentv1.PodStatus{}
		s.tellRuns(now)
		s.tellContainers(now)
		if now.GetRunsDigest() != known {
			return &agentv1.AwaitRunAnswer{Changed: true}, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-late.C:
			return &agentv1.AwaitRunAnswer{}, nil
		case <-news:
		case <-time.After(lookEvery): // for the main one, whose shim tells nobody
		}
	}
}

func (s *Server) containerStats() (all []*agentv1.ContainerStats) {
	s.crew.mu.Lock()
	defer s.crew.mu.Unlock()
	for _, one := range s.crew.all {
		if use, err := s.system.ContainerUse(one.config.Name); err == nil {
			all = append(all, &agentv1.ContainerStats{
				Name: one.config.Name, CpuUsageCoreNanoseconds: use.CPUNanoseconds,
				MemoryWorkingSetBytes: use.WorkingSet, MemoryUsageBytes: use.Memory, MemoryRssBytes: use.RSS,
			})
		}
	}
	return all
}
