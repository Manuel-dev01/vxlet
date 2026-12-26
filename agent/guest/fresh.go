package guest

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
)

// The main command is started again in the machine that it ran in, and what it had in memory is to be as in a new one:
// its processes are gone, and /tmp and /run have what they had before its first run. Its shim sees to both (Fresh). The
// agent tells it what is not the command's own there: see keepStays.
//
// /dev/shm stays, as in Kubernetes: it is the pod's, and all its containers have it. The disk stays as well.

const (
	// staysFile is what stays when the main command is started again.
	staysFile = RunDir + "/stays.json"
	// foundFile is what its shim found in /tmp and /run before the first run.
	foundFile = mainDir + "/found.json"
	// againFile is the run of the main command that is followed by another one however it ends.
	againFile = RunDir + "/again.json"
	// virtaxDir is init's.
	virtaxDir = "/run/virtax"
)

// stays is what the agent knows of what is not the main command's own.
type stays struct {
	Boot string `json:"boot"`
	// PIDs is the agent's PID namespace. Init has the main command in another one, where all processes are its own.
	PIDs string `json:"pids"`
	// Paths are the pod's volumes, and what else is no file of the command's.
	Paths []string `json:"paths"`
}

// keepStays says it to the shim. An emptyDir need not have a mount, so it cannot see by itself which places are one.
func (s *Server) keepStays() {
	now := stays{Boot: s.system.BootID()}
	now.PIDs, _ = os.Readlink("/proc/self/ns/pid")
	add := func(path string) {
		for _, one := range []string{path, s.real(path)} {
			if one != "" && !slices.Contains(now.Paths, one) {
				now.Paths = append(now.Paths, one)
			}
		}
	}
	for _, dir := range s.config.EmptyDirs {
		add(dir.Path)
	}
	for _, bind := range s.config.Binds {
		add(bind.Path)
	}
	for _, path := range s.config.Loose {
		add(path)
	}
	add(s.config.TerminationLog)
	if s.config.Main != nil {
		add(s.config.Main.TerminationLog)
	}
	text, err := json.Marshal(now)
	if err == nil {
		err = put(s.path(staysFile), text, 0o644)
	}
	if err != nil {
		s.warn("the main command cannot be started again in the machine", err)
	}
}

// followed is a run that another one is to follow.
type followed struct {
	Boot    string `json:"boot"`
	Started int64  `json:"started"`
}

func againOf(name string) string {
	if name == "" {
		return againFile
	}
	return ContainerDir(name) + "/again.json"
}

// keepAgain has a container started again after the run that goes on, also by an agent after this one.
func (s *Server) keepAgain(name string, run Run) error {
	text, err := json.Marshal(followed{s.system.BootID(), run.Started})
	if err != nil {
		return err
	}
	return put(s.path(againOf(name)), text, 0o644)
}

// Again says whether a container, the main one for an empty name, is started again after a run whatever its policy says
// of how it ended: the controller ended it, for a probe that failed.
func Again(root, boot, name string, run Run) bool {
	text, err := os.ReadFile(filepath.Join(root, againOf(name)))
	var of followed
	return err == nil && json.Unmarshal(text, &of) == nil && of == followed{boot, run.Started}
}

// mainLeft gives why the run of the main command that began then is not over for good, or nothing.
func (s *Server) mainLeft(started int64) string {
	runs := s.runs()
	if len(runs.Last) == 0 || runs.Last[len(runs.Last)-1].Started != started {
		return ""
	}
	if _, goes := runs.going(); goes {
		return "it does not end"
	}
	return runs.Left
}
