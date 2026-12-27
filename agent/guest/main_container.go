package guest

import (
	"encoding/json"
	"os"
	"path/filepath"
	"time"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
)

const (
	// mainFile is how the main command's shim is to run it, for a pod with Config.Main.
	mainFile = RunDir + "/main.json"
	// givenFile says that the pod's volumes have its group.
	givenFile = RunDir + "/given"
)

// MainContainer is what the main command's shim does that init cannot.
type MainContainer struct {
	Boot      string                  `json:"boot"`
	Container agentv1.ConfigContainer `json:"container"`
	// Writable are places that can be written to in a root file system that can only be read otherwise. Not each of
	// them has a mount of its own.
	Writable []string `json:"writable,omitempty"`
}

// ReadMain gives how the main command is run, once the agent of this boot has said so.
func ReadMain(root, boot string) (main MainContainer, known bool) {
	text, err := os.ReadFile(filepath.Join(root, mainFile))
	return main, err == nil && json.Unmarshal(text, &main) == nil && main.Boot == boot
}

// keepMain says it to the shim.
func (s *Server) keepMain() {
	if s.config.Main == nil {
		return
	}
	main := MainContainer{Boot: s.system.BootID(), Container: *s.config.Main}
	for _, dir := range s.config.EmptyDirs {
		main.Writable = append(main.Writable, dir.Path)
	}
	for _, path := range []string{s.config.TerminationLog, s.config.Main.TerminationLog} {
		if path != "" {
			main.Writable = append(main.Writable, path)
		}
	}
	text, err := json.Marshal(main)
	if err == nil {
		err = put(s.path(mainFile), text, 0o600)
	}
	if err != nil {
		s.warn("the main command cannot be told how to run", err)
	}
}

// given gives the pod's volumes to its group, once in a boot, and says whether that is done. It goes on without the
// server's lock: there can be many files.
func (s *Server) given() bool {
	if s.config.FSGroup == nil || marked(s.root, givenFile, s.system.BootID()) {
		return true
	}
	if !s.giving {
		s.giving = true
		config := *s.config
		s.crew.work.Go(func() { s.giveVolumes(config) })
	}
	return false
}

func (s *Server) giveVolumes(config agentv1.Config) {
	var dirs []string
	for _, dir := range config.EmptyDirs {
		dirs = append(dirs, dir.Path)
	}
	for _, bind := range config.Binds {
		if bind.Disk && !bind.Image {
			dirs = append(dirs, bind.From)
		}
	}
	for _, container := range config.Containers {
		for _, bind := range container.Binds {
			if bind.Disk && !bind.Image {
				dirs = append(dirs, bind.From)
			}
		}
	}
	began, seen := time.Now(), map[string]bool{}
	for _, dir := range dirs {
		for !seen[dir] {
			err := s.system.GiveToGroup(s.path(dir), int(*config.FSGroup), config.FSGroupOnRootMismatch)
			if err == nil {
				seen[dir] = true
				continue
			}
			s.warn("a volume could not be given to the pod's group", err)
			s.mu.Lock()
			s.missing = "the volume at " + dir + " could not be given to the pod's group: " + err.Error()
			s.mu.Unlock()
			select {
			case <-time.After(volumeRetry):
			case <-s.life.Done():
				return
			}
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := put(s.path(givenFile), []byte(s.system.BootID()), 0o644); err != nil {
		s.warn("that the volumes have the pod's group could not be kept", err)
	}
	s.log.Info("the volumes have the pod's group", "volumes", len(seen), "took", time.Since(began))
	s.giving = false
	s.makeVolumes()
	s.settle()
}
