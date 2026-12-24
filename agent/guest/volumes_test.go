package guest

import (
	"os"
	"path/filepath"
	"testing"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
)

// hiding is a kernel in which a mount hides what was at its path, as in Linux.
type hiding struct{ *fake }

func (h hiding) MountEmpty(path, backing string, size int64) error {
	if err := os.Rename(path, path+".hidden"); err != nil {
		return err
	}
	if err := os.MkdirAll(path, 0o777); err != nil {
		return err
	}
	return h.fake.MountEmpty(path, backing, size)
}

// An emptyDir at /run (or /var/run, which is a link to it) is common with a read-only root and a user that is not
// root. The shim runs as that user and cannot make its directory itself.
func TestShimsDirectoryWithAnEmptyDirAtRun(t *testing.T) {
	p := newPod(t)
	p.Server = New(Options{System: hiding{p.kernel}, Root: p.root})
	config := configOf("source", sourceUID, "a", 1)
	config.Workdir = "/"
	config.EmptyDirs = []agentv1.ConfigEmptyDir{{Path: "/run", Memory: true}}
	p.configure(config)
	if _, err := os.Stat(filepath.Join(p.root, mainDir)); err != nil {
		t.Errorf("the shim has nowhere to keep its runs, so the pod is never ready (%q): %v", p.status().GetNotReady(), err)
	}
}
