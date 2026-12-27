package provider

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/types"

	"github.com/Manuel-dev01/vxlet/internal/inside"
	"github.com/Manuel-dev01/vxlet/internal/mapping"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

const (
	logSuffix = ".log"
	// keepLogTime is how long the log of a machine that is to stop may take. The pod's end waits for it.
	keepLogTime = 10 * time.Second
	// killLogTime is the same for a container that is killed, which may hang with all that is around it.
	killLogTime = 3 * time.Second
	// maxKeeping is how many logs are read at a time. Each is held in memory, 10 MiB at the most.
	maxKeeping = 4
)

// logPath is where the log of a container is kept once it has ended for good, or empty when none are. The main
// container has no name here.
func (p *Provider) logPath(uid types.UID, container string) string {
	if p.LogDir == "" || uid == "" || filepath.Base(string(uid)) != string(uid) {
		return ""
	}
	if container != "" {
		container = "." + filepath.Base(container)
	}
	return filepath.Join(p.LogDir, string(uid)+container+logSuffix)
}

// keepLog keeps the log of a machine that is about to be stopped, once, and says whether there is no more to do for it.
func (w *worker) keepLog(ctx context.Context, machine *clusterpb.Placed, most time.Duration) (done bool) {
	path := w.p.logPath(w.uid, "")
	if w.logged || path == "" || machine.GetPhase() != modelpb.Phase_PHASE_RUNNING {
		return true
	}
	ctx, cancel := context.WithTimeout(ctx, most)
	defer cancel()
	select {
	case w.p.keeping <- struct{}{}:
		defer func() { <-w.p.keeping }()
	case <-ctx.Done():
		return false
	}
	if err := w.p.streams.KeepLog(ctx, machine.GetId(), path); err != nil {
		w.log.Warn("the container's log could not be kept", "error", err)
		return false
	}
	pod := w.pod()
	for _, container := range slices.Concat(mapping.Besides(pod), mapping.Ephemerals(pod)) {
		if err := w.p.streams.Of(container.Name).KeepLog(ctx, machine.GetId(), w.p.logPath(w.uid, container.Name)); err != nil {
			w.log.Warn("a container's log could not be kept", "container", container.Name, "error", err) // it may never have run
		}
	}
	w.logged = true
	return true
}

// dropLog removes the logs of a pod that is gone.
func (p *Provider) dropLog(uid types.UID) { p.dropLogBut(uid, "") }

// dropLogBut removes the logs of a pod but for one of them.
func (p *Provider) dropLogBut(uid types.UID, stays string) {
	path := p.logPath(uid, "")
	if path == "" {
		return
	}
	more, _ := filepath.Glob(p.logPath(uid, "*"))
	for _, path := range append(more, path) {
		if path == stays {
			continue
		}
		if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
			p.Log.Warn("the log of a pod could not be removed", "uid", uid, "error", err)
		}
	}
}

func modified(file fs.DirEntry) time.Time {
	info, err := file.Info()
	if err != nil {
		return time.Now()
	}
	return info.ModTime()
}

// dropLogs removes the logs of pods that went while no controller ran. The pods have to be known.
func (p *Provider) dropLogs() {
	if p.LogDir == "" {
		return
	}
	entries, _ := os.ReadDir(p.LogDir)
	for _, one := range entries {
		if strings.HasPrefix(one.Name(), inside.LogDraft) && p.began.After(modified(one)) {
			_ = os.Remove(filepath.Join(p.LogDir, one.Name())) // its writer was killed
			continue
		}
		uid, is := strings.CutSuffix(one.Name(), logSuffix)
		uid, _, _ = strings.Cut(uid, ".")
		if !is {
			continue
		}
		p.mu.Lock()
		known := p.pods[types.UID(uid)] != nil
		p.mu.Unlock()
		if !known {
			p.dropLog(types.UID(uid))
		}
	}
}
