package provider

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/types"

	"github.com/Manuel-dev01/vxlet/internal/inside"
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

// logPath is where the log of a pod is kept once its container has ended for good, or empty when none are.
func (p *Provider) logPath(uid types.UID) string {
	if p.LogDir == "" || uid == "" || filepath.Base(string(uid)) != string(uid) {
		return ""
	}
	return filepath.Join(p.LogDir, string(uid)+logSuffix)
}

// keepLog keeps the log of a machine that is about to be stopped, once, and says whether there is no more to do for it.
func (w *worker) keepLog(ctx context.Context, machine *clusterpb.Placed, most time.Duration) (done bool) {
	path := w.p.logPath(w.uid)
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
	w.logged = true
	return true
}

// logAnew forgets the log that was kept of a container which runs again.
func (w *worker) logAnew() {
	w.logged, w.logTries = false, time.Time{}
	w.p.dropLog(w.uid)
}

// dropLog removes the log of a pod that is gone.
func (p *Provider) dropLog(uid types.UID) {
	if path := p.logPath(uid); path != "" {
		if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
			p.Log.Warn("the log of a pod that is gone could not be removed", "uid", uid, "error", err)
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
