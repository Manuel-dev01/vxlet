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

	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

const (
	logSuffix = ".log"
	// keepLogTime is how long the log of a machine that is to stop may take. The pod's end waits for it.
	keepLogTime = 10 * time.Second
)

// logPath is where the log of a pod is kept once its container has ended for good, or empty when none are.
func (p *Provider) logPath(uid types.UID) string {
	if p.LogDir == "" || uid == "" || filepath.Base(string(uid)) != string(uid) {
		return ""
	}
	return filepath.Join(p.LogDir, string(uid)+logSuffix)
}

// keepLog keeps the log of a machine that is about to be stopped for good, once.
func (w *worker) keepLog(ctx context.Context, machine *clusterpb.Placed) {
	path := w.p.logPath(w.uid)
	if w.logged || path == "" || machine.GetPhase() != modelpb.Phase_PHASE_RUNNING {
		return
	}
	w.logged = true
	ctx, cancel := context.WithTimeout(ctx, keepLogTime)
	defer cancel()
	if err := w.p.streams.KeepLog(ctx, machine.GetId(), path); err != nil {
		w.log.Warn("the container's log could not be kept", "error", err)
	}
}

// dropLog removes the log of a pod that is gone.
func (p *Provider) dropLog(uid types.UID) {
	if path := p.logPath(uid); path != "" {
		if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
			p.Log.Warn("the log of a pod that is gone could not be removed", "uid", uid, "error", err)
		}
	}
}

// dropLogs removes the logs of pods that went while no controller ran. The pods have to be known.
func (p *Provider) dropLogs() {
	if p.LogDir == "" {
		return
	}
	entries, _ := os.ReadDir(p.LogDir)
	for _, one := range entries {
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
