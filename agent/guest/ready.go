package guest

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// WaitReady waits until the pod has its DNS and its Services, or until ctx ends, and says whether it
// has. The main command waits here, in the shim, so that its first connections do not fail.
func WaitReady(ctx context.Context, root, boot string) bool {
	for {
		if marked(root, readyFile, boot) {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(5 * time.Millisecond):
		}
	}
}

// Held says whether the main command must go on waiting, however long: a volume of the pod is not there,
// and Kubernetes starts no container without its volumes.
func Held(root, boot string) bool { return marked(root, heldFile, boot) }

// marked looks for a file of this boot. One of another boot is there when RunDir is on the disk, and says
// nothing.
func marked(root, name, boot string) bool {
	text, err := os.ReadFile(filepath.Join(root, name))
	return err == nil && strings.TrimSpace(string(text)) == boot
}
