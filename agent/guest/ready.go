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
		// A ready file of another boot says nothing: it is there when RunDir is on the disk.
		text, err := os.ReadFile(filepath.Join(root, readyFile))
		if err == nil && strings.TrimSpace(string(text)) == boot {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(5 * time.Millisecond):
		}
	}
}
