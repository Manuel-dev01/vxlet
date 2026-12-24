// Package chaos has the controller kill itself at a named point, so that a test can show that another one
// goes on from there. In a normal run it does nothing.
//
// VXLET_CRASH_AT=fork.after-create:3 kills the process the third time that it gets to that point. Without a
// number it is the first time. Nothing is cleaned up, as when the machine under it loses its power.
package chaos

import (
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
)

// Variable is the environment variable that names the point.
const Variable = "VXLET_CRASH_AT"

// Points are the names that VXLET_CRASH_AT takes. Each says after or before which call of the API it is.
var Points = []string{
	"create.after-root-copy",      // Disk.Copy has answered
	"create.after-machine-create", // Machine.Create has answered, for a pod that starts from its image
	"create.before-status",        // the pod's new phase is known, and nobody was told
	"delete.after-stop",           // Machine.Stop has answered
	"delete.after-remove",         // Machine.Remove has answered
	"capture.after-capture",       // Machine.Capture has answered
	"capture.before-pin",          // the point is ready, and Point.Pin was not called
	"fork.after-create",           // Machine.Create has answered, for a pod that starts from a point
	"fork.after-services",         // Inside.Services has answered: the fork has its own configuration
	"table.mid-push",              // one agent took the Service table, and others may not have it
	"csi.after-disk-create",       // the disk of a volume or a snapshot was asked for
	"move.after-move-call",        // Machine.Move has answered
	"files.before-set",            // files that a machine is to have no more are gone, and Inside.Environment was not called
	"podfork.after-capture",       // Machine.Capture has answered, for a pod that starts from another that it names
}

// Mark begins the line that the process writes to its standard error before it kills itself. A process that was
// killed cannot be told from one that failed by its exit code alone, on Windows.
const Mark = "chaos: killed at "

type trap struct {
	name string
	left atomic.Int64
}

var set atomic.Pointer[trap]

// kill ends the process at once. A test has another.
var kill = func(name string) {
	_, _ = os.Stderr.WriteString(Mark + name + "\n")
	if self, err := os.FindProcess(os.Getpid()); err == nil {
		_ = self.Kill() // SIGKILL, and TerminateProcess on Windows
	}
	select {} // nothing more is done here until the process is gone
}

// FromEnv takes the point from the environment. A name that is not one of Points is an error, since a test
// that waits for it would show nothing.
func FromEnv() error { return arm(os.Getenv(Variable)) }

func arm(text string) error {
	if text == "" {
		set.Store(nil)
		return nil
	}
	name, nth, counted := strings.Cut(text, ":")
	if !slices.Contains(Points, name) {
		return fmt.Errorf("%s: there is no crash point %q; there are %s", Variable, name, strings.Join(Points, ", "))
	}
	times := int64(1)
	if counted {
		var err error
		if times, err = strconv.ParseInt(nth, 10, 32); err != nil || times < 1 {
			return fmt.Errorf("%s: %q is not how many times to get to %s: give a number from 1", Variable, nth, name)
		}
	}
	one := &trap{name: name}
	one.left.Store(times)
	set.Store(one)
	return nil
}

// At is a crash point. It costs one atomic load when no point is set.
func At(name string) {
	if one := set.Load(); one != nil && one.name == name && one.left.Add(-1) == 0 {
		kill(name)
	}
}
