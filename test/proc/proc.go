// Package proc starts the processes of a test, which end with it however it ends: also when it panics, runs
// out of time or is killed, and none of its own code runs any more.
package proc

import "os/exec"

// Start is cmd.Start for a process that does not outlive this one. On other systems than Linux and Windows it
// may.
func Start(cmd *exec.Cmd) error { return start(cmd) }

// Kill ends a process that Start started, with no chance to clean up, and waits until it is gone. It does no
// harm to one that has ended.
func Kill(cmd *exec.Cmd, ended <-chan struct{}) {
	_ = cmd.Process.Kill()
	<-ended
}
