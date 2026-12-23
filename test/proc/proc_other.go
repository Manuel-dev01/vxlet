//go:build !linux && !windows

package proc

import "os/exec"

func start(cmd *exec.Cmd) error { return cmd.Start() }
