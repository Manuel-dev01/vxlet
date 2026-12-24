package guest

import (
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// startTime is how long StartShim waits for a run to begin.
const startTime = 10 * time.Second

// The files that a container's shim gets from the agent.
const (
	// ShimLock is held as long as the shim lives, also by an agent that starts later.
	ShimLock = 3
	// ShimTell is closed once the run goes on, or could not be started.
	ShimTell = 4
)

func openLock(name string) (*os.File, error) {
	dir := ContainerDir(name)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	return os.OpenFile(dir+"/lock", os.O_CREATE|os.O_RDWR, 0o600)
}

func lock(file *os.File, how int) error {
	for {
		if err := unix.Flock(int(file.Fd()), how); !errors.Is(err, unix.EINTR) {
			return err
		}
	}
}

// StartShim starts this program as the shim of one run. It is in a session of its own and does not end with the agent.
// The lock is taken here already and goes to the shim with its file, so there is no moment in which the run is on its
// way and nobody holds it.
func (Linux) StartShim(ctx context.Context, name string) error {
	held, err := openLock(name)
	if err != nil {
		return err
	}
	defer held.Close()
	if err := lock(held, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return errors.New("a run of it goes on already")
	}
	begun, tell, err := os.Pipe()
	if err != nil {
		return err
	}
	defer begun.Close()
	// Not the agent's own outputs: they end with the agent.
	said, err := os.OpenFile(ContainerDir(name)+"/shim.log", os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		tell.Close()
		return err
	}
	defer said.Close()
	shim := exec.Command("/proc/self/exe", ShimContainer, "--container="+name)
	shim.Dir, shim.Env = "/", []string{"PATH=" + Path}
	shim.Stdout, shim.Stderr = said, said
	shim.ExtraFiles = []*os.File{held, tell}
	shim.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	err = shim.Start()
	tell.Close()
	if err != nil {
		return err
	}
	go func() { _ = shim.Wait() }() // how it ended is in the runs
	over := make(chan struct{})
	go func() {
		_, _ = io.Copy(io.Discard, begun)
		close(over)
	}()
	select {
	case <-over:
	case <-ctx.Done():
	case <-time.After(startTime): // the run goes on by itself, whatever holds it up
	}
	return nil
}

// AwaitShim waits for the shim's lock.
func (Linux) AwaitShim(ctx context.Context, name string) error {
	file, err := openLock(name)
	if err != nil {
		return err
	}
	free := make(chan error, 1)
	go func() {
		defer file.Close()
		free <- lock(file, unix.LOCK_SH)
	}()
	select {
	case err := <-free:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// ContainerRuns says whether a run of a container goes on, by its shim's lock.
func ContainerRuns(name string) bool {
	file, err := openLock(name)
	if err != nil {
		return false
	}
	defer file.Close()
	return lock(file, unix.LOCK_SH|unix.LOCK_NB) != nil
}
