package proc

import (
	"os/exec"
	"runtime"
	"sync"
	"syscall"
)

// starts takes what is to be started. The kernel sends the signal when the thread that started a process ends,
// not when the whole of this process does, so one thread that never ends starts them all.
var starts = sync.OnceValue(func() chan<- func() {
	todo := make(chan func())
	go func() {
		runtime.LockOSThread()
		for do := range todo {
			do()
		}
	}()
	return todo
})

func start(cmd *exec.Cmd) error {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.Pdeathsig = syscall.SIGKILL
	started := make(chan error)
	starts() <- func() { started <- cmd.Start() }
	return <-started
}
