package proc

import (
	"errors"
	"fmt"
	"os/exec"
	"sync"
	"unsafe"

	"golang.org/x/sys/windows"
)

// job ends the processes in it when its last handle is closed, which Windows does when this process ends.
var job = sync.OnceValues(func() (windows.Handle, error) {
	made, err := windows.CreateJobObject(nil, nil)
	if err != nil {
		return 0, err
	}
	limits := windows.JOBOBJECT_EXTENDED_LIMIT_INFORMATION{BasicLimitInformation: windows.JOBOBJECT_BASIC_LIMIT_INFORMATION{
		LimitFlags: windows.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
	}}
	_, err = windows.SetInformationJobObject(made, windows.JobObjectExtendedLimitInformation, uintptr(unsafe.Pointer(&limits)), uint32(unsafe.Sizeof(limits)))
	return made, err
})

func start(cmd *exec.Cmd) error {
	into, err := job()
	if err != nil {
		return fmt.Errorf("a job object: %w", err)
	}
	if err := cmd.Start(); err != nil {
		return err
	}
	process, err := windows.OpenProcess(windows.PROCESS_SET_QUOTA|windows.PROCESS_TERMINATE, false, uint32(cmd.Process.Pid))
	if err == nil {
		err = windows.AssignProcessToJobObject(into, process)
		_ = windows.CloseHandle(process)
	}
	if err != nil {
		return errors.Join(fmt.Errorf("put %s in the job: %w", cmd.Path, err), cmd.Process.Kill(), cmd.Wait())
	}
	return nil
}
