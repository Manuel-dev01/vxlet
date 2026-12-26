package guest

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"path/filepath"
	"time"

	"golang.org/x/sys/unix"
)

const (
	// lookPause is the least time between two looks, so that who writes again and again costs little.
	lookPause = 50 * time.Millisecond
	// lookAgain is when a fork that has no identity yet is looked at again.
	lookAgain = 500 * time.Millisecond
)

// KeepNames has the machine keep its pod's host name and /etc/resolv.conf until ctx ends. The kernel says when one of
// them changes, so it does nothing meanwhile.
func (s *Server) KeepNames(ctx context.Context) {
	if err := s.watchNames(ctx); err != nil {
		s.warn("the pod's host name and DNS are not watched, and a live move can take them away", err)
	}
}

func (s *Server) watchNames(ctx context.Context) error {
	events, err := unix.InotifyInit1(unix.IN_CLOEXEC | unix.IN_NONBLOCK)
	if err != nil {
		return fmt.Errorf("inotify: %w", err)
	}
	defer unix.Close(events)
	// The directory, since a watch of the file would stay with the one that init replaces.
	if _, err := unix.InotifyAddWatch(events, s.path(filepath.Dir(resolvConfFile)), unix.IN_CLOSE_WRITE|unix.IN_MOVED_TO|unix.IN_MOVED_FROM|unix.IN_DELETE); err != nil {
		return fmt.Errorf("watch /etc: %w", err)
	}
	// Not with os.Open: Go would wait for the file as well, and the kernel tells of a change only once for each open file.
	hostname, err := unix.Open(hostnameFile, unix.O_RDONLY|unix.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("open %s: %w", hostnameFile, err)
	}
	defer unix.Close(hostname)
	end, err := unix.Eventfd(0, unix.EFD_CLOEXEC|unix.EFD_NONBLOCK)
	if err != nil {
		return fmt.Errorf("eventfd: %w", err)
	}
	defer unix.Close(end)
	ended := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(ended)
		_, _ = unix.Write(end, binary.NativeEndian.AppendUint64(nil, 1))
	})
	defer func() {
		if !stop() {
			<-ended // or it would write to a descriptor that is somebody else's by then
		}
	}()

	for changed := true; ; { // something may have changed before the watch began
		wait := -1
		if changed && !s.keepNames() {
			wait = int(lookAgain.Milliseconds())
		} else if changed {
			time.Sleep(lookPause)
		}
		// The kernel's file can always be read, and says with POLLPRI that the name is another one.
		on := []unix.PollFd{{Fd: int32(events), Events: unix.POLLIN}, {Fd: int32(hostname), Events: unix.POLLPRI}, {Fd: int32(end), Events: unix.POLLIN}}
		n, err := unix.Poll(on, wait)
		if errors.Is(err, unix.EINTR) {
			changed = wait >= 0
			continue
		}
		if err != nil {
			return fmt.Errorf("poll: %w", err)
		}
		if on[2].Revents != 0 {
			return nil
		}
		changed = n == 0 || on[1].Revents != 0
		if on[0].Revents != 0 {
			is, err := readEvents(events, filepath.Base(resolvConfFile))
			if err != nil {
				return err
			}
			changed = changed || is
		}
	}
}

// readEvents takes the events that have come, and says whether one is of a file with this name.
func readEvents(events int, name string) (is bool, err error) {
	buffer := make([]byte, 16<<10)
	for {
		n, err := unix.Read(events, buffer)
		switch {
		case errors.Is(err, unix.EAGAIN):
			return is, nil
		case errors.Is(err, unix.EINTR):
			continue
		case err != nil:
			return false, fmt.Errorf("read of inotify: %w", err)
		}
		for rest := buffer[:n]; len(rest) >= unix.SizeofInotifyEvent; {
			mask, size := binary.NativeEndian.Uint32(rest[4:]), int(binary.NativeEndian.Uint32(rest[12:]))
			of := bytes.TrimRight(rest[unix.SizeofInotifyEvent:unix.SizeofInotifyEvent+size], "\x00")
			// When there were too many, one of the file can be among those that are lost.
			is = is || string(of) == name || mask&unix.IN_Q_OVERFLOW != 0
			rest = rest[unix.SizeofInotifyEvent+size:]
		}
	}
}
