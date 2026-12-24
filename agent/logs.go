//go:build linux

package main

import (
	"bufio"
	"bytes"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"

	"github.com/Manuel-dev01/vxlet/agent/guest"
)

const (
	// maxLine is the longest text of one line in a log. A longer one goes on in the next, as the kubelet has it.
	maxLine = 16 << 10
	// keepLogs is how many runs have their logs kept.
	keepLogs = 2
	// followEvery is how often a log that is followed is looked at.
	followEvery = 100 * time.Millisecond
	// olderPart is added to a log's name when it is full. There is one such part.
	olderPart = ".1"
)

// maxLogPart is how long a log gets before it is begun anew. It is a variable for the tests.
var maxLogPart int64 = 10 << 20

// runLog is the log of one run. Without one, as when the disk is full, what the container writes is read all the same:
// it must not wait for ever.
type runLog struct {
	path string

	mu   sync.Mutex
	file *os.File
	size int64
	torn bool // the last write failed, so there may be a part of a line
}

func logPath(dir string, run int) string { return filepath.Join(dir, strconv.Itoa(run)+".log") }

// logged gives the numbers of the runs that have a log, the newest at the end.
func logged(dir string) (runs []int) {
	entries, _ := os.ReadDir(dir)
	for _, entry := range entries {
		number, is := strings.CutSuffix(strings.TrimSuffix(entry.Name(), olderPart), ".log")
		if run, err := strconv.Atoi(number); is && err == nil && !slices.Contains(runs, run) {
			runs = append(runs, run)
		}
	}
	slices.Sort(runs)
	return runs
}

// openLog begins the log of the next run. The runs are counted by what is there, so they go on after a reboot.
func openLog(dir string) (*runLog, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	run, had := 1, logged(dir)
	if len(had) > 0 {
		run = had[len(had)-1] + 1
	}
	for _, old := range had[:max(0, len(had)-keepLogs+1)] {
		_ = os.Remove(logPath(dir, old))
		_ = os.Remove(logPath(dir, old) + olderPart)
	}
	log := &runLog{path: logPath(dir, run)}
	return log, log.open()
}

func (l *runLog) open() (err error) {
	l.size = 0
	l.file, err = os.OpenFile(l.path, os.O_CREATE|os.O_EXCL|os.O_APPEND|os.O_WRONLY, 0o640)
	return err
}

func (l *runLog) close() {
	if l != nil && l.file != nil {
		l.file.Close()
	}
}

// copy puts all that a stream has into the log, until it ends.
func (l *runLog) copy(from io.Reader, stream string) {
	var out []byte
	buffer, held := make([]byte, maxLine), 0
	for {
		n, err := from.Read(buffer[held:])
		held += n
		head := time.Now().UTC().AppendFormat(nil, time.RFC3339Nano) // one time for what came together
		entry := func(tag string, text []byte) {
			out = append(append(out, head...), ' ')
			out = append(append(out, stream...), ' ')
			out = append(append(out, tag...), ' ')
			out = append(append(out, text...), '\n')
		}
		out = out[:0]
		rest := buffer[:held]
		for {
			end := bytes.IndexByte(rest, '\n')
			if end < 0 {
				break
			}
			entry("F", rest[:end])
			rest = rest[end+1:]
		}
		if len(rest) == maxLine {
			entry("P", rest)
			rest = nil
		}
		if err != nil && len(rest) > 0 {
			entry("F", rest) // the last line has no end
		}
		held = copy(buffer, rest)
		l.write(out)
		if err != nil {
			return
		}
	}
}

// write adds whole lines. Lines that there is no room for are lost.
func (l *runLog) write(lines []byte) {
	if l == nil || len(lines) == 0 {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.file != nil && l.size > 0 && l.size+int64(len(lines)) > maxLogPart {
		l.file.Close()
		l.file = nil
		_ = os.Rename(l.path, l.path+olderPart)
	}
	if l.file == nil {
		if l.open() != nil {
			return
		}
		l.torn = false
	}
	if l.torn {
		if _, err := l.file.WriteString("\n"); err != nil {
			return
		}
		l.torn = false
	}
	n, err := l.file.Write(lines)
	l.size += int64(n)
	l.torn = err != nil && n > 0
}

// logs writes a container's log: see agentv1.CommandLogs.
func logs(args []string) int {
	flags := flag.NewFlagSet("logs", flag.ContinueOnError)
	name := flags.String("container", "", "the container, which is not the main one")
	run := flags.Int("run", 0, "0 is the newest run, -1 the one before")
	tail := flags.Int("tail", -1, "begin with so many lines")
	follow := flags.Bool("follow", false, "go on until the container has ended for good")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	if !guest.ContainerName(*name) || flags.NArg() > 0 || *run > 0 {
		fmt.Fprintln(os.Stderr, "usage: agent logs --container=NAME [--run=N] [--tail=N] [--follow]")
		return 2
	}
	reader := &logReader{
		dir: root + guest.ContainerLogs(*name), out: os.Stdout, gone: gone,
		held: func() bool { return guest.ReadContainerRuns(root, guest.Linux{}.BootID(), *name).Held },
	}
	if err := reader.write(*run, *tail, *follow); err != nil {
		fmt.Fprintln(os.Stderr, "vxlet-agent:", err)
		return 1
	}
	return 0
}

// gone says whether nobody reads the output any more. Without looking, one who follows a container that is silent
// would never be told.
func gone() bool {
	fds := []unix.PollFd{{Fd: 1}}
	_, err := unix.Poll(fds, 0)
	return err == nil && fds[0].Revents&(unix.POLLERR|unix.POLLHUP|unix.POLLNVAL) != 0
}

type logReader struct {
	dir  string
	out  io.Writer
	held func() bool // the container has ended for good
	gone func() bool // nobody reads any more
}

// write writes the log of one run, by its place from the newest. When it follows the newest run, it goes on with those
// that come after it.
func (r *logReader) write(which, tail int, follow bool) error {
	runs := logged(r.dir)
	for follow && which == 0 && len(runs) == 0 { // it has not started yet
		if r.gone() || r.held() && len(logged(r.dir)) == 0 {
			return nil
		}
		time.Sleep(followEvery)
		runs = logged(r.dir)
	}
	if follow { // before what is there already is read, which can take long
		if open, err := os.Open(r.dir); err == nil {
			defer open.Close()
			_ = unix.Flock(int(open.Fd()), unix.LOCK_SH) // the agent waits for it when the pod ends: guest.Linux.Followed
		}
	}
	at := len(runs) - 1 + which
	if at < 0 {
		if which == 0 {
			return nil
		}
		return errors.New("the container has no such run, or its log is gone")
	}
	run := runs[at]
	parts, err := openParts(logPath(r.dir, run))
	if err != nil {
		return err
	}
	defer func() {
		for _, part := range parts {
			part.Close()
		}
	}()
	skip, err := linesBefore(parts, tail)
	if err != nil {
		return err
	}
	for i, part := range parts {
		if skip, err = r.copyLines(part, skip); err != nil {
			return err
		}
		if i < len(parts)-1 {
			part.Close()
		}
	}
	if !follow {
		return nil
	}
	file := parts[len(parts)-1]
	parts = nil
	defer func() { file.Close() }()
	for {
		// These come first: what was written before they became true is read after them.
		later := slices.IndexFunc(logged(r.dir), func(one int) bool { return one > run })
		over, next := later >= 0 || r.held(), nextPart(logPath(r.dir, run), file)
		if _, err := r.copyLines(file, 0); err != nil {
			return err
		}
		switch {
		case next != nil:
			file.Close()
			file = next
		case over && which < 0:
			return nil
		case over:
			newer := logged(r.dir)
			newer = slices.DeleteFunc(newer, func(one int) bool { return one <= run })
			if len(newer) == 0 {
				return nil
			}
			all, err := openParts(logPath(r.dir, newer[0]))
			if err != nil {
				return err
			}
			run = newer[0]
			file.Close()
			file = all[0]
			for _, part := range all[1:] {
				part.Close() // nextPart finds it again
			}
		case r.gone():
			return nil
		default:
			time.Sleep(followEvery)
		}
	}
}

// openParts opens a log, the older part first. It may be begun anew at any moment.
func openParts(path string) ([]*os.File, error) {
	for tries := 0; ; tries++ {
		older, err1 := os.Open(path + olderPart)
		newer, err2 := os.Open(path)
		now, err3 := os.Open(path + olderPart)
		same := errors.Is(err1, fs.ErrNotExist) && errors.Is(err3, fs.ErrNotExist) || err1 == nil && err3 == nil && sameFile(older, now)
		now.Close()
		if same && err2 == nil {
			if older == nil {
				return []*os.File{newer}, nil
			}
			return []*os.File{older, newer}, nil
		}
		if same && older != nil && tries > 100 {
			return []*os.File{older}, nil // the newer part could not be begun
		}
		older.Close()
		newer.Close()
		if tries > 100 {
			return nil, errors.Join(err1, err2)
		}
		time.Sleep(time.Millisecond)
	}
}

// nextPart opens the part of a log that comes after the one that is open, and gives nil when that is the last.
func nextPart(path string, file *os.File) *os.File {
	if now, err := os.Stat(path); err != nil || isFile(file, now) {
		return nil
	}
	parts, err := openParts(path)
	if err != nil {
		return nil
	}
	next := parts[0]
	for i, part := range parts {
		if sameFile(part, file) && i+1 < len(parts) {
			next = parts[i+1]
		}
	}
	if sameFile(next, file) {
		next = nil // the one after it is only about to be there
	}
	for _, part := range parts {
		if part != next {
			part.Close()
		}
	}
	return next
}

func sameFile(a, b *os.File) bool {
	is, err := b.Stat()
	return err == nil && isFile(a, is)
}

func isFile(file *os.File, is fs.FileInfo) bool {
	info, err := file.Stat()
	return err == nil && os.SameFile(info, is)
}

// linesBefore counts the lines that come before the last ones, of which there are to be tail. A line that is in
// several parts is one. Less than 0 is all lines.
func linesBefore(parts []*os.File, tail int) (before int, err error) {
	if tail < 0 {
		return 0, nil
	}
	lines, open := 0, false
	for _, part := range parts {
		if err := eachLine(part, func(line []byte) error {
			if open = !ends(line); !open {
				lines++
			}
			return nil
		}); err != nil {
			return 0, err
		}
		if _, err := part.Seek(0, io.SeekStart); err != nil {
			return 0, err
		}
	}
	if open {
		lines++
	}
	return max(0, lines-tail), nil
}

// ends says whether a line of the log is the end of one of the container's.
func ends(line []byte) bool {
	words := bytes.SplitN(line, []byte{' '}, 4)
	return len(words) < 3 || !bytes.Equal(words[2], []byte("P"))
}

// copyLines writes what a file still has, without the first lines (skip). It says how many are still to be left out.
func (r *logReader) copyLines(file *os.File, skip int) (int, error) {
	out := bufio.NewWriterSize(r.out, 4*maxLine)
	err := eachLine(file, func(line []byte) error {
		if skip > 0 {
			if ends(line) {
				skip--
			}
			return nil
		}
		_, err := out.Write(line)
		return err
	})
	return skip, errors.Join(err, out.Flush())
}

// eachLine goes through the whole lines that a file still has, and leaves it at the start of one that is being
// written.
func eachLine(file *os.File, do func(line []byte) error) error {
	at, err := file.Seek(0, io.SeekCurrent)
	if err != nil {
		return err
	}
	buffer, held := make([]byte, 4*maxLine), 0
	for {
		n, err := file.Read(buffer[held:])
		held += n
		rest := buffer[:held]
		for {
			end := bytes.IndexByte(rest, '\n')
			if end < 0 {
				break
			}
			if err := do(rest[:end+1]); err != nil {
				return err
			}
			at += int64(end + 1)
			rest = rest[end+1:]
		}
		held = copy(buffer, rest)
		if err != nil || held == len(buffer) { // no line is as long
			if _, err := file.Seek(at, io.SeekStart); err != nil {
				return err
			}
			if err == io.EOF {
				return nil
			}
			return err
		}
	}
}
