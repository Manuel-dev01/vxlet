package guest

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sys/unix"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
)

const (
	// maxFound is how many files are written down before the first run. With more there it is not known what is the
	// command's own later.
	maxFound = 10_000
	// maxFoundFile bounds what is read of a file that the pod could have written.
	maxFoundFile = 4 << 20
)

// ownDirs are init's mounts in memory that are the main command's own.
var ownDirs = []string{"/tmp", "/run"}

// Fresh makes the machine as it was before the main command's first run, as far as the command's shim can: runs are those
// that were. It is for the shim, before each run. An error says what is still of the run before, or cannot be told.
func Fresh(root, boot string, runs Runs) error {
	stay, err := readStays(root, boot)
	if err != nil {
		return err
	}
	if runs.Total == 0 {
		if err := stay.inOwn(); err != nil {
			return err
		}
		return keepFound(root, boot, stay)
	}
	if err := EndLeft(root, boot); err != nil {
		return err
	}
	return empty(root, boot, stay)
}

func readStays(root, boot string) (stay stays, err error) {
	text, err := os.ReadFile(filepath.Join(root, staysFile))
	if err == nil {
		err = json.Unmarshal(text, &stay)
	}
	if err == nil && stay.Boot != boot {
		err = errors.New("the agent has not said what stays")
	}
	return stay, err
}

// inOwn says whether this process is where all others are the main command's, and sees them.
func (s stays) inOwn() error {
	mine, err := os.Readlink("/proc/self/ns/pid")
	if err != nil {
		return err
	}
	if s.PIDs == "" || mine == s.PIDs {
		return errors.New("the main command has no processes of its own")
	}
	if self, err := os.Readlink("/proc/self"); err != nil || self != strconv.Itoa(os.Getpid()) {
		return errors.Join(err, errors.New("/proc is of other processes"))
	}
	return nil
}

// EndLeft ends every process that a run of the main command left, also one that Exec started. An error says that some
// are still there.
func EndLeft(root, boot string) error {
	stay, err := readStays(root, boot)
	if err != nil {
		return err
	}
	if err := stay.inOwn(); err != nil {
		return err
	}
	for late := time.Now().Add(killedTime); ; time.Sleep(5 * time.Millisecond) {
		left := strays()
		if len(left) == 0 {
			return nil
		}
		var failed error
		for _, pid := range left {
			if err := unix.Kill(pid, unix.SIGKILL); err != nil && !errors.Is(err, unix.ESRCH) {
				failed = err
			}
		}
		if time.Now().After(late) {
			return errors.Join(fmt.Errorf("%d processes of the run before do not end", len(left)), failed)
		}
	}
}

// strays finds the processes that are neither this one, nor what it came from, nor on the way to another container.
func strays() (left []int) {
	all := processes()
	from := map[int]bool{1: true}
	for pid := os.Getpid(); pid > 0 && !from[pid]; {
		from[pid] = true
		at := slices.IndexFunc(all, func(one process) bool { return one.pid == pid })
		if at < 0 {
			break
		}
		pid = all[at].parent
	}
	for _, one := range all {
		if !from[one.pid] && !passesThrough(one.pid) {
			left = append(left, one.pid)
		}
	}
	return left
}

// passesThrough says whether a process is this program at work for Exec in another container, or for who is attached to this one. Exec starts it here.
func passesThrough(pid int) bool {
	dir := "/proc/" + strconv.Itoa(pid)
	words, err := os.ReadFile(dir + "/cmdline")
	if err != nil {
		return false
	}
	args := strings.Split(string(words), "\x00")
	if len(args) < 2 || !slices.Contains([]string{agentv1.CommandEnter, agentv1.CommandLogs, agentv1.CommandAttach}, args[1]) {
		return false
	}
	self, err := os.Stat("/proc/self/exe")
	if err != nil {
		return false
	}
	exe, err := os.Stat(dir + "/exe")
	if errors.Is(err, fs.ErrPermission) {
		return args[0] == os.Args[0] // another user's
	}
	return err == nil && os.SameFile(self, exe)
}

// found is what was in the main command's own directories before its first run.
type found struct {
	Boot  string   `json:"boot"`
	Paths []string `json:"paths"`
}

// own gives those of ownDirs that are the command's alone, and says of a path whether it stays (all of it), or has
// something in it that does. A mount is another file system, and stays.
func (s stays) own(root string) (dirs []string, whole func(string) bool, partly func(string) bool, err error) {
	points, err := mountPoints(root)
	if err != nil {
		return nil, nil, nil, err
	}
	keep := []string{RunDir, virtaxDir}
	for _, path := range s.Paths {
		keep = append(keep, filepath.Clean(path))
		// The image can have a link on the way. What it leads to is where the volume is.
		if real, err := filepath.EvalSymlinks(filepath.Join(root, path)); err == nil {
			keep = append(keep, "/"+strings.TrimPrefix(strings.TrimPrefix(real, root), "/"))
		}
	}
	for _, dir := range ownDirs {
		if real, err := filepath.EvalSymlinks(filepath.Join(root, dir)); err != nil || real != filepath.Join(root, dir) {
			continue
		}
		if root == "" {
			var on unix.Statfs_t
			if err := unix.Statfs(dir, &on); err != nil {
				return nil, nil, nil, err
			}
			if on.Type != unix.TMPFS_MAGIC || !slices.Contains(points, dir) {
				continue // it is on the disk, which stays
			}
		}
		// A volume can be there, or around it.
		if !slices.ContainsFunc(keep, func(one string) bool { return one == dir || inside(dir, one) }) {
			dirs = append(dirs, dir)
		}
	}
	keep = append(keep, slices.DeleteFunc(points, func(one string) bool { return slices.Contains(ownDirs, one) })...)
	whole = func(path string) bool { return slices.Contains(keep, path) }
	partly = func(path string) bool {
		return slices.ContainsFunc(keep, func(one string) bool { return inside(one, path) })
	}
	return dirs, whole, partly, nil
}

func inside(path, dir string) bool { return strings.HasPrefix(path, strings.TrimSuffix(dir, "/")+"/") }

// mountPoints gives where something is mounted in ownDirs.
func mountPoints(root string) (all []string, err error) {
	text, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return nil, err
	}
	plain := strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`)
	for line := range strings.Lines(string(text)) {
		words := strings.Fields(line)
		if len(words) < 5 {
			continue
		}
		at, is := strings.CutPrefix(plain.Replace(words[4]), root)
		if is && slices.ContainsFunc(ownDirs, func(dir string) bool { return at == dir || inside(at, dir) }) {
			all = append(all, at)
		}
	}
	return all, nil
}

// keepFound writes down what is there before the first run: files that init wrote, and the places of volumes.
func keepFound(root, boot string, stay stays) error {
	dirs, whole, _, err := stay.own(root)
	if err != nil {
		return err
	}
	was := found{Boot: boot}
	for _, dir := range dirs {
		err := filepath.WalkDir(filepath.Join(root, dir), func(path string, entry fs.DirEntry, err error) error {
			path = strings.TrimPrefix(path, root)
			if errors.Is(err, fs.ErrNotExist) || errors.Is(err, fs.ErrPermission) {
				return nil // what this user cannot open is not the command's
			} else if err != nil {
				return err
			}
			if path == dir {
				return nil
			}
			if whole(path) {
				if entry.IsDir() {
					return fs.SkipDir
				}
				return nil
			}
			if was.Paths = append(was.Paths, path); len(was.Paths) > maxFound {
				return fmt.Errorf("%s has too many files", dir)
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	text, err := json.Marshal(was)
	if err != nil {
		return err
	}
	if len(text) > maxFoundFile {
		return errors.New("the names of the files before the first run are too long")
	}
	return put(filepath.Join(root, foundFile), text, 0o644)
}

// empty removes from the command's own directories what was not there before its first run.
func empty(root, boot string, stay stays) error {
	file, err := os.OpenFile(filepath.Join(root, foundFile), os.O_RDONLY|openCarefully, 0)
	if err != nil {
		return err
	}
	defer file.Close()
	if info, err := file.Stat(); err != nil || !info.Mode().IsRegular() || info.Size() > maxFoundFile {
		return errors.Join(err, errors.New("what was there before the first run is not known"))
	}
	var was found
	if err := json.NewDecoder(file).Decode(&was); err != nil {
		return err
	}
	if was.Boot != boot {
		return errors.New("what was there before the first run is not known")
	}
	before := map[string]bool{}
	for _, path := range was.Paths {
		before[path] = true
	}
	dirs, whole, partly, err := stay.own(root)
	if err != nil {
		return err
	}
	var failed []error
	for _, dir := range dirs {
		// Its links are the pod's, and must not lead out of it.
		top, err := os.OpenRoot(filepath.Join(root, dir))
		if err != nil {
			failed = append(failed, err)
			continue
		}
		var clear func(at string)
		clear = func(at string) {
			open, err := top.Open(at)
			if errors.Is(err, fs.ErrPermission) && at != "." {
				return // as before the first run
			} else if err != nil {
				failed = append(failed, err)
				return
			}
			entries, err := open.ReadDir(-1)
			open.Close()
			if err != nil {
				failed = append(failed, err)
			}
			for _, entry := range entries {
				name := filepath.Join(at, entry.Name())
				path := filepath.Join(dir, name)
				switch {
				case whole(path):
				case before[path] || partly(path):
					if entry.IsDir() {
						clear(name)
					}
				default:
					if err := top.RemoveAll(name); err != nil {
						failed = append(failed, err)
					}
				}
			}
		}
		clear(".")
		top.Close()
	}
	if len(failed) > 3 {
		failed = failed[:3]
	}
	return errors.Join(failed...)
}
