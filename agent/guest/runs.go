package guest

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
)

const (
	// mainDir is for the shim alone, which runs as the pod's user, so anyone may write there.
	mainDir  = RunDir + "/main"
	runsFile = mainDir + "/runs.json"
	// keepRuns is how many runs are told of. The others are only counted.
	keepRuns = 16
	// maxRunsFile bounds what the agent reads of a file that is not its own.
	maxRunsFile = 64 << 10
	// maxTime is the last moment of the year 9999. Kubernetes cannot read a later time.
	maxTime = 253402300799999
	// firstWait and mostWait bound the wait before the command is started again, and longRun is a run after which
	// the waits begin anew. They are the kubelet's.
	firstWait, mostWait, longRun = 10 * time.Second, 5 * time.Minute, 10 * time.Minute
	// lookEvery is how often AwaitRun looks at the file, and awaitTime how long it waits.
	lookEvery, awaitTime = 250 * time.Millisecond, 30 * time.Second
)

// Run is one run of a container's command. The times are in Unix milliseconds.
type Run struct {
	Started int64  `json:"started"`
	Ended   int64  `json:"ended,omitempty"` // 0 while it runs
	Code    int32  `json:"code,omitempty"`
	Signal  int32  `json:"signal,omitempty"`
	Message string `json:"message,omitempty"`
	// OOMKilled says that memory ran out for the container during the run.
	OOMKilled bool `json:"oomKilled,omitempty"`
}

// Runs is what the shim keeps of a container's command. It is in RunDir, so a boot begins it anew.
type Runs struct {
	Boot string `json:"boot"`
	// Total is how many there were in this boot, and Last are the newest of them.
	Total uint32 `json:"total"`
	Last  []Run  `json:"last"`
	// Held says that the command has ended for good, and that the shim holds the machine until it is stopped.
	Held bool `json:"held,omitempty"`
	// InPlace says that the main command began its last run as in a new machine, and can do so again: see Fresh. A shim
	// of before that was so does not say it.
	InPlace bool `json:"inPlace,omitempty"`
	// Left is why the last run is not over for good, although it has ended.
	Left string `json:"left,omitempty"`
}

// ReadRuns gives the main command's runs of this boot, and none when nothing is known of them.
func ReadRuns(root, boot string) Runs { return readRuns(filepath.Join(root, runsFile), boot) }

func readRuns(path, boot string) Runs {
	none := Runs{Boot: boot}
	// The pod can put anything there, also a pipe, which could block.
	file, err := os.OpenFile(path, os.O_RDONLY|openCarefully, 0)
	if err != nil {
		return none
	}
	defer file.Close()
	if info, err := file.Stat(); err != nil || !info.Mode().IsRegular() {
		return none
	}
	text, err := io.ReadAll(io.LimitReader(file, maxRunsFile))
	var runs Runs
	if err != nil || json.Unmarshal(text, &runs) != nil || runs.Boot != boot || int(runs.Total) < len(runs.Last) || len(runs.Last) > keepRuns {
		return none
	}
	for _, run := range runs.Last {
		if min(run.Started, run.Ended) < 0 || max(run.Started, run.Ended) > maxTime {
			return none
		}
	}
	return runs
}

// Keep writes them down, as the main command's.
func (r *Runs) Keep(root string) error { return r.keep(filepath.Join(root, runsFile)) }

func (r *Runs) keep(path string) error {
	text, err := json.Marshal(r)
	if err != nil {
		return err
	}
	return put(path, text, 0o644)
}

// going gives the last run when it goes on.
func (r *Runs) going() (Run, bool) {
	if len(r.Last) == 0 || r.Last[len(r.Last)-1].Ended != 0 {
		return Run{}, false
	}
	return r.Last[len(r.Last)-1], true
}

// Wait is how long the next run has to wait: not at all after the first one, and longer after each that ends soon.
func (r *Runs) Wait(now time.Time) time.Duration {
	wait := time.Duration(0)
	for i, run := range r.Last {
		switch {
		case run.Ended-run.Started >= longRun.Milliseconds():
			wait = 0
		case wait == 0 && i > 0:
			wait = firstWait
		default:
			wait = min(2*wait, mostWait)
		}
	}
	if len(r.Last) == 0 || wait == 0 {
		return 0
	}
	// Within the wait, whatever the clock says: a wake or a move can set it.
	return max(0, min(wait, time.UnixMilli(r.Last[len(r.Last)-1].Ended).Add(wait).Sub(now)))
}

// Begin adds a run.
func (r *Runs) Begin(at time.Time) {
	r.Total++
	for i := range len(r.Last) - 1 {
		r.Last[i].Message = "" // only that of the run before is asked for, and they can be long
	}
	r.Last = append(r.Last, Run{Started: at.UnixMilli()})
	r.Last = r.Last[max(0, len(r.Last)-keepRuns):]
}

// End says how the last run ended.
func (r *Runs) End(at time.Time, code, signal int32, message string) {
	last := &r.Last[len(r.Last)-1]
	last.Ended, last.Code, last.Signal, last.Message = max(at.UnixMilli(), last.Started), code, signal, message
}

// makeMainDir makes the shim's directory.
func (s *Server) makeMainDir() {
	path := s.path(mainDir)
	err := os.MkdirAll(path, 0o755)
	if err == nil {
		err = os.Chmod(path, fs.ModeSticky|0o777) // whatever the umask
	}
	if err != nil {
		s.warn("how the main command ends cannot be kept", err)
	}
}

// makeTerminationLog makes the file for the main command's last word, which the pod's user may write to.
func (s *Server) makeTerminationLog(path string) {
	if path == "" {
		return
	}
	if err := openToAll(s.path(path)); err != nil {
		s.warn("the termination log could not be made", err)
	}
}

// openToAll makes an empty file that anyone may write to, unless there is one.
func openToAll(path string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o666)
	if errors.Is(err, fs.ErrExist) {
		return nil
	} else if err != nil {
		return err
	}
	return errors.Join(file.Chmod(0o666), file.Close()) // whatever the umask
}

// makeWorkdir makes the main command's directory where it is missing, as a container runtime does.
func (s *Server) makeWorkdir(path string) {
	if path == "" {
		return
	}
	if err := os.MkdirAll(s.path(path), 0o755); err != nil {
		s.warn("the working directory could not be made", err)
	}
}

func (s *Server) runs() Runs { return ReadRuns(s.root, s.system.BootID()) }

// AwaitRun waits until the last run of the main command is another than the one given, or has ended since. With a
// digest, it waits for any container. It also returns after a while in which nothing happened.
func (s *Server) AwaitRun(ctx context.Context, request *agentv1.AwaitRunRequest) (*agentv1.AwaitRunAnswer, error) {
	if request.GetRunsDigest() != "" {
		return s.awaitDigest(ctx, request.GetRunsDigest())
	}
	late := time.NewTimer(awaitTime)
	defer late.Stop()
	look := time.NewTicker(lookEvery)
	defer look.Stop()
	var before fs.FileInfo
	for {
		if info, err := os.Lstat(s.path(runsFile)); err == nil && (before == nil || !os.SameFile(before, info) || !info.ModTime().Equal(before.ModTime())) {
			before = info
			var last Run
			if runs := s.runs(); len(runs.Last) > 0 {
				last = runs.Last[len(runs.Last)-1]
			}
			if last.Started != request.GetStartedUnixMs() || last.Ended != request.GetEndedUnixMs() {
				return &agentv1.AwaitRunAnswer{Changed: true}, nil
			}
		} else if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-late.C:
			return &agentv1.AwaitRunAnswer{}, nil
		case <-look.C:
		}
	}
}

// tellRuns puts what is known of the main command into the pod's status.
func (s *Server) tellRuns(status *agentv1.PodStatus) {
	runs := s.runs()
	if runs.Total > 0 {
		s.began.Store(true)
	}
	status.MainRestarts = max(runs.Total, 1) - 1
	status.MainHeld = runs.Held
	status.RestartsInPlace = runs.InPlace
	status.Runs = told(runs)
}

func told(runs Runs) (all []*agentv1.Run) {
	for _, run := range runs.Last {
		all = append(all, &agentv1.Run{
			StartedUnixMs: run.Started, EndedUnixMs: run.Ended, ExitCode: run.Code, Signal: run.Signal, Message: run.Message,
			OomKilled: run.OOMKilled,
		})
	}
	return all
}
