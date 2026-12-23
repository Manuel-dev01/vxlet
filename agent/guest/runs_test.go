package guest

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
)

func TestRunsAreKept(t *testing.T) {
	root, at := t.TempDir(), time.UnixMilli(1_700_000_000_000)
	runs := ReadRuns(root, "a")
	if runs.Total != 0 || len(runs.Last) != 0 {
		t.Fatalf("runs before there was one: %+v", runs)
	}
	for i := range keepRuns + 4 {
		runs.Begin(at.Add(time.Duration(i) * time.Minute))
		runs.End(at.Add(time.Duration(i)*time.Minute+time.Second), int32(i), 0, "")
	}
	if err := runs.Keep(root); err != nil {
		t.Fatal(err)
	}
	got := ReadRuns(root, "a")
	if got.Total != keepRuns+4 || len(got.Last) != keepRuns || got.Last[keepRuns-1].Code != keepRuns+3 {
		t.Errorf("got %+v", got)
	}
	if other := ReadRuns(root, "b"); other.Total != 0 {
		t.Errorf("another boot has %+v", other)
	}
}

func TestRunsOfAFileThatIsNotTheShims(t *testing.T) {
	for name, text := range map[string]string{
		"no JSON": "root:x:0:0", "too many": `{"boot":"a","total":1,"last":[{"started":1},{"started":2}]}`,
		"too large": `{"boot":"a","total":1,"last":[{"message":"` + strings.Repeat("x", maxRunsFile) + `"}]}`,
	} {
		root := t.TempDir()
		path := filepath.Join(root, runsFile)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
		if got := ReadRuns(root, "a"); got.Total != 0 || got.Last != nil {
			t.Errorf("%s: got %+v", name, got)
		}
	}
}

func TestAwaitRun(t *testing.T) {
	root := t.TempDir()
	s := &Server{root: root, system: &fake{boot: "a"}}
	runs := Runs{Boot: "a"}
	runs.Begin(time.UnixMilli(5000))
	if err := runs.Keep(root); err != nil {
		t.Fatal(err)
	}
	if answer, err := s.AwaitRun(t.Context(), &agentv1.AwaitRunRequest{}); err != nil || !answer.GetChanged() {
		t.Errorf("a run that the caller does not know: %v, %v", answer, err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*lookEvery)
	defer cancel()
	if answer, err := s.AwaitRun(ctx, &agentv1.AwaitRunRequest{StartedUnixMs: 5000}); err == nil {
		t.Errorf("answered %v for the run that goes on", answer)
	}
	time.AfterFunc(lookEvery, func() {
		runs.End(time.UnixMilli(6000), 3, 0, "")
		_ = runs.Keep(root)
	})
	if answer, err := s.AwaitRun(t.Context(), &agentv1.AwaitRunRequest{StartedUnixMs: 5000}); err != nil || !answer.GetChanged() {
		t.Errorf("the end of the run: %v, %v", answer, err)
	}
	status := &agentv1.PodStatus{}
	s.tellRuns(status)
	if len(status.GetRuns()) != 1 || status.GetRuns()[0].GetExitCode() != 3 || status.GetMainRestarts() != 0 || status.GetMainHeld() {
		t.Errorf("told %v", status)
	}
}
