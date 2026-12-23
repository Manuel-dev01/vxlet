package chaos

import (
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

func TestArm(t *testing.T) {
	defer set.Store(nil)
	for _, c := range []struct {
		text, fails string
	}{
		{"", ""},
		{"fork.after-create", ""},
		{"fork.after-create:3", ""},
		{"fork.after-creat", "there is no crash point"},
		{"fork.after-create:", "is not how many times"},
		{"fork.after-create:0", "is not how many times"},
		{"fork.after-create:x", "is not how many times"},
	} {
		err := arm(c.text)
		if c.fails == "" && err != nil || c.fails != "" && (err == nil || !strings.Contains(err.Error(), c.fails)) {
			t.Errorf("%q gives %v", c.text, err)
		}
	}
}

func TestAtCounts(t *testing.T) {
	killed, was := 0, kill
	kill = func(string) { killed++ }
	defer func() { kill = was; set.Store(nil) }()
	if err := arm("fork.after-create:3"); err != nil {
		t.Fatal(err)
	}
	for i := range 5 {
		At("fork.after-services")
		At("fork.after-create")
		if want := map[bool]int{true: 1}[i >= 2]; killed != want {
			t.Errorf("killed %d times after %d", killed, i+1)
		}
	}
}

// The process is gone at the point: no deferred function runs, and nothing after it.
func TestKill(t *testing.T) {
	if os.Getenv(Variable) != "" {
		defer func() { _, _ = os.Stdout.WriteString("cleaned up") }()
		if err := FromEnv(); err != nil {
			t.Fatal(err)
		}
		At("capture.before-pin")
		_, _ = os.Stdout.WriteString("went on")
		return
	}
	child := exec.Command(os.Args[0], "-test.run=^TestKill$")
	child.Env = append(os.Environ(), Variable+"=capture.before-pin")
	var errs strings.Builder
	child.Stderr = &errs
	out, err := child.Output()
	if _, failed := errors.AsType[*exec.ExitError](err); !failed || errs.String() != Mark+"capture.before-pin\n" || len(out) != 0 {
		t.Errorf("the child ended with %v, and wrote %q and %q", err, out, errs.String())
	}
}

// Every point is somewhere in the controller, and every call names one: At does not check that.
func TestPointsAreCalled(t *testing.T) {
	call := regexp.MustCompile(`chaos\.At\(([^)]*)\)`)
	found := map[string]bool{}
	err := filepath.WalkDir("..", func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return err
		}
		text, err := os.ReadFile(path)
		for _, one := range call.FindAllStringSubmatch(string(text), -1) {
			name := strings.Trim(one[1], `"`)
			if found[name] = true; !slices.Contains(Points, name) {
				t.Errorf("%s has the unknown point %s", path, one[1])
			}
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range Points {
		if there, later := found[name], name == "move.after-move-call"; !there && !later {
			t.Errorf("nothing calls %s", name)
		}
	}
}
