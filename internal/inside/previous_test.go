package inside

import (
	"io"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/virtual-kubelet/virtual-kubelet/node/api"
	"google.golang.org/protobuf/types/known/timestamppb"

	insidepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/inside"
)

// The run is cut out of the log of all runs, and only then its tail is taken.
func TestLogsOfARun(t *testing.T) {
	noLeaks(t)
	at := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	s := NewStreams(serve(t, &insides{logs: func(r *insidepb.LogsRequest, stream insidepb.Inside_LogsServer) error {
		if r.Tail != nil || r.GetFollow() {
			t.Errorf("asked for %v, and a part of the log is not enough", r)
		}
		for i, text := range []string{"zero", "one", "two", "three", "four", "five"} {
			if err := stream.Send(&insidepb.Line{At: timestamppb.New(at.Add(time.Duration(i) * time.Second)), Line: text}); err != nil {
				return err
			}
		}
		return nil
	}}))
	path := filepath.Join(t.TempDir(), "x.log")
	if err := s.KeepLog(within(t), "mch_1", path); err != nil {
		t.Fatal(err)
	}
	second := func(from, to int) Span {
		return Span{at.Add(time.Duration(from) * time.Second), at.Add(time.Duration(to) * time.Second)}
	}
	for _, test := range []struct {
		name string
		run  Span
		opts api.ContainerLogOpts
		want string
	}{
		{"one in the middle", second(1, 3), api.ContainerLogOpts{}, "one two three"},
		{"the first", second(-9, 0), api.ContainerLogOpts{}, "zero"},
		{"one that wrote nothing", second(10, 11), api.ContainerLogOpts{}, ""},
		{"its tail", second(1, 3), api.ContainerLogOpts{Tail: 2}, "two three"},
		{"none of it", second(1, 3), api.ContainerLogOpts{Tail: NoLine}, ""},
		{"a tail longer than it is", second(1, 3), api.ContainerLogOpts{Tail: 9}, "one two three"},
		{"since", second(1, 3), api.ContainerLogOpts{SinceTime: at.Add(2 * time.Second)}, "two three"},
		{"tail before since", second(1, 3), api.ContainerLogOpts{Tail: 1, SinceTime: at.Add(2 * time.Second)}, "three"},
		{"since after it", second(1, 3), api.ContainerLogOpts{SinceTime: at.Add(4 * time.Second)}, ""},
		{"with times", second(3, 3), api.ContainerLogOpts{Timestamps: true}, "2026-12-22T10:00:03.000000000Z three"},
		{"followed, though it is over", second(1, 3), api.ContainerLogOpts{Follow: true}, "one two three"},
		{"only some bytes", second(1, 3), api.ContainerLogOpts{LimitBytes: 5}, "one t"},
	} {
		t.Run(test.name, func(t *testing.T) {
			test.opts.Previous = true
			for what, open := range map[string]func() (io.ReadCloser, error){
				"live": func() (io.ReadCloser, error) { return s.LogsOf(within(t), "mch_1", test.run, test.opts) },
				"kept": func() (io.ReadCloser, error) { return KeptLogOf(path, test.run, test.opts) },
			} {
				logs, err := open()
				if err != nil {
					t.Fatal(err)
				}
				text, err := io.ReadAll(logs)
				if got := strings.TrimSuffix(strings.ReplaceAll(string(text), "\n", " "), " "); err != nil || got != test.want {
					t.Errorf("%s: got %q and %v, want %q", what, got, err, test.want)
				}
				if err := logs.Close(); err != nil {
					t.Error(err)
				}
			}
		})
	}
}

// Of a run that wrote more than is kept of a log, only the end is held in memory.
func TestLogOfARunThatWroteMuch(t *testing.T) {
	at := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	var all kept
	for _, letter := range []string{"a", "b", "c"} {
		all = append(all, &insidepb.Line{At: timestamppb.New(at), Line: strings.Repeat(letter, maxKept*2/5)})
	}
	logs, err := logOf(&all, Span{at, at}, api.ContainerLogOpts{})
	if err != nil {
		t.Fatal(err)
	}
	text, err := io.ReadAll(logs)
	if err != nil || len(text) != 2*(maxKept*2/5+1) || text[0] != 'b' {
		t.Errorf("got %d bytes that begin with %q, and %v", len(text), text[:min(1, len(text))], err)
	}
}
