package inside

import (
	"slices"
	"testing"
	"time"

	insidepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/inside"
)

func TestParseLine(t *testing.T) {
	for text, want := range map[string]struct {
		line   string
		errors bool
		whole  bool
		fails  bool
	}{
		"2026-12-24T01:02:03.5Z stdout F a  line ": {line: "a  line ", whole: true},
		"2026-12-24T01:02:03.5Z stderr P part":     {line: "part", errors: true},
		"2026-12-24T01:02:03.5Z stdout F ":         {whole: true},
		"2026-12-24T01:02:03.5Z stdout F":          {fails: true},
		"yesterday stdout F a":                     {fails: true},
		"":                                         {fails: true},
	} {
		line, whole, err := parseLine([]byte(text))
		if (err != nil) != want.fails {
			t.Errorf("%q: %v", text, err)
			continue
		}
		if err == nil && (line.Line != want.line || whole != want.whole || (line.Stream == insidepb.Line_STREAM_ERRORS) != want.errors) {
			t.Errorf("%q gives %v, %t", text, line, whole)
		}
	}
}

// The logs are asked for by their place from the newest, and a run can begin between the look at the runs and that. Its
// first line comes at once after the end of the one before.
func TestLastLinesOfTheRightRun(t *testing.T) {
	from := time.Date(2026, 12, 27, 4, 0, 0, 0, time.UTC)
	to := from.Add(40 * time.Millisecond)
	line := func(after time.Duration, text string) string {
		return from.Add(after*time.Millisecond).Format(time.RFC3339Nano) + " stdout F " + text + "\n"
	}
	for name, c := range map[string]struct{ newest, before, want string }{
		"as it was":                        {line(10, "ours"), line(-10, "older"), "ours"},
		"another began meanwhile":          {line(45, "next"), line(10, "ours"), "ours"},
		"and long after":                   {line(4000, "next"), line(10, "ours"), "ours"},
		"its only line came late":          {line(42, "ours"), line(-10, "older"), "ours"},
		"the first run, with a late line":  {line(42, "ours"), "", "ours"},
		"another began, and this is empty": {line(4000, "next"), "", ""},
	} {
		t.Run(name, func(t *testing.T) {
			s := NewStreams(serve(t, &insides{exec: func(stream insidepb.Inside_ExecServer) error {
				first, err := stream.Recv()
				if err != nil {
					return err
				}
				text := c.newest
				if slices.Contains(first.GetStart().GetExec().GetCommand(), "--run=-1") {
					text = c.before
				}
				_ = stream.Send(&insidepb.Written{Written: &insidepb.Written_Output{Output: []byte(text)}})
				return stream.Send(&insidepb.Written{Written: &insidepb.Written_Exited{Exited: &insidepb.Exited{Exited: &insidepb.Exited_Code{Code: 0}}}})
			}})).Of("log")
			if got, err := s.LastLines(within(t), "mch_1", 0, from, to); err != nil || got != c.want {
				t.Errorf("got %q and %v, want %q", got, err, c.want)
			}
		})
	}
}
