package inside

import (
	"testing"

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
