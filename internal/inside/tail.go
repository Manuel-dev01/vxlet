package inside

import (
	"context"
	"net/http"
	"strconv"

	"github.com/virtual-kubelet/virtual-kubelet/node/api"
)

// NoLine is the Tail that asks for none of the lines that a log has, only for those that follow. It is not 0, since
// virtual-kubelet gives 0 for `--tail=0` and for no --tail at all.
const NoLine = -1

type noLine struct{}

// KeepTail comes before virtual-kubelet's API, and notes in the request's context what that loses: that a tail of 0
// was asked for.
func KeepTail(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if tail := r.URL.Query().Get("tailLines"); tail != "" {
			if lines, err := strconv.Atoi(tail); err == nil && lines == 0 {
				r = r.WithContext(context.WithValue(r.Context(), noLine{}, true))
			}
		}
		next.ServeHTTP(w, r)
	})
}

// WithTail are the options with the tail that was asked for.
func WithTail(ctx context.Context, opts api.ContainerLogOpts) api.ContainerLogOpts {
	if none, _ := ctx.Value(noLine{}).(bool); none && opts.Tail == 0 {
		opts.Tail = NoLine
	}
	return opts
}

// ofTail are the last lines of a log, of which all are there.
func ofTail[Line any](lines []Line, tail int) []Line {
	switch {
	case tail == NoLine:
		return nil
	case tail > 0:
		return lines[max(0, len(lines)-tail):]
	}
	return lines
}
