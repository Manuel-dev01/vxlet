package inside

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/virtual-kubelet/virtual-kubelet/node/api"
)

// It goes through virtual-kubelet's own API, which gives the same options for a tail of 0 and for none.
func TestTailThroughTheKubeletAPI(t *testing.T) {
	var got int
	handler := KeepTail(api.PodHandler(api.PodHandlerConfig{
		GetContainerLogs: func(ctx context.Context, _, _, _ string, opts api.ContainerLogOpts) (io.ReadCloser, error) {
			got = WithTail(ctx, opts).Tail
			return http.NoBody, nil
		},
	}, false))
	for _, test := range []struct {
		query string
		want  int
	}{
		{"", 0}, {"?follow=true", 0}, {"?tailLines=0", NoLine}, {"?follow=true&tailLines=0", NoLine}, {"?tailLines=3", 3},
	} {
		got = -99
		answer := httptest.NewRecorder()
		handler.ServeHTTP(answer, httptest.NewRequest(http.MethodGet, "/containerLogs/default/web/main"+test.query, nil))
		if answer.Code != http.StatusOK || got != test.want {
			t.Errorf("%q gives a tail of %d and the status %d, want %d", test.query, got, answer.Code, test.want)
		}
	}
	for _, query := range []string{"?tailLines=-1", "?tailLines=none"} {
		answer := httptest.NewRecorder()
		if handler.ServeHTTP(answer, httptest.NewRequest(http.MethodGet, "/containerLogs/default/web/main"+query, nil)); answer.Code != http.StatusBadRequest {
			t.Errorf("%q gives the status %d", query, answer.Code)
		}
	}
}

func TestKeptLogTail(t *testing.T) {
	control, c, id := machine(t, &agent{})
	for _, line := range []string{"one", "two", "three"} {
		control.Log(id, 0, line)
	}
	path := filepath.Join(t.TempDir(), "x.log")
	if err := NewStreams(c).KeepLog(within(t), id, path); err != nil {
		t.Fatal(err)
	}
	for tail, want := range map[int]string{0: "one\ntwo\nthree\n", NoLine: "", 2: "two\nthree\n", 9: "one\ntwo\nthree\n"} {
		log, err := KeptLog(path, api.ContainerLogOpts{Tail: tail})
		if err != nil {
			t.Fatal(err)
		}
		if text, err := io.ReadAll(log); err != nil || string(text) != want {
			t.Errorf("a tail of %d gives %q and %v, want %q", tail, text, err, want)
		}
	}
}
