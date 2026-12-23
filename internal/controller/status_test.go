package controller

import (
	"reflect"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"

	"github.com/Manuel-dev01/vxlet/internal/provider"
	"github.com/Manuel-dev01/vxlet/internal/report"
)

func TestTellMove(t *testing.T) {
	at := time.Now()
	pod := types.NamespacedName{Namespace: "shop", Name: "web"}
	for _, c := range []struct {
		move provider.Move
		want report.Move
	}{
		{provider.Move{Pod: pod, From: "a", To: "b", HeldStill: new(12 * time.Millisecond), At: at},
			report.Move{Namespace: "shop", Pod: "web", From: "a", To: "b", HeldStillMS: new(int64(12)), At: at}},
		{provider.Move{Pod: pod, From: "a", To: "b", At: at}, report.Move{Namespace: "shop", Pod: "web", From: "a", To: "b", At: at}},
		{provider.Move{Pod: pod, From: "a", To: "b", Failed: "full", At: at}, report.Move{Namespace: "shop", Pod: "web", From: "a", To: "b", Error: "full", At: at}},
	} {
		if got := tellMove(c.move); !reflect.DeepEqual(got, c.want) {
			t.Errorf("%+v is told as %+v, want %+v", c.move, got, c.want)
		}
	}
}
