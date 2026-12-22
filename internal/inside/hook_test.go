package inside

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

func TestHook(t *testing.T) {
	noLeaks(t)
	var asked *agentv1.ProbeRequest
	answer := &agentv1.ProbeResult{Success: true, Status: 200}
	control, c, id := machine(t, &agent{probe: func(_ context.Context, r *agentv1.ProbeRequest) (*agentv1.ProbeResult, error) {
		asked = r
		return answer, nil
	}})
	var command fakecontrol.Command
	ran := fakecontrol.Ran{}
	control.OnExec(func(_ context.Context, given fakecontrol.Command) (fakecontrol.Ran, error) {
		command = given
		return ran, nil
	})
	container := &corev1.Container{Ports: []corev1.ContainerPort{{Name: "web", ContainerPort: 8080}}, Env: []corev1.EnvVar{{Name: "A", Value: "b"}}}
	hook := func(ctx context.Context, handler corev1.LifecycleHandler) error {
		return Hook(ctx, c, id, container, &handler, ExecOptions{User: "web", Cwd: "/srv"})
	}
	wants := func(got error, want string) {
		t.Helper()
		if want == "" && got != nil || want != "" && (got == nil || !strings.Contains(got.Error(), want)) {
			t.Errorf("got %v, want %q", got, want)
		}
	}
	exec := corev1.LifecycleHandler{Exec: &corev1.ExecAction{Command: []string{"sh", "$(A)"}}}
	wants(hook(within(t), exec), "")
	if command.Args[1] != "$(A)" || command.User != "web" || command.Cwd != "/srv" {
		t.Errorf("it ran %+v", command)
	}
	ran = fakecontrol.Ran{Code: 2, Errors: []byte("no such file\n")}
	wants(hook(within(t), exec), "the command exited with code 2: no such file")
	ran = fakecontrol.Ran{Signal: "KILL"}
	wants(hook(within(t), exec), "the command was ended by signal KILL")

	get := corev1.LifecycleHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/bye", Port: intstr.FromString("web")}}
	wants(hook(within(t), get), "")
	if got := asked.GetHttp(); got.GetPort() != 8080 || got.GetPath() != "/bye" || asked.GetTimeoutMs() < 1000 || asked.GetTimeoutMs() > uint32(patience.Milliseconds()) {
		t.Errorf("asked %v", asked)
	}
	answer = &agentv1.ProbeResult{Status: 500, Message: "HTTP status 500"}
	wants(hook(within(t), get), "") // it was told, and that is all
	answer = &agentv1.ProbeResult{Message: "connection refused"}
	wants(hook(within(t), get), "connection refused")

	wants(hook(within(t), corev1.LifecycleHandler{Sleep: &corev1.SleepAction{}}), "")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	if err := hook(ctx, corev1.LifecycleHandler{Sleep: &corev1.SleepAction{Seconds: 60}}); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("a sleep that is cut off gives %v", err)
	}
	wants(hook(within(t), corev1.LifecycleHandler{TCPSocket: &corev1.TCPSocketAction{}}), "no exec, httpGet or sleep")
}
