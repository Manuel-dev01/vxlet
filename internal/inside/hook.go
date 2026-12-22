package inside

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
)

// Hook runs a postStart or preStop handler of a container until it ends or ctx does.
//
// As in the kubelet, a command has to exit with 0 and a request has to get an answer, whatever its status.
// $(VAR) is not expanded here, unlike in the command of a probe. A tcpSocket handler always fails.
func Hook(
	ctx context.Context, c *client.Client, machine string, container *corev1.Container, handler *corev1.LifecycleHandler, opts ExecOptions,
) error {
	switch {
	case handler.Sleep != nil:
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Duration(handler.Sleep.Seconds) * time.Second):
			return nil
		}
	case handler.Exec != nil:
		result, err := c.Exec(ctx, machine, handler.Exec.Command, client.ExecOptions{
			Cwd: opts.Cwd, User: opts.User, Env: opts.Env, MaxOutput: maxProbeOutput,
		})
		if err != nil {
			return err
		}
		how := ""
		switch {
		case result.Signal != "":
			how = "the command was ended by signal " + result.Signal
		case result.Code != 0:
			how = fmt.Sprintf("the command exited with code %d", result.Code)
		default:
			return nil
		}
		if said := strings.TrimSpace(string(result.Output) + string(result.Errors)); said != "" {
			how += ": " + said
		}
		return errors.New(failure(how).message) // cut to a length that fits an event
	case handler.HTTPGet != nil:
		request, err := agentRequest(&corev1.Probe{ProbeHandler: corev1.ProbeHandler{HTTPGet: handler.HTTPGet}}, container)
		if err != nil {
			return err
		}
		if until, ok := ctx.Deadline(); ok {
			request.TimeoutMs = uint32(max(1, time.Until(until).Milliseconds()))
		}
		result, err := agentv1.NewAgentClient(c.GuestConn(machine, agentv1.ServiceName)).Probe(ctx, request)
		if err != nil {
			return client.FromError(err)
		}
		if !result.GetSuccess() && result.GetStatus() == 0 {
			return errors.New(cmp.Or(result.GetMessage(), "the request got no answer"))
		}
		return nil
	}
	return errors.New("the hook has no exec, httpGet or sleep")
}
