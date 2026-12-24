package guesttest

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/Manuel-dev01/vxlet/agent/guest"
	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	initpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/init"
)

// The containers of a fake machine start, end and are ended as the agent has it.
func TestContainers(t *testing.T) {
	address := "10.64.0.9"
	m := &Machine{t: t, root: directory(t), kernel: &kernel{Kernel: Kernel{Boot: "boot-1"}, was: &address}}
	m.kernel.containers.root, m.kernel.containers.boot = m.root, m.kernel.BootID
	m.Server = guest.New(guest.Options{Root: m.root, System: m.kernel})
	t.Cleanup(func() { m.Close() })
	m.ContainerEnds("first", 1, 0)
	config, _ := json.Marshal(agentv1.Config{
		Version: agentv1.ConfigVersionContainers, Token: "a", Generation: 1,
		Containers: []agentv1.ConfigContainer{
			{Name: "first", Kind: agentv1.KindInit, Command: []string{"x"}}, {Name: "web", Kind: agentv1.KindApp, Command: []string{"x"}},
		},
	})
	if _, err := m.Configure(t.Context(), &initpb.ConfigureRequest{Config: string(config)}); err != nil {
		t.Fatal(err)
	}
	until := func(is func(first, web *agentv1.Container) bool) {
		t.Helper()
		for end := time.Now().Add(10 * time.Second); ; time.Sleep(5 * time.Millisecond) {
			status, _ := m.Status(t.Context(), nil)
			if all := status.GetContainers(); is(all[0], all[1]) {
				return
			}
			if time.Now().After(end) {
				t.Fatalf("status %v", status)
			}
		}
	}
	until(func(first, web *agentv1.Container) bool {
		return first.GetHeld() && first.GetRestarts() == 1 && len(web.GetRuns()) == 1
	})
	m.EndContainer("web", 3)
	until(func(_, web *agentv1.Container) bool {
		return web.GetRestarts() == 1 && web.GetRuns()[0].GetExitCode() == 3
	})
	if _, err := m.End(t.Context(), &agentv1.EndRequest{Token: "a", GraceMs: 1000}); err != nil {
		t.Fatal(err)
	}
	until(func(_, web *agentv1.Container) bool { return web.GetHeld() && web.GetRuns()[1].GetExitCode() == 143 })
}
