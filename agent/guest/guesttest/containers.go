package guesttest

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/Manuel-dev01/vxlet/agent/guest"
	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
)

// containers runs the pod's containers without any process. A run goes on until it is ended, by the test (EndContainer)
// or by a signal, or ends at once when the test said so before (ContainerEnds).
type containers struct {
	root string
	boot func() string

	ending  sync.Mutex // held while a run ends
	mu      sync.Mutex
	running map[string]chan struct{} // closed when the run is over
	ends    map[string][]int32
	left    string // why the main command's runs are not over for good
}

func (c *containers) MakeCgroups() error                             { return nil }
func (c *containers) LimitContainer(string, int64, int64) error      { return nil }
func (c *containers) PrepareContainer(agentv1.ConfigContainer) error { return nil }
func (c *containers) ContainerUse(string) (guest.ContainerUse, error) {
	return guest.ContainerUse{RSS: 1 << 20}, nil
}
func (c *containers) SignalContainer(name, _ string) error { return c.end(name, 143, 15) }
func (c *containers) KillContainer(name string) error      { return c.end(name, 137, 9) }

func (c *containers) change(name string, change func(*guest.Runs)) error {
	if name == "" {
		runs := guest.ReadRuns(c.root, c.boot())
		change(&runs)
		return runs.Keep(c.root)
	}
	runs := guest.ReadContainerRuns(c.root, c.boot(), name)
	change(&runs)
	return runs.KeepContainer(c.root, name)
}

func (c *containers) StartShim(_ context.Context, name string) error {
	c.mu.Lock()
	if c.running[name] != nil {
		c.mu.Unlock()
		return errors.New("a run of it goes on already")
	}
	if c.running == nil {
		c.running = map[string]chan struct{}{}
	}
	c.running[name] = make(chan struct{})
	var code int32
	ends := len(c.ends[name]) > 0
	if ends {
		code, c.ends[name] = c.ends[name][0], c.ends[name][1:]
	}
	c.mu.Unlock()
	err := c.change(name, func(runs *guest.Runs) { runs.Begin(time.Now()) })
	if ends {
		err = errors.Join(err, c.end(name, code, 0))
	}
	return err
}

func (c *containers) AwaitShim(ctx context.Context, name string) error {
	c.mu.Lock()
	over := c.running[name]
	c.mu.Unlock()
	if over == nil {
		return nil
	}
	select {
	case <-over:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *containers) end(name string, code, signal int32) error {
	c.ending.Lock()
	defer c.ending.Unlock()
	c.mu.Lock()
	over := c.running[name]
	c.mu.Unlock()
	if over == nil && name != "" {
		return errors.New("its command does not run")
	}
	err := c.change(name, func(runs *guest.Runs) {
		if len(runs.Last) == 0 {
			return
		}
		runs.End(time.Now(), code, signal, "")
		runs.Held = name == "" && guest.Ending(c.root, c.boot())
		if name == "" {
			c.mu.Lock()
			runs.Left = c.left
			c.mu.Unlock()
		}
	})
	if over != nil { // only once it is written down, as a shim ends
		c.mu.Lock()
		delete(c.running, name)
		c.mu.Unlock()
		close(over)
	}
	return err
}

// ContainerEnds has the next runs of a container end as soon as they have started, with these codes. Those after them go on.
func (m *Machine) ContainerEnds(container string, codes ...int32) {
	m.kernel.mu.Lock()
	defer m.kernel.mu.Unlock()
	if m.kernel.ends == nil {
		m.kernel.ends = map[string][]int32{}
	}
	m.kernel.ends[container] = codes
}

// Leaves has the shim of the main command say why a run that has ended is not over for good.
func (m *Machine) Leaves(why string) {
	m.kernel.mu.Lock()
	defer m.kernel.mu.Unlock()
	m.kernel.left = why
}

// EndContainer ends the run of a container that goes on.
func (m *Machine) EndContainer(container string, code int32) {
	if err := m.kernel.end(container, code, 0); err != nil {
		m.t.Error(err)
	}
}
