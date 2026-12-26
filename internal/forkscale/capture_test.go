package forkscale

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/internal/metrics/metricstest"
	"github.com/Manuel-dev01/vxlet/internal/state"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

func (r *rig) captures() int { return len(r.cluster.Calls("Machine.Capture")) }

// The whole way: one pod starts cold and is captured, and the others wait for that and fork.
func TestScaleOut(t *testing.T) {
	inBubble(t, func(t *testing.T, r *rig) {
		pods := podsOf(0, 6, func(p *corev1.Pod) { p.Labels[state.LabelRun] = "r7" })
		r.add(pods...)
		if n := count(r.ask(pods, hash)); n[ActionCold] != 1 || n[ActionWait] != 5 {
			t.Fatalf("at first: %v", n)
		}
		source := r.cold(pods[0], hash)
		r.Ready(pods[0], source, hash)
		synctest.Wait()
		if n := count(r.ask(pods[1:], hash)); n[ActionWait] != 5 {
			t.Fatalf("while the point is written: %v", n)
		}
		told := r.changes(rsUID)
		r.counted(metricstest.Values{"vxlet_forkscale_capture_seconds_count": 0})
		time.Sleep(3 * time.Second)
		r.cluster.AdvancePoint(r.one().GetId())
		synctest.Wait()
		point := r.one()
		if r.changes(rsUID) == told {
			t.Error("the pods are not told of the point")
		}
		want := state.ForReadyPoint("dev", "default", rsUID, template, hash).With(state.LabelPod, "web-0").
			With(state.LabelPodUID, string(pods[0].UID)).With(state.LabelRun, "r7")
		if fmt.Sprint(point.GetLabels()) != fmt.Sprint(map[string]string(want)) || point.GetName() != state.ReadyPointName(rsUID, template) ||
			point.GetPinned() == nil || len(point.GetPinned().GetTo()) != 0 {
			t.Errorf("the point %v, want the labels %v", point, want)
		}
		if n := count(r.ask(pods[1:], hash)); n[ActionFork] != 5 {
			t.Fatalf("with the point: %v", n)
		}
		fork, answer := r.fork(pods[1], point)
		r.Forked(pods[1], point.GetId(), nil)
		r.serves(fork, pods[1])
		r.serves(source, pods[0]) // it goes on as before
		if config, err := r.agent(fork).Status(t.Context(), &agentv1.StatusRequest{}); err != nil || config.GetGeneration() != 2 || answer == nil {
			t.Errorf("the fork's agent: %v, %v", config, err)
		}
		// A fork is no source, and what has a point is not captured again.
		r.Ready(pods[1], fork, hash)
		r.Ready(pods[0], source, hash)
		time.Sleep(3 * time.Minute)
		if n := r.captures(); n != 1 {
			t.Errorf("%d captures", n)
		}
		if reasons := r.reasons(); !slices.Equal(reasons, []string{EventCaptured}) {
			t.Errorf("events %v", reasons)
		}
		r.counted(metricstest.Values{
			"vxlet_forkscale_capture_seconds_count": 1, "vxlet_forkscale_capture_seconds_sum": 3, `vxlet_forkscale_forks_total{outcome="ok"}`: 1,
		})
	})
}

// Whatever step fails, with its change made or not, there is one point in the end and the source serves.
func TestCaptureStepsFail(t *testing.T) {
	for _, method := range []string{"Point.List", "Machine.Get", "Machine.Update", "Inside.Call", "Machine.Capture", "Point.Ready", "Point.Pin"} {
		for when, fail := range map[string]func(*fakecontrol.Control, string, error, int){
			"before": (*fakecontrol.Control).FailNext, "after": (*fakecontrol.Control).FailNextAfterChange,
		} {
			t.Run(method+" "+when, func(t *testing.T) {
				inBubble(t, func(t *testing.T, r *rig) {
					pod := podOf(0)
					machine := r.cold(pod, hash)
					fail(r.cluster, method, fakecontrol.OutcomeUnknown("the leader changed"), 2)
					r.Ready(pod, machine, hash)
					time.Sleep(time.Minute)
					if point := r.one(); !point.GetReady() || point.GetPinned() == nil {
						t.Errorf("the point %v", point)
					}
					r.serves(machine, pod)
					if reasons := r.reasons(); !slices.Equal(reasons, []string{EventCaptured}) {
						t.Errorf("events %v", reasons)
					}
				}, fakecontrol.PointsReadyAtOnce())
			})
		}
	}
}

// A capture that is refused for good leaves the source serving, and the machine alone for a while.
func TestCaptureRefused(t *testing.T) {
	inBubble(t, func(t *testing.T, r *rig) {
		pod := podOf(0)
		machine := r.cold(pod, hash)
		r.cluster.FailNext("Machine.Capture", &client.Failure{Class: client.Forbidden, Message: "not with this key"}, 1)
		r.Ready(pod, machine, hash)
		time.Sleep(10 * time.Second)
		r.Ready(pod, machine, hash)
		synctest.Wait()
		if n := r.captures(); n != 1 || len(r.points()) != 0 {
			t.Errorf("%d captures, points %v", n, r.points())
		}
		r.serves(machine, pod)
		time.Sleep(2 * time.Minute)
		if r.changes(rsUID) == 0 {
			t.Error("nobody is told to try again")
		}
		r.Ready(pod, machine, hash)
		synctest.Wait()
		r.one()
	})
}

func TestDiskNotLetGo(t *testing.T) {
	inBubble(t, func(t *testing.T, r *rig) {
		pod := podOf(0)
		machine := r.cold(pod, hash)
		r.cluster.FailNext("Machine.Capture", &client.Failure{Class: client.Conflict, Message: "another worker has the disk", Detail: &modelpb.DiskNotLetGo{Worker: "worker-2"}}, 4)
		r.Ready(pod, machine, hash)
		time.Sleep(time.Minute)
		if point := r.one(); !point.GetReady() {
			t.Errorf("the point %v", point)
		}
		if n := r.machine(machine.GetId()).GetLabels()[LabelCaptures]; r.captures() != 5 || n != "1" {
			t.Errorf("%d captures were asked for and %s counted, want 5 and 1", r.captures(), n)
		}
	}, fakecontrol.PointsReadyAtOnce())
}

func TestNotCaptured(t *testing.T) {
	for _, c := range []struct {
		name, started string
		labels        map[string]string
	}{
		{"started with other inputs", "other", nil},
		{"started without a label", "", nil},
		{"a fork", hash, map[string]string{state.LabelForkedFrom: "web-9"}},
		{"captured often", hash, map[string]string{LabelCaptures: "8"}},
		{"with a failed warmup", hash, map[string]string{LabelWarmup: warmupFailed}},
	} {
		t.Run(c.name, func(t *testing.T) {
			inBubble(t, func(t *testing.T, r *rig) {
				pod := podOf(0)
				machine := r.cold(pod, c.started)
				if c.labels != nil {
					r.must(r.labelMachine(t.Context(), machine, c.labels))
					machine = r.machine(machine.GetId())
				}
				r.Ready(pod, machine, hash)
				time.Sleep(time.Minute)
				if n := r.captures(); n != 0 {
					t.Errorf("%d captures", n)
				}
			})
		})
	}
}

func TestWarmup(t *testing.T) {
	inBubble(t, func(t *testing.T, r *rig) {
		var ran []string
		r.cluster.OnExec(func(_ context.Context, command fakecontrol.Command) (fakecontrol.Ran, error) {
			ran = append(ran, strings.Join(command.Args, "|"))
			if n := len(r.points()); n != 0 {
				t.Errorf("%d points before the warmup", n)
			}
			return fakecontrol.Ran{}, nil
		})
		pod := podOf(0, warmup("curl -s localhost"))
		r.Ready(pod, r.cold(pod, hash), hash)
		synctest.Wait()
		r.one()
		if !slices.Equal(ran, []string{"sh|-c|curl -s localhost"}) {
			t.Errorf("ran %q", ran)
		}
	})
}

func TestWarmupFails(t *testing.T) {
	for name, run := range map[string]func(context.Context) fakecontrol.Ran{
		"exits": func(context.Context) fakecontrol.Ran {
			return fakecontrol.Ran{Code: 3, Output: []byte("hunter2"), Errors: []byte("hunter2")}
		},
		"never ends": func(ctx context.Context) fakecontrol.Ran { <-ctx.Done(); return fakecontrol.Ran{} },
	} {
		t.Run(name, func(t *testing.T) {
			inBubble(t, func(t *testing.T, r *rig) {
				runs := 0
				r.cluster.OnExec(func(ctx context.Context, _ fakecontrol.Command) (fakecontrol.Ran, error) {
					runs++
					return run(ctx), nil
				})
				pods := podsOf(0, 3, warmup("warm"))
				r.add(pods...)
				r.ask(pods, hash)
				machine := r.cold(pods[0], hash)
				r.Ready(pods[0], machine, hash)
				time.Sleep(warmupTime + time.Second)
				if reasons := r.reasons(); !slices.Equal(reasons, []string{EventWarmupFailed}) || len(r.points()) != 0 {
					t.Fatalf("events %v, points %v", reasons, r.points())
				}
				if n := count(r.ask(pods[1:], hash)); n[ActionCold] != 2 {
					t.Errorf("the others: %v, want them cold", n)
				}
				r.restart()
				r.Ready(pods[0], r.machine(machine.GetId()), hash)
				time.Sleep(3 * time.Minute)
				if runs != 1 || r.captures() != 0 {
					t.Errorf("%d warmups and %d captures", runs, r.captures())
				}
				if strings.Contains(r.said(), "hunter2") {
					t.Error("what the command wrote is told")
				}
				r.serves(machine, pods[0])
			})
		})
	}
}

// The controller that comes after goes on with the capture, also when the source says nothing more.
func TestRestartDuringCapture(t *testing.T) {
	for _, again := range []bool{true, false} {
		t.Run(fmt.Sprint("Ready is called again: ", again), func(t *testing.T) {
			inBubble(t, func(t *testing.T, r *rig) {
				pod := podOf(0)
				machine := r.cold(pod, hash)
				r.Ready(pod, machine, hash)
				synctest.Wait()
				r.restart()
				if again {
					r.Ready(pod, machine, hash)
				}
				synctest.Wait()
				r.cluster.AdvancePoint(r.one().GetId())
				time.Sleep(time.Minute)
				if point := r.one(); point.GetPinned() == nil || r.captures() != 1 {
					t.Errorf("%d captures, the point %v", r.captures(), point)
				}
				r.wants(podOf(1), ActionFork)
				if reasons := r.reasons(); !slices.Equal(reasons, []string{EventCaptured}) {
					t.Errorf("events %v", reasons)
				}
			})
		})
	}
}

// Only the replica that is captured is told to keep others waiting, and only until its point is ready or will not be.
func TestReadyWhileCaptured(t *testing.T) {
	var first *clusterpb.Placed
	for _, c := range []struct {
		name string
		test func(t *testing.T, r *rig, is func(n int, want bool, when string))
		with []fakecontrol.Option
	}{
		{"it becomes the point", func(_ *testing.T, r *rig, is func(int, bool, string)) {
			is(0, true, "at first")
			is(1, false, "as the second")
			synctest.Wait()
			is(0, true, "while the point is written")
			is(1, false, "while that is written")
			told := r.changes(rsUID)
			r.cluster.AdvancePoint(r.one().GetId())
			synctest.Wait()
			if r.changes(rsUID) == told {
				r.t.Error("nobody is told that it is over")
			}
			is(0, false, "once the point is ready")
		}, nil},
		{"as soon as the pods hear of it", func(t *testing.T, r *rig, is func(int, bool, string)) {
			is(0, true, "at first")
			var last atomic.Bool // some hear of the capture before it is over
			last.Store(true)
			r.mu.Lock()
			r.onTell = func(types.UID) { last.Store(r.Ready(podOf(0), first, hash)) }
			r.mu.Unlock()
			synctest.Wait()
			if last.Load() {
				t.Error("those who were told heard that it goes on")
			}
		}, []fakecontrol.Option{fakecontrol.PointsReadyAtOnce()}},
		{"its capture is refused", func(_ *testing.T, r *rig, is func(int, bool, string)) {
			r.cluster.FailNext("Machine.Capture", &client.Failure{Class: client.Forbidden, Message: "not with this key"}, 1)
			is(0, true, "at first")
			synctest.Wait()
			if r.changes(rsUID) == 0 {
				r.t.Error("nobody is told that it may serve")
			}
			is(0, false, "once it failed")
		}, nil},
		{"another controller had it captured", func(_ *testing.T, r *rig, is func(int, bool, string)) {
			is(0, true, "at first")
			synctest.Wait()
			r.restart()
			is(0, true, "after the restart")
			synctest.Wait()
			is(0, true, "while the point is written")
			is(1, false, "as the second")
		}, nil},
		{"another controller had another captured", func(_ *testing.T, r *rig, is func(int, bool, string)) {
			is(0, true, "at first")
			synctest.Wait()
			r.restart()
			synctest.Wait()
			is(1, false, "while the other is captured")
		}, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			inBubble(t, func(t *testing.T, r *rig) {
				pods := podsOf(0, 2)
				machines := []*clusterpb.Placed{r.cold(pods[0], hash), r.cold(pods[1], hash)}
				first = machines[0]
				c.test(t, r, func(n int, want bool, when string) {
					t.Helper()
					if got := r.Ready(pods[n], machines[n], hash); got != want {
						t.Errorf("%s, of %s: %v, want %v", when, pods[n].Name, got, want)
					}
				})
			}, c.with...)
		})
	}
}

// A point whose capture never ends is given up, and another is made.
func TestCaptureNeverEnds(t *testing.T) {
	inBubble(t, func(t *testing.T, r *rig) {
		pod := podOf(0)
		machine := r.cold(pod, hash)
		r.Ready(pod, machine, hash)
		synctest.Wait()
		stuck := r.one().GetId()
		for range 15 {
			time.Sleep(time.Minute)
			r.Ready(pod, r.machine(machine.GetId()), hash)
		}
		if point := r.one(); point.GetId() == stuck {
			t.Errorf("the point is still %v", point)
		}
	})
}

func TestSourceStopsDuringCapture(t *testing.T) {
	inBubble(t, func(t *testing.T, r *rig) {
		pods := podsOf(0, 2)
		first, second := r.cold(pods[0], hash), r.cold(pods[1], hash)
		r.Ready(pods[0], first, hash)
		r.Ready(pods[1], second, hash)
		synctest.Wait()
		lost := r.one()
		if lost.GetOf() != first.GetId() {
			t.Fatalf("the point is of %s", lost.GetOf())
		}
		_, err := r.api.Machine.Stop(t.Context(), &machinepb.StopRequest{Machine: first.GetId()})
		r.must(err)
		time.Sleep(5 * time.Minute)
		if point := r.one(); point.GetOf() != second.GetId() {
			t.Errorf("the point %v, want one of the second replica", point)
		}
	})
}

func TestCapturesAtOnce(t *testing.T) {
	inBubble(t, func(t *testing.T, r *rig) {
		for n := range 6 {
			for replica := range 2 {
				uid := types.UID(fmt.Sprintf("%04x%s", 0xa000+n, rsUID[4:]))
				pod := podOf(replica, of(uid, fmt.Sprint("tmpl", n)))
				r.Ready(pod, r.cold(pod, hash), hash)
			}
		}
		synctest.Wait()
		points := r.points()
		if len(points) != capturesAtOnce {
			t.Fatalf("%d captures at once, want %d", len(points), capturesAtOnce)
		}
		for _, point := range points {
			r.cluster.AdvancePoint(point.GetId())
		}
		synctest.Wait()
		sets := map[string]bool{}
		for _, point := range r.points() {
			sets[point.GetLabels()[state.LabelRSUID]] = true
		}
		if len(sets) != 6 || r.captures() != 6 {
			t.Errorf("%d captures for %d ReplicaSets, want 6 for 6", r.captures(), len(sets))
		}
	})
}

// release calls Release in the background, and says how long it took.
func (r *rig) release(ctx context.Context, machine string) (<-chan error, func() time.Duration) {
	done, began := make(chan error, 1), time.Now()
	var took time.Duration
	go func() {
		err := r.Release(ctx, machine)
		took = time.Since(began)
		done <- err
	}()
	return done, func() time.Duration { return took }
}

func TestRelease(t *testing.T) {
	for _, restart := range []bool{false, true} {
		t.Run(fmt.Sprint("after a restart: ", restart), func(t *testing.T) {
			inBubble(t, func(t *testing.T, r *rig) {
				pod, other := podOf(0), podOf(1)
				machine, free := r.cold(pod, hash), r.cold(other, hash)
				r.Ready(pod, machine, hash)
				synctest.Wait()
				if restart {
					r.restart()
				}
				began := time.Now()
				if err := r.Release(t.Context(), free.GetId()); err != nil || time.Since(began) != 0 {
					t.Errorf("a machine that nobody needs: %v after %v", err, time.Since(began))
				}
				done, took := r.release(t.Context(), machine.GetId())
				time.Sleep(5 * time.Second)
				select {
				case err := <-done:
					t.Fatalf("it is let go during the capture: %v", err)
				default:
				}
				r.cluster.AdvancePoint(r.one().GetId())
				if err := <-done; err != nil || took() > 6*time.Second {
					t.Errorf("%v after %v", err, took())
				}
			})
		})
	}
}

func TestReleaseIsBounded(t *testing.T) {
	inBubble(t, func(t *testing.T, r *rig) {
		pod := podOf(0)
		machine := r.cold(pod, hash)
		r.Ready(pod, machine, hash)
		synctest.Wait()
		short, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		done, _ := r.release(short, machine.GetId())
		if err := <-done; err == nil {
			t.Error("the caller's end is no error")
		}
		done, took := r.release(t.Context(), machine.GetId())
		if err := <-done; err != nil || took() != 20*time.Second {
			t.Errorf("%v after %v more, want 20 s", err, took())
		}
	})
}

// A capture that was not asked for yet is dropped.
func TestReleaseDuringWarmup(t *testing.T) {
	inBubble(t, func(t *testing.T, r *rig) {
		r.cluster.OnExec(func(ctx context.Context, _ fakecontrol.Command) (fakecontrol.Ran, error) {
			<-ctx.Done()
			return fakecontrol.Ran{}, nil
		})
		pod := podOf(0, warmup("sleep 100"))
		machine := r.cold(pod, hash)
		r.Ready(pod, machine, hash)
		synctest.Wait()
		done, took := r.release(t.Context(), machine.GetId())
		if err := <-done; err != nil || took() > time.Second {
			t.Errorf("%v after %v", err, took())
		}
		r.Ready(pod, machine, hash)
		time.Sleep(time.Minute)
		if r.captures() != 0 || len(r.reasons()) != 0 {
			t.Errorf("%d captures, events %v", r.captures(), r.reasons())
		}
	})
}
