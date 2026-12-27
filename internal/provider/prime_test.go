package provider

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/Manuel-dev01/vxlet/internal/forkscale"
	sleeping "github.com/Manuel-dev01/vxlet/internal/idle"
	"github.com/Manuel-dev01/vxlet/internal/metrics"
	"github.com/Manuel-dev01/vxlet/internal/metrics/metricstest"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

const primeCommand = "curl -s http://127.0.0.1/"

// primedBy has a pod primed, and at the time that when says, if it is given.
func primedBy(when ...string) func(*corev1.Pod) {
	return func(pod *corev1.Pod) {
		pod.Annotations[forkscale.AnnotationPrime] = primeCommand
		for _, one := range when {
			pod.Annotations[forkscale.AnnotationPrimeWhen] = one
		}
	}
}

// primeRuns plays the prime commands. Each runs until it is let go, or its time is over.
type primeRuns struct {
	mu      sync.Mutex
	began   []string // the machines, in order
	running int
	most    int // that ran at a time
	goes    chan int32
}

func (r *rig) primes() *primeRuns {
	p := &primeRuns{goes: make(chan int32, 100)}
	r.cluster.OnExec(func(ctx context.Context, command fakecontrol.Command) (fakecontrol.Ran, error) {
		if !slices.Equal(command.Args, []string{"sh", "-c", primeCommand}) {
			return fakecontrol.Ran{}, nil
		}
		p.mu.Lock()
		p.began = append(p.began, command.Machine)
		p.running++
		p.most = max(p.most, p.running)
		p.mu.Unlock()
		defer func() { p.mu.Lock(); p.running--; p.mu.Unlock() }()
		select {
		case code := <-p.goes:
			return fakecontrol.Ran{Code: code, Output: []byte("hunter2")}, nil
		case <-ctx.Done():
			return fakecontrol.Ran{}, ctx.Err()
		}
	})
	return p
}

func (p *primeRuns) count() (began, running, most int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.began), p.running, p.most
}

func (r *rig) primedIs(pod *corev1.Pod, want corev1.ConditionStatus, reason string) {
	r.t.Helper()
	r.until(fmt.Sprintf("%s has Primed %s %s", pod.Name, want, reason), func() bool {
		got := conditionOf(r.status(pod), Primed)
		return got.Status == want && got.Reason == reason
	})
}

// wavers says whether a pod was ever told not to be Ready after it was.
func (r *rig) wavers(pod *corev1.Pod) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	var was bool
	for _, one := range r.told {
		if one.UID != pod.UID {
			continue
		}
		now := is(one.Status, corev1.PodReady)
		if was && !now {
			return true
		}
		was = was || now
	}
	return false
}

// Each fork runs the command before it is Ready, two at a time, and the first replica does not run it.
func TestPrimeBeforeReady(t *testing.T) {
	t.Parallel()
	r := newRig(t, fakecontrol.PointsReadyAtOnce())
	r.Metrics = metrics.New("test")
	runs := r.primes()
	first := r.pointOf(primedBy())
	if conditionOf(r.status(first), Primed).Type != "" {
		t.Error("the first replica has the condition")
	}
	var pods []*corev1.Pod
	for n := range 4 {
		pods = append(pods, replica(n+1, primedBy()))
		r.create(pods[n])
	}
	r.until("two are primed", func() bool { _, running, _ := runs.count(); return running == 2 })
	for _, pod := range pods {
		r.primedIs(pod, corev1.ConditionUnknown, primeWaits)
		if c := conditionOf(r.status(pod), corev1.PodReady); c.Status != corev1.ConditionFalse || !strings.Contains(c.Message, "vxlet.dev/prime") {
			t.Errorf("%s: %+v", pod.Name, c)
		}
	}
	time.Sleep(100 * time.Millisecond)
	if began, _, _ := runs.count(); began != 2 {
		t.Errorf("%d run at once", began)
	}
	for range pods {
		runs.goes <- 0
	}
	for _, pod := range pods {
		r.ready(pod)
		r.primedIs(pod, corev1.ConditionTrue, "")
	}
	if n := r.forked(append(pods, first)...); n != 4 {
		t.Errorf("%d were forked", n)
	}
	runs.mu.Lock()
	defer runs.mu.Unlock()
	if slices.Contains(runs.began, r.machineOf(first).GetId()) || len(runs.began) != 4 || runs.most != 2 {
		t.Errorf("it ran in %v, %d at a time", runs.began, runs.most)
	}
	r.until("the starts are kept", func() bool { return len(r.Starts()) == 5 })
	for _, s := range r.Starts() {
		switch {
		case !s.Forked && (s.Prime != "" || !s.Primed.IsZero()):
			t.Errorf("the first replica has %+v", s)
		case s.Forked && (s.Prime != "ok" || s.Priming.Before(s.Identified) || s.Primed.Before(s.Priming) || s.Ready.Before(s.Primed)):
			t.Errorf("a fork has %+v", s)
		}
	}
	if got := metricstest.Read(t, r.Metrics)[`vxlet_forkscale_prime_seconds_count{outcome="ok"}`]; got != 4 {
		t.Errorf("%v primes are counted", got)
	}
}

// Whatever becomes of the command, the fork is Ready, is told why it is not primed, and stays the same machine.
func TestPrimeNeverFailsAFork(t *testing.T) {
	for name, c := range map[string]struct {
		set           func(*rig, *primeRuns)
		reason, event string
		outcome       metrics.PrimeOutcome
	}{
		"it fails":       {func(_ *rig, p *primeRuns) { p.goes <- 7 }, "CommandFailed", "Warning PrimeFailed The vxlet.dev/prime command failed: it exited with code 7", metrics.PrimeFailed},
		"it takes long":  {func(r *rig, _ *primeRuns) { r.primeTime = time.Second }, "CommandTooSlow", "Warning PrimeFailed The vxlet.dev/prime command failed: it had not ended after 1s", metrics.PrimeLate},
		"it is not made": {func(r *rig, _ *primeRuns) { r.cluster.FailNext("Inside.Exec", fakecontrol.OutcomeUnknown("gone"), 1) }, "CommandFailed", "Warning PrimeFailed", metrics.PrimeFailed},
		"it has no turn": {func(r *rig, _ *primeRuns) {
			r.primeWait = 300 * time.Millisecond
			r.Provider.primes.forms("another", "", time.Minute)
		}, "NoTurnInTime", "Warning PrimeSkipped The vxlet.dev/prime command was not run", metrics.PrimeSkipped},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := newRig(t, fakecontrol.PointsReadyAtOnce())
			first := r.pointOf(primedBy())
			c.set(r, r.primes())
			second := replica(1, primedBy())
			r.create(second)
			r.ready(second)
			r.primedIs(second, corev1.ConditionFalse, c.reason)
			r.happened(c.event)
			if n := len(r.forkCreates()); n != 1 || r.forked(first, second) != 1 || r.container(second).RestartCount != 0 {
				t.Errorf("%d forks were made, %d restarts", n, r.container(second).RestartCount)
			}
			r.until("the starts are kept", func() bool { return len(r.Starts()) == 2 })
			if got := r.Starts()[1]; got.Prime != string(c.outcome) || got.Primed.IsZero() {
				t.Errorf("the start is %+v", got)
			}
			r.mu.Lock()
			defer r.mu.Unlock()
			for _, one := range r.told {
				if strings.Contains(fmt.Sprint(one.Status), "hunter2") {
					t.Fatalf("told what the command wrote: %+v", one.Status)
				}
			}
		})
	}
}

// With after-ready the pod serves at once, and stays so while it is primed.
func TestPrimeAfterReady(t *testing.T) {
	t.Parallel()
	r := newRig(t, fakecontrol.PointsReadyAtOnce())
	r.pointOf(primedBy(forkscale.PrimeAfterReady))
	runs := r.primes()
	second := replica(1, primedBy(forkscale.PrimeAfterReady))
	r.create(second)
	r.ready(second)
	r.until("the command runs", func() bool { _, running, _ := runs.count(); return running == 1 })
	r.primedIs(second, corev1.ConditionUnknown, primeWaits)
	runs.goes <- 0
	r.primedIs(second, corev1.ConditionTrue, "")
	if r.wavers(second) {
		t.Error("it was not Ready for a while")
	}
	if got := r.Starts(); len(got) != 2 || got[1].Prime != "ok" || got[1].Primed.Before(got[1].Told) {
		t.Errorf("the starts are %+v", got)
	}
}

// A controller that starts anew leaves a primed pod alone, and goes on with one that was in the middle.
func TestPrimeOverARestart(t *testing.T) {
	t.Run("of a pod that is primed", func(t *testing.T) {
		t.Parallel()
		r := newRig(t, fakecontrol.PointsReadyAtOnce())
		r.pointOf(primedBy())
		runs := r.primes()
		runs.goes <- 0
		second := replica(1, primedBy())
		r.create(second)
		r.ready(second)
		r.restart()
		r.until("it is taken up", func() bool { return len(r.Running()) == 2 })
		time.Sleep(200 * time.Millisecond)
		if began, _, _ := runs.count(); began != 1 || r.wavers(second) {
			t.Errorf("the command ran %d times; not Ready for a while: %v", began, r.wavers(second))
		}
	})
	t.Run("of a pod that nobody said was to be primed", func(t *testing.T) {
		t.Parallel()
		r := newRig(t, fakecontrol.PointsReadyAtOnce())
		r.pointOf()
		runs := r.primes()
		second := replica(1)
		r.create(second)
		r.ready(second)
		now, err := r.Provider.Pods.Pods("default").Get(second.Name)
		if err != nil {
			t.Fatal(err)
		}
		now = now.DeepCopy()
		primedBy()(now)
		if err := r.kube.Tracker().Update(corev1.SchemeGroupVersion.WithResource("pods"), now, now.Namespace); err != nil {
			t.Fatal(err)
		}
		_ = r.pods.Update(now)
		r.restart()
		r.until("it is taken up", func() bool { return len(r.Running()) == 2 })
		time.Sleep(200 * time.Millisecond)
		if began, _, _ := runs.count(); began != 0 || r.wavers(second) {
			t.Errorf("the command ran %d times; not Ready for a while: %v", began, r.wavers(second))
		}
	})
	for _, when := range []string{forkscale.PrimeBeforeReady, forkscale.PrimeAfterReady} {
		t.Run("in the middle, "+when, func(t *testing.T) {
			t.Parallel()
			r := newRig(t, fakecontrol.PointsReadyAtOnce())
			r.pointOf(primedBy(when))
			runs := r.primes()
			second := replica(1, primedBy(when))
			r.create(second)
			r.until("the command runs", func() bool { _, running, _ := runs.count(); return running == 1 })
			r.primedIs(second, corev1.ConditionUnknown, primeWaits)
			behind := when == forkscale.PrimeAfterReady
			if behind {
				r.ready(second)
			}
			r.restart()
			r.until("it runs again", func() bool { began, running, _ := runs.count(); return began == 2 && running == 1 })
			if !behind && r.readyOnce(second) {
				t.Error("it was Ready before it was primed")
			}
			runs.goes <- 0
			r.primedIs(second, corev1.ConditionTrue, "")
			r.ready(second)
			if r.wavers(second) {
				t.Error("it was not Ready for a while")
			}
		})
	}
}

// What a pod asks for and does not get is told once, when its machine is made.
func TestPrimeIsToldOf(t *testing.T) {
	t.Run("a pod that does not scale by fork", func(t *testing.T) {
		t.Parallel()
		r := newRig(t)
		runs := r.primes()
		pod := podOf("web", func(pod *corev1.Pod) { pod.Annotations = map[string]string{} }, primedBy())
		r.create(pod)
		r.ready(pod)
		r.happened("Warning PrimeIgnored vxlet.dev/prime is not run")
		if began, _, _ := runs.count(); began != 0 || conditionOf(r.status(pod), Primed).Type != "" {
			t.Errorf("the command ran %d times", began)
		}
	})
	t.Run("another word", func(t *testing.T) {
		t.Parallel()
		r := newRig(t, fakecontrol.PointsReadyAtOnce())
		r.pointOf(primedBy("later"))
		r.happened(`Warning UnknownPrimeWhen vxlet.dev/prime-when: "later" is neither before-ready nor after-ready`)
		runs := r.primes()
		second := replica(1, primedBy("later"))
		r.create(second)
		r.until("the command runs", func() bool { _, running, _ := runs.count(); return running == 1 })
		if r.readyOnce(second) {
			t.Error("it is not taken for before-ready")
		}
		runs.goes <- 0
		r.ready(second)
	})
}

// A pod without the annotation is forked as ever: nothing runs in it, and nothing is said.
func TestNoPrime(t *testing.T) {
	t.Parallel()
	r := newRig(t, fakecontrol.PointsReadyAtOnce())
	r.pointOf()
	runs := r.primes()
	second := replica(1)
	r.create(second)
	r.ready(second)
	r.until("the starts are kept", func() bool { return len(r.Starts()) == 2 })
	if began, _, _ := runs.count(); began != 0 || conditionOf(r.status(second), Primed).Type != "" || r.Starts()[1].Prime != "" {
		t.Errorf("the command ran %d times: %+v", began, r.Starts()[1])
	}
}

// A pod that is deleted while it is primed goes at once, and is not Ready on its way out.
func TestDeletedWhilePrimed(t *testing.T) {
	t.Parallel()
	r := newRig(t, fakecontrol.PointsReadyAtOnce())
	r.pointOf(primedBy())
	runs := r.primes()
	second := replica(1, primedBy())
	r.create(second)
	r.until("the command runs", func() bool { _, running, _ := runs.count(); return running == 1 })
	if err := r.DeletePod(t.Context(), second); err != nil {
		t.Fatal(err)
	}
	r.gone(second)
	r.until("it is gone", func() bool { return len(r.machines()) == 1 })
	if _, running, _ := runs.count(); running != 0 || r.readyOnce(second) {
		t.Errorf("%d commands run; it was Ready: %v", running, r.readyOnce(second))
	}
	r.Provider.primes.mu.Lock()
	defer r.Provider.primes.mu.Unlock()
	runsLeft := 0
	for _, n := range r.Provider.primes.running {
		runsLeft += n
	}
	if q := &r.Provider.primes; runsLeft != 0 || len(q.waiting) != 0 || len(q.forming) != 0 {
		t.Errorf("left in the queue: %+v, %+v, %+v", q.running, q.waiting, q.forming)
	}
}

// The turns: two for each worker, forks without an identity first, and pods that are Ready last.
func TestPrimeTurns(t *testing.T) {
	t.Parallel()
	var q primes
	got, frees := make(chan string, 10), map[string]func(){}
	var mu sync.Mutex
	ask := func(name, on string, atMost time.Duration) {
		q.mu.Lock()
		before := len(q.waiting)
		q.mu.Unlock()
		go func() {
			free, ok := q.turn(t.Context(), on, atMost)
			if !ok {
				name = "not " + name
			}
			mu.Lock()
			frees[name] = free
			mu.Unlock()
			got <- name
		}()
		for end := time.Now().Add(50 * time.Millisecond); time.Now().Before(end); time.Sleep(time.Millisecond) {
			q.mu.Lock()
			now := len(q.waiting)
			q.mu.Unlock()
			if now > before {
				return
			}
		}
	}
	want := func(names ...string) {
		t.Helper()
		var have []string
		for range names {
			select {
			case name := <-got:
				have = append(have, name)
			case <-time.After(5 * time.Second):
				t.Fatalf("got %v, want %v", have, names)
			}
		}
		slices.Sort(have)
		if !slices.Equal(have, names) {
			t.Fatalf("got %v, want %v", have, names)
		}
		select {
		case more := <-got:
			t.Fatalf("%s had a turn as well", more)
		case <-time.After(30 * time.Millisecond):
		}
	}
	free := func(name string) { mu.Lock(); defer mu.Unlock(); frees[name]() }

	q.forms("fork", "", time.Minute) // nobody knows yet where it comes to be
	ask("behind", "a", 0)
	ask("one", "a", time.Minute)
	ask("two", "a", time.Minute)
	ask("three", "a", time.Minute)
	ask("other", "b", time.Minute)
	want()
	q.forms("fork", "a", time.Minute)
	want("other")
	q.formed("fork")
	want("one", "two")
	ask("late", "a", 50*time.Millisecond)
	want("not late")
	free("one")
	want("three") // which came after the one that is Ready already
	free("two")
	want("behind")
	free("three")
	free("behind")

	for i := range 3 { // one that cannot have an identity keeps the others for a while only
		q.forms(types.UID(fmt.Sprint(i)), "a", 100*time.Millisecond)
	}
	ask("after all", "a", time.Minute)
	want("after all")
}

// How the condition reads in the table of kubectl vxlet status.
func TestPrimeOf(t *testing.T) {
	at := time.Unix(1e9, 0)
	for want, is := range map[string]*corev1.PodCondition{
		"": nil, "ok": {Status: corev1.ConditionTrue}, "waiting": {Status: corev1.ConditionUnknown, Reason: primeWaits},
		"failed": {Status: corev1.ConditionFalse, Reason: "CommandFailed"}, "late": {Status: corev1.ConditionFalse, Reason: "CommandTooSlow"},
		"skipped": {Status: corev1.ConditionFalse, Reason: "NoTurnInTime"}, "no": {Status: corev1.ConditionFalse, Reason: primeNoMemory},
	} {
		pod := &corev1.Pod{}
		if is != nil {
			is.Type, is.LastTransitionTime.Time = Primed, at
			pod.Status.Conditions = []corev1.PodCondition{*is}
		}
		if got, since := PrimeOf(pod); got != want || since.IsZero() != (is == nil) {
			t.Errorf("%+v is %q since %v, want %q", is, got, since, want)
		}
	}
}

// A pod whose container was started again has no memory of another, and is not primed for it.
func TestPrimeAfterItsContainerStartedAgain(t *testing.T) {
	t.Parallel()
	r := newRig(t, fakecontrol.PointsReadyAtOnce())
	r.pointOf(primedBy())
	runs := r.primes()
	second := replica(1, primedBy())
	r.create(second)
	r.until("the command runs", func() bool { _, running, _ := runs.count(); return running == 1 })
	if _, err := r.api.Machine.Stop(t.Context(), &machinepb.StopRequest{Machine: r.machineOf(second).GetId(), Force: proto.Bool(true)}); err != nil {
		t.Fatal(err)
	}
	r.ready(second)
	r.primedIs(second, corev1.ConditionFalse, primeNoMemory)
	if began, running, _ := runs.count(); began != 1 || running != 0 {
		t.Errorf("the command ran %d times, and %d run", began, running)
	}
}

// A pod that is primed behind its being Ready does not go to sleep in the middle.
func TestNoSleepWhilePrimed(t *testing.T) {
	t.Parallel()
	r := newRig(t, fakecontrol.PointsReadyAtOnce())
	sleeps := func(pod *corev1.Pod) { pod.Annotations[sleeping.AnnotationAfter] = "10m" }
	r.pointOf(primedBy(forkscale.PrimeAfterReady), sleeps)
	runs := r.primes()
	second := replica(1, primedBy(forkscale.PrimeAfterReady), sleeps)
	r.create(second)
	r.ready(second)
	r.until("the command runs", func() bool { _, running, _ := runs.count(); return running == 1 })
	awake := func() bool {
		return slices.ContainsFunc(r.Sleepers(), func(one sleeping.Pod) bool { return one.UID == second.UID && one.State == sleeping.Awake })
	}
	r.Wake()
	time.Sleep(100 * time.Millisecond)
	if awake() {
		t.Error("it may sleep while the command runs")
	}
	runs.goes <- 0
	r.until("it may sleep", awake)
}
