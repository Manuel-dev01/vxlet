package forkscale

import (
	"errors"
	"maps"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/Manuel-dev01/vxlet/internal/mapping"
	"github.com/Manuel-dev01/vxlet/internal/state"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

// ask has all pods call Next at one moment.
func (r *rig) ask(pods []*corev1.Pod, hash string) map[string]Decision {
	r.t.Helper()
	var mu sync.Mutex
	got := map[string]Decision{}
	var all sync.WaitGroup
	for _, pod := range pods {
		all.Go(func() {
			decision, _, err := r.Next(r.t.Context(), pod, hash)
			if err != nil {
				r.t.Error(err)
			}
			mu.Lock()
			defer mu.Unlock()
			got[pod.Name] = decision
		})
	}
	all.Wait()
	return got
}

func count(decisions map[string]Decision) map[Action]int {
	n := map[Action]int{}
	for _, one := range decisions {
		n[one.Action]++
	}
	return n
}

func podsOf(from, to int, changes ...func(*corev1.Pod)) (pods []*corev1.Pod) {
	for n := from; n < to; n++ {
		pods = append(pods, podOf(n, changes...))
	}
	return pods
}

func TestFiftyAtOnce(t *testing.T) {
	inBubble(t, func(t *testing.T, r *rig) {
		pods := podsOf(0, 50)
		r.add(pods...)
		before := len(r.cluster.Calls())
		got := r.ask(pods, hash)
		if n := count(got); n[ActionCold] != 1 || n[ActionWait] != 49 {
			t.Fatalf("%v, want 1 cold start and 49 waits", n)
		}
		if got["web-0"].Action != ActionCold {
			t.Error("the oldest pod waits")
		}
		if calls := r.cluster.Calls()[before:]; len(calls) > 2 {
			t.Errorf("%d calls of the API: %v", len(calls), calls)
		}
		if one := got["web-7"]; one.Until.IsZero() || one.Message == "" {
			t.Errorf("a pod waits with %+v", one)
		}

		// The one that starts cold goes on being told so, and the others wait until the hold is over.
		time.Sleep(30 * time.Second)
		if n := count(r.ask(pods, hash)); n[ActionCold] != 1 || n[ActionWait] != 49 {
			t.Errorf("after 30 s: %v", n)
		}
		time.Sleep(30 * time.Second)
		if n := count(r.ask(pods, hash)); n[ActionCold] != 50 {
			t.Errorf("after the hold: %v", n)
		}
	})
}

// The oldest pod may never ask: its worker can be held up by a ConfigMap that is not there.
func TestOldestDoesNotAsk(t *testing.T) {
	inBubble(t, func(t *testing.T, r *rig) {
		pods := podsOf(0, 10)
		r.add(pods...)
		got := r.ask(pods[1:], hash)
		if n := count(got); n[ActionWait] != 9 {
			t.Fatalf("%v, want 9 waits", n)
		}
		until := got["web-5"].Until
		if wait := time.Until(until); wait <= 0 || wait > 2*time.Second {
			t.Errorf("they wait %v for the oldest", wait)
		}
		time.Sleep(time.Until(until))
		if n := count(r.ask(pods[1:], hash)); n[ActionCold] != 1 || n[ActionWait] != 8 {
			t.Errorf("%v, want 1 cold start and 8 waits", n)
		}
	})
}

// A pod that the lister does not have yet, and pods whose lister knows nobody, are no reason for a second
// cold start.
func TestListerLags(t *testing.T) {
	inBubble(t, func(t *testing.T, r *rig) {
		pods := podsOf(0, 20)
		if n := count(r.ask(pods, hash)); n[ActionCold] != 1 || n[ActionWait] != 19 {
			t.Errorf("%v, want 1 cold start and 19 waits", n)
		}
	})
}

func TestFirstReplicaIsLost(t *testing.T) {
	inBubble(t, func(t *testing.T, r *rig) {
		pods := podsOf(0, 6)
		r.add(pods...)
		r.ask(pods, hash)
		began := time.Now()
		time.Sleep(20 * time.Second)
		deleted := pods[0].DeepCopy()
		deleted.DeletionTimestamp = &metav1.Time{Time: time.Now()}
		r.add(deleted)
		got := r.ask(pods[1:], hash)
		if n := count(got); n[ActionCold] != 1 || n[ActionWait] != 4 {
			t.Fatalf("after the first was deleted: %v, want 1 cold start and 4 waits", n)
		}
		// Its successor is no reason to wait the whole time again.
		for name, one := range got {
			if hold := one.Until.Sub(began); one.Action == ActionWait && hold != defaultHold {
				t.Errorf("%s waits %v in all, want %v", name, hold, defaultHold)
			}
		}
		time.Sleep(time.Until(began.Add(defaultHold)))
		if n := count(r.ask(pods[1:], hash)); n[ActionCold] != 5 {
			t.Errorf("after the hold: %v", n)
		}
	})
}

// A controller that starts anew gives every pod the answer that it had.
func TestNextAfterRestart(t *testing.T) {
	for _, c := range []struct {
		name  string
		begin func(r *rig, first *corev1.Pod)
		want  map[Action]int
	}{
		{"nobody has a machine", func(*rig, *corev1.Pod) {}, map[Action]int{ActionCold: 1, ActionWait: 7}},
		{"the first has a machine", func(r *rig, first *corev1.Pod) { r.cold(first, hash) }, map[Action]int{ActionCold: 1, ActionWait: 7}},
		{"the point is being written", func(r *rig, first *corev1.Pod) {
			r.Ready(first, r.cold(first, hash), hash)
			synctest.Wait()
		}, map[Action]int{ActionWait: 8}},
		{"the point is ready", func(r *rig, first *corev1.Pod) { r.captured(first) }, map[Action]int{ActionFork: 8}},
	} {
		t.Run(c.name, func(t *testing.T) {
			inBubble(t, func(t *testing.T, r *rig) {
				pods := podsOf(0, 8)
				r.add(pods...)
				r.ask(pods, hash)
				c.begin(r, pods[0])
				before := r.ask(pods, hash)
				r.restart()
				after := r.ask(pods, hash)
				if n := count(before); !maps.Equal(n, c.want) {
					t.Errorf("%v before the restart, want %v", n, c.want)
				}
				for name := range before {
					if before[name].Action != after[name].Action {
						t.Errorf("%s: %+v before the restart and %+v after it", name, before[name], after[name])
					}
				}
			})
		})
	}
}

// Machines that are no first replica are not waited for.
func TestStartedCold(t *testing.T) {
	inBubble(t, func(t *testing.T, r *rig) {
		pods := podsOf(0, 5)
		r.cold(pods[0], "other inputs")
		_, err := r.api.Machine.Stop(t.Context(), &machinepb.StopRequest{Machine: r.cold(pods[1], hash).GetId()})
		r.must(err)
		r.cluster.Idle()
		r.cold(pods[2], hash)
		_ = r.pods.Delete(pods[2]) // and its machine is yet to be removed
		r.add(pods[3:]...)
		if got := r.ask(pods[3:], hash); got["web-3"].Action != ActionCold || got["web-4"].Action != ActionWait {
			t.Errorf("%+v", got)
		}
		time.Sleep(20 * time.Second)

		// One that started before is, for the rest of the time that it is worth.
		r.cold(pods[3], hash)
		time.Sleep(20 * time.Second)
		r.restart()
		if got := r.wants(podOf(5), ActionWait); time.Until(got.Until) != defaultHold-20*time.Second {
			t.Errorf("it waits %v more", time.Until(got.Until))
		}
	})
}

func TestForkTwiceThenCold(t *testing.T) {
	inBubble(t, func(t *testing.T, r *rig) {
		first, pod, other := podOf(0), podOf(1), podOf(2)
		_, point := r.captured(first)
		r.add(pod, other)
		for try := range forkTries {
			got, from := r.next(pod, hash)
			if got.Action != ActionFork || from.GetId() != point.GetId() {
				t.Fatalf("try %d: %+v from %v", try+1, got, from)
			}
			r.Forked(pod, from.GetId(), errors.New("the agent did not answer"))
		}
		r.wants(pod, ActionCold)
		r.wants(other, ActionFork)
	})
}

func TestUnsafe(t *testing.T) {
	named := func(pod *corev1.Pod) {
		pod.Spec.Containers[0].Env = []corev1.EnvVar{fromField("NAME", "metadata.name")}
		pod.Spec.RestartPolicy = corev1.RestartPolicyOnFailure
	}
	inBubble(t, func(t *testing.T, r *rig) {
		before := len(r.cluster.Calls())
		pods := podsOf(0, 5, named)
		r.add(pods...)
		if n := count(r.ask(pods, hash)); n[ActionCold] != 5 {
			t.Errorf("%v, want 5 cold starts", n)
		}
		r.ask(pods, hash)
		if reasons := r.reasons(); len(reasons) != 1 || reasons[0] != EventUnsafe {
			t.Fatalf("events %v, want one", reasons)
		}
		event := r.events[0]
		if event.kind != corev1.EventTypeWarning || event.about.Kind != "ReplicaSet" || event.about.Name != "web-"+template || event.about.UID != rsUID ||
			!strings.Contains(event.message, string(ReasonEnv)) || !strings.Contains(event.message, string(ReasonRestartPolicy)) {
			t.Errorf("%+v", event)
		}
		if calls := r.cluster.Calls()[before:]; len(calls) != 0 {
			t.Errorf("the API was called: %v", calls)
		}
		machine := r.cold(pods[0], hash)
		r.Ready(pods[0], machine, hash)
		synctest.Wait()
		if points := r.points(); len(points) != 0 {
			t.Errorf("a pod that cannot be forked was captured: %v", points)
		}
	})
}

func TestNotForForks(t *testing.T) {
	inBubble(t, func(t *testing.T, r *rig) {
		_, _ = r.captured(podOf(0))
		for name, change := range map[string]func(*corev1.Pod){
			"no annotation":    func(p *corev1.Pod) { delete(p.Annotations, AnnotationScale) },
			"another value":    func(p *corev1.Pod) { p.Annotations[AnnotationScale] = "cold" },
			"no owner":         func(p *corev1.Pod) { p.OwnerReferences = nil },
			"of a StatefulSet": func(p *corev1.Pod) { p.OwnerReferences[0].Kind = "StatefulSet" },
		} {
			pod := podOf(1, change)
			if Wants(pod) {
				t.Errorf("%s: it wants to be forked", name)
			}
			r.wants(pod, ActionCold)
		}
		if reasons := r.reasons(); len(reasons) != 1 {
			t.Errorf("events %v", reasons)
		}
		r.wants(podOf(1, func(p *corev1.Pod) { delete(p.Labels, "pod-template-hash") }), ActionCold)
		if reasons := r.reasons(); len(reasons) != 2 || !strings.Contains(r.events[1].message, string(ReasonTemplateHash)) {
			t.Errorf("events %+v, want one on the template hash", r.events)
		}
		if got, _ := r.next(podOf(1), ""); got.Action != ActionCold {
			t.Errorf("without an inputs hash: %+v", got)
		}
	})
}

func TestNextWhenTheAPIFails(t *testing.T) {
	inBubble(t, func(t *testing.T, r *rig) {
		pods := podsOf(0, 3)
		r.add(pods...)
		for _, method := range []string{"Point.List", "Machine.List"} {
			time.Sleep(2 * fresh)
			r.cluster.FailNext(method, fakecontrol.NoLeader(), 1)
			if _, _, err := r.Next(t.Context(), pods[0], hash); !client.Is(err, client.CodeNoLeader) {
				t.Errorf("%s: %v", method, err)
			}
		}
		// The failure is not given to the next one, and a call that hangs is given up.
		r.wants(pods[0], ActionCold)
		time.Sleep(2 * fresh)
		r.cluster.Latency("Point.List", time.Hour)
		began := time.Now()
		if _, _, err := r.Next(t.Context(), pods[1], hash); err == nil || time.Since(began) > callTime {
			t.Errorf("%v after %v", err, time.Since(began))
		}
		r.cluster.Latency("Point.List", 0)
		r.wants(pods[1], ActionWait)
	})
}

func TestInputsOf(t *testing.T) {
	object := func(name, version string) metav1.ObjectMeta {
		return metav1.ObjectMeta{Name: name, ResourceVersion: version}
	}
	yes := true
	pod := podOf(0, func(p *corev1.Pod) {
		p.Spec.Containers[0].Env = []corev1.EnvVar{
			{Name: "MODE", Value: "fast"},
			{Name: "PASSWORD", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "db"}, Key: "password"}}},
			{Name: "LATER", ValueFrom: &corev1.EnvVarSource{ConfigMapKeyRef: &corev1.ConfigMapKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "later"}, Key: "x", Optional: &yes}}},
		}
		p.Spec.Containers[0].EnvFrom = []corev1.EnvFromSource{{ConfigMapRef: &corev1.ConfigMapEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "settings"}}}}
	})
	in := func(configVersion, color, secretVersion, password string) mapping.Input {
		return mapping.Input{Pod: pod, Objects: mapping.Objects{
			ConfigMaps: map[string]*corev1.ConfigMap{"settings": {ObjectMeta: object("settings", configVersion), Data: map[string]string{"COLOR": color}}},
			Secrets:    map[string]*corev1.Secret{"db": {ObjectMeta: object("db", secretVersion), Data: map[string][]byte{"password": []byte(password)}}},
		}}
	}
	got, err := InputsOf(in("7", "red", "3", "hunter2"), "sha256:abc", "0.1")
	if err != nil {
		t.Fatal(err)
	}
	want := Inputs{ImageDigest: "sha256:abc", AgentVersion: "0.1", Env: got.Env, Objects: map[ObjectRef]string{
		{"ConfigMap", "settings"}: "7", {"ConfigMap", "later"}: "", {"Secret", "db"}: "3"}}
	if !maps.Equal(got.Objects, want.Objects) || got.ImageDigest != want.ImageDigest || got.AgentVersion != want.AgentVersion {
		t.Errorf("got %+v, want %+v", got, want)
	}
	if _, there := got.Env["PASSWORD"]; there || got.Env["MODE"] != "fast" || got.Env["COLOR"] != "red" {
		t.Errorf("the variables %v", got.Env)
	}
	base := InputsHash(got)
	for _, c := range []struct {
		name string
		in   mapping.Input
		same bool
	}{
		{"nothing changed", in("7", "red", "3", "hunter2"), true},
		{"a value of a Secret, with its version kept", in("7", "red", "3", "secret"), true},
		{"a new version of the Secret", in("7", "red", "4", "hunter2"), false},
		{"a new version of the ConfigMap", in("8", "blue", "3", "hunter2"), false},
	} {
		now, err := InputsOf(c.in, "sha256:abc", "0.1")
		if err != nil {
			t.Fatal(err)
		}
		if (InputsHash(now) == base) != c.same {
			t.Errorf("%s: the hash is the same: %v, want %v", c.name, !c.same, c.same)
		}
	}
	if _, err := InputsOf(mapping.Input{Pod: pod}, "sha256:abc", "0.1"); err == nil || strings.Contains(err.Error(), "hunter2") {
		t.Errorf("a pod whose Secret is not there: %v", err)
	}
}

func TestHolds(t *testing.T) {
	inBubble(t, func(t *testing.T, r *rig) {
		first := podOf(0)
		_, point := r.captured(first)
		for pod, want := range map[*corev1.Pod]bool{first: true, podOf(1): false} {
			if got, err := r.Holds(t.Context(), pod.UID); err != nil || got != want {
				t.Errorf("%s: %v, %v, want %v", pod.Name, got, err, want)
			}
		}
		if point.GetLabels()[state.LabelPodUID] != string(first.UID) {
			t.Errorf("the point's labels: %v", point.GetLabels())
		}
		time.Sleep(2 * fresh)
		r.cluster.FailNext("Point.List", fakecontrol.NoLeader(), 1)
		if _, err := r.Holds(t.Context(), first.UID); err == nil {
			t.Error("it is known without an answer")
		}
	})
}
