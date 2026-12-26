package forkscale

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/Manuel-dev01/vxlet/internal/mapping"
	"github.com/Manuel-dev01/vxlet/internal/state"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	pointpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/point"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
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

// An application that needs more than a minute to start. Of its first ReplicaSet nothing is known yet, but at each
// rollout after that the pods wait for the first one, also with a controller that has started anew.
func TestSlowStartOverARollout(t *testing.T) {
	const takes, next = 90 * time.Second, types.UID("bbbb0000-0000-4000-8000-000000000002")
	by := func(uid types.UID) func(*appsv1.ReplicaSet) {
		return func(rs *appsv1.ReplicaSet) {
			rs.OwnerReferences = []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "Deployment", Name: string(uid), UID: uid, Controller: &[]bool{true}[0]}}
		}
	}
	for _, c := range []struct {
		name       string
		takes      time.Duration
		deployment types.UID // of the second ReplicaSet
		restart    bool
		want       time.Duration
	}{
		{"the same Deployment", takes, "web", false, 2 * takes},
		{"the same Deployment, after a restart", takes, "web", true, 2 * takes},
		{"another Deployment", takes, "other", false, defaultHold},
		{"no Deployment", takes, "", false, defaultHold},
		{"one that was quick, and may not be now", time.Second, "web", false, defaultHold},
	} {
		t.Run(c.name, func(t *testing.T) {
			inBubble(t, func(t *testing.T, r *rig) {
				r.scale(2, by("web"))
				old := podsOf(0, 2)
				r.add(old...)
				r.wants(old[0], ActionCold)
				if got := r.wants(old[1], ActionWait); time.Until(got.Until) != defaultHold {
					t.Fatalf("of the first ReplicaSet one waits %v", time.Until(got.Until))
				}
				time.Sleep(c.takes)
				r.Ready(old[0], r.cold(old[0], hash), hash)
				synctest.Wait()
				if got := r.one().GetLabels()[LabelColdStart]; got != fmt.Sprint(c.takes.Milliseconds()) {
					t.Errorf("the point says %q", got)
				}
				if c.restart {
					r.restart()
				}

				r.scale(2, by(c.deployment), func(rs *appsv1.ReplicaSet) {
					rs.Name, rs.UID, rs.Labels = "web-new", next, map[string]string{"pod-template-hash": "new"}
				})
				pods := podsOf(0, 2, of(next, "new"))
				r.add(pods...)
				r.wants(pods[0], ActionCold)
				if got := r.wants(pods[1], ActionWait); time.Until(got.Until) != c.want {
					t.Errorf("after the rollout one waits %v, want %v", time.Until(got.Until), c.want)
				}

				// What a Deployment that is gone took is forgotten.
				_ = r.sets.Replace(nil, "")
				time.Sleep(2 * time.Minute)
				r.Scaler.mu.Lock()
				defer r.Scaler.mu.Unlock()
				if len(r.Scaler.measured) != 0 {
					t.Errorf("still known: %v", r.Scaler.measured)
				}
			}, fakecontrol.PointsReadyAtOnce())
		})
	}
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

func TestNow(t *testing.T) {
	object := func(name, version string) metav1.ObjectMeta {
		return metav1.ObjectMeta{Name: name, Namespace: "default", ResourceVersion: version}
	}
	yes := true
	named := func(name string) corev1.LocalObjectReference { return corev1.LocalObjectReference{Name: name} }
	pod := podOf(0, func(p *corev1.Pod) {
		p.Spec.Containers[0].Env = []corev1.EnvVar{
			{Name: "MODE", Value: "fast"},
			{Name: "PASSWORD", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: named("db"), Key: "password"}}},
			{Name: "LATER", ValueFrom: &corev1.EnvVarSource{ConfigMapKeyRef: &corev1.ConfigMapKeySelector{LocalObjectReference: named("later"), Key: "x", Optional: &yes}}},
			{Name: "URL", Value: "http://$(NEW_SERVICE_HOST)"},
		}
		p.Spec.Containers[0].EnvFrom = []corev1.EnvFromSource{{ConfigMapRef: &corev1.ConfigMapEnvSource{LocalObjectReference: named("settings")}}}
		p.Spec.Volumes = []corev1.Volume{
			{Name: "tls", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "tls"}}},
			{Name: "rules", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: named("rules"), Optional: &yes}}},
			{Name: "all", VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{Sources: []corev1.VolumeProjection{
				{ServiceAccountToken: &corev1.ServiceAccountTokenProjection{Path: "token"}},
				{Secret: &corev1.SecretProjection{LocalObjectReference: named("key")}},
				{ConfigMap: &corev1.ConfigMapProjection{LocalObjectReference: named("ca")}},
			}}}},
			{Name: "scratch", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		}
	})
	service := func(name, ip string, second int64) *corev1.Service {
		return &corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default", CreationTimestamp: metav1.Unix(second, 0)},
			Spec:       corev1.ServiceSpec{ClusterIP: ip, Ports: []corev1.ServicePort{{Port: 80}}},
		}
	}
	input := func(changes ...func(*mapping.Objects)) mapping.Input {
		objects := mapping.Objects{
			ConfigMaps: map[string]*corev1.ConfigMap{
				"settings": {ObjectMeta: object("settings", "7"), Data: map[string]string{"COLOR": "red"}}, "ca": {ObjectMeta: object("ca", "1")},
			},
			Secrets: map[string]*corev1.Secret{
				"db": {ObjectMeta: object("db", "3"), Data: map[string][]byte{"password": []byte("hunter2")}}, "tls": {ObjectMeta: object("tls", "4")},
				"key": {ObjectMeta: object("key", "5")}, "unused": {ObjectMeta: object("unused", "6")},
			},
			Services: []*corev1.Service{service("kubernetes", "10.43.0.1", 10), service("db", "10.43.0.2", 20)},
		}
		for _, change := range changes {
			change(&objects)
		}
		return mapping.Input{Pod: pod, Objects: objects}
	}
	gets := func(in mapping.Input) Now {
		t.Helper()
		got, err := NowOf(in, "sha256:abc", "0.1")
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	was := gets(input())
	want := map[ObjectRef]string{
		{"ConfigMap", "settings"}: "7", {"ConfigMap", "later"}: "", {"ConfigMap", "rules"}: "", {"ConfigMap", "ca"}: "1",
		{"Secret", "db"}: "3", {"Secret", "tls"}: "4", {"Secret", "key"}: "5",
	}
	if !maps.Equal(was.inputs.Objects, want) || was.inputs.ImageDigest != "sha256:abc" || was.inputs.AgentVersion != "0.1" {
		t.Errorf("got %+v, want the objects %v", was.inputs, want)
	}
	if env := was.inputs.Env; env["PASSWORD"] != "" || env["MODE"] != "fast" || env["COLOR"] != "red" || env["DB_SERVICE_HOST"] != "10.43.0.2" {
		t.Errorf("the variables %v", env)
	}
	if !strings.HasSuffix(was.Label, "-20") {
		t.Errorf("the label %s does not say when the newest Service was made", was.Label)
	}

	secret := func(name, version string) func(*mapping.Objects) {
		return func(o *mapping.Objects) {
			o.Secrets[name] = &corev1.Secret{ObjectMeta: object(name, version), Data: map[string][]byte{"password": []byte("hunter3")}}
		}
	}
	configMap := func(name, version string) func(*mapping.Objects) {
		return func(o *mapping.Objects) { o.ConfigMaps[name] = &corev1.ConfigMap{ObjectMeta: object(name, version)} }
	}
	services := func(services ...*corev1.Service) func(*mapping.Objects) {
		return func(o *mapping.Objects) { o.Services = services }
	}
	first, db := service("kubernetes", "10.43.0.1", 10), service("db", "10.43.0.2", 20)
	for _, c := range []struct {
		name   string
		change func(*mapping.Objects)
		why    string // empty when it is the same
	}{
		{"nothing", func(*mapping.Objects) {}, ""},
		{"a Secret that it does not use", secret("unused", "9"), ""},
		{"a Secret in a variable", secret("db", "9"), "the Secret db"},
		{"a Secret in a file", secret("tls", "9"), "the Secret tls"},
		{"a Secret in a projected file", secret("key", "9"), "the Secret key"},
		{"a ConfigMap in variables", configMap("settings", "9"), "the ConfigMap settings"},
		{"a ConfigMap in a projected file", configMap("ca", "9"), "the ConfigMap ca"},
		{"an optional ConfigMap in a file is there now", configMap("rules", "1"), "the ConfigMap rules"},
		{"a Service more", services(first, db, service("more", "10.43.0.3", 30)), ""},
		{"a Service more, that a variable names", services(first, db, service("new", "10.43.0.3", 30)), ""},
		{"a Service with another port", services(first, func() *corev1.Service { s := db.DeepCopy(); s.Spec.Ports[0].Port = 81; return s }()), "the variable DB_PORT"},
		{"a Service less", services(first), "the variable DB_PORT"},
		{"a Service made anew", services(first, service("db", "10.43.0.9", 40)), "the variable DB_PORT"},
		{"a Service less and one more", services(first, service("more", "10.43.0.3", 30)), "the variable DB_PORT"},
		{"a Service of the same second, seen late", services(first, db, service("more", "10.43.0.3", 20)), "?"}, // which is only slow
	} {
		now := gets(input(c.change))
		if got := now.Same(was.Label); got != (c.why == "") {
			t.Errorf("%s: it is the same: %v", c.name, got)
		}
		if why := strings.Join(now.changedSince(was), ", "); why != c.why && c.why != "?" {
			t.Errorf("%s: told as %q, want %q", c.name, why, c.why)
		}
		if !now.Same(now.Label) {
			t.Errorf("%s: it is not the same as itself", c.name)
		}
	}
	for _, label := range []string{"", "0123456789abcdef", "0123456789abcdef-20", "-", "resized"} {
		if was.Same(label) {
			t.Errorf("it is the same as %q", label)
		}
	}
	if (Now{}).Same("") {
		t.Error("nothing known is the same as nothing known")
	}
	if _, err := NowOf(mapping.Input{Pod: pod}, "sha256:abc", "0.1"); err == nil || strings.Contains(err.Error(), "hunter2") {
		t.Errorf("a pod whose Secret is not there: %v", err)
	}
}

// Services come and go while the replicas of a Deployment run. Only a new one leaves the point as it is, and a
// replica that runs can still be captured.
func TestServiceMore(t *testing.T) {
	inBubble(t, func(t *testing.T, r *rig) {
		services := []*corev1.Service{}
		add := func(name string) {
			services = append(services, &corev1.Service{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default", CreationTimestamp: metav1.Now()},
				Spec:       corev1.ServiceSpec{ClusterIP: "10.43.0." + name[1:], Ports: []corev1.ServicePort{{Port: 80}}},
			})
			time.Sleep(time.Second)
		}
		gets := func(pod *corev1.Pod) Now {
			now, err := NowOf(mapping.Input{Pod: pod, Objects: mapping.Objects{Services: services}}, "sha256:abc", "0.1")
			r.must(err)
			return now
		}
		fork := func(pod *corev1.Pod) *modelpb.Point {
			t.Helper()
			got, point, err := r.Scaler.Next(t.Context(), pod, gets(pod))
			if err != nil || got.Action != ActionFork {
				t.Fatalf("%s: %+v, %v\n%s", pod.Name, got, err, r.said())
			}
			return point
		}
		add("s1")
		pods := podsOf(0, 5)
		r.add(pods...)
		if got, _, err := r.Scaler.Next(t.Context(), pods[0], gets(pods[0])); err != nil || got.Action != ActionCold {
			t.Fatalf("%+v, %v", got, err)
		}
		source := r.cold(pods[0], gets(pods[0]).Label)
		add("s2") // before the capture, and others wait all the same
		if got, _, err := r.Scaler.Next(t.Context(), pods[1], gets(pods[1])); err != nil || got.Action != ActionWait {
			t.Fatalf("%+v, %v", got, err)
		}
		r.Scaler.Ready(pods[0], source, gets(pods[0]))
		synctest.Wait()
		add("s3")
		time.Sleep(10 * time.Minute)
		first := fork(pods[1])
		r.restart()
		fork(pods[2])

		// The point is lost, and is made again of the replica that runs.
		_, err := r.api.Point.Remove(t.Context(), &pointpb.RemoveRequest{Point: first.GetId()})
		r.must(err)
		time.Sleep(time.Minute)
		r.Scaler.Ready(pods[0], source, gets(pods[0]))
		synctest.Wait()
		if second := fork(pods[3]); second.GetId() == first.GetId() || second.GetOf() != source.GetId() {
			t.Errorf("the second point is %v", second)
		}
		if slices.Contains(r.reasons(), EventPaused) {
			t.Errorf("events %v", r.events)
		}

		services = services[1:]
		if got, _, err := r.Scaler.Next(t.Context(), pods[4], gets(pods[4])); err != nil || got.Action == ActionFork {
			t.Errorf("a Service that the source had is gone: %+v, %v", got, err)
		}
		synctest.Wait()
		if last := r.events[len(r.events)-1]; last.reason != EventPaused || !strings.Contains(last.message, "the variable S1_PORT") {
			t.Errorf("the last event is %+v", last)
		}
	}, fakecontrol.PointsReadyAtOnce())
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
