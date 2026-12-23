package chaos

import (
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/Manuel-dev01/vxlet/agent/guest/guesttest"
	"github.com/Manuel-dev01/vxlet/internal/state"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	pointpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/point"
	secretpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/secret"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

// replace has another agent answer for a machine, and gives what undoes it.
func (g *guests) replace(machine string, by *guesttest.Machine) (undo func()) {
	g.mu.Lock()
	one := g.machines[machine]
	g.mu.Unlock()
	was := one.now.Swap(by)
	return func() { one.now.Store(was) }
}

// nobody is the uid of a pod that never was.
const nobody = "00000000-aaaa-bbbb-cccc-000000000000"

func ofNobody(role state.Role, name string) *modelpb.Described {
	return &modelpb.Described{Name: proto.String(name), Labels: &modelpb.Labels{Labels: state.ForPod(clusterName, role, state.Pod{UID: nobody, Namespace: "default", Name: "nobody"})}}
}

// orphanMachine makes the machine of a pod that is not there.
func (w *world) orphanMachine() string {
	w.Helper()
	disk, err := w.virtax.Disk.Create(w.Context(), &diskpb.CreateRequest{Size: 1 << 30, Described: &modelpb.Described{Name: proto.String("by-hand")}})
	if err != nil {
		w.Fatal(err)
	}
	machine, err := w.virtax.Machine.Create(w.Context(), &machinepb.CreateRequest{
		Described: ofNobody(state.RolePod, state.PodName(nobody)),
		Start: &modelpb.Start{From: &modelpb.Start_Oci{Oci: &modelpb.FromOci{
			Disk: disk.GetId(), Size: &modelpb.Size{Cpus: 1, Memory: 1 << 30},
			Inside: &modelpb.Inside{Run: &modelpb.Run{Command: []string{"sleep", "infinity"}}},
		}}},
	})
	if err != nil {
		w.Fatal(err)
	}
	return machine.GetId()
}

func (w *world) orphanDisk() string {
	w.Helper()
	disk, err := w.virtax.Disk.Create(w.Context(), &diskpb.CreateRequest{Size: 1 << 20, Described: ofNobody(state.RolePod, state.RootName(nobody))})
	if err != nil {
		w.Fatal(err)
	}
	return disk.GetId()
}

// orphanPoint is what the pod would have started from.
func (w *world) orphanPoint(of string) string {
	w.Helper()
	described := ofNobody(state.RoleReadyPoint, state.PodPointName(nobody))
	described.Labels.Labels[state.LabelPodFork] = "nobody"
	point, err := w.virtax.Machine.Capture(w.Context(), &machinepb.CaptureRequest{Machine: of, Described: described})
	if err != nil {
		w.Fatal(err)
	}
	return point.GetId()
}

func (w *world) orphanStore() string {
	w.Helper()
	store, err := w.virtax.Secret.CreateStore(w.Context(), &secretpb.CreateStoreRequest{Described: ofNobody(state.RoleSecret, state.StoreName(nobody))})
	if err != nil {
		w.Fatal(err)
	}
	return store.GetId()
}

// A checker that finds nothing is worth something only when it finds what is wrong. Each invariant is broken by
// hand, with no vxlet that could mend it, and the checker has to name that one and no other.
func TestInvariantsAreChecked(t *testing.T) {
	w := newWorld(t, fakecontrol.PointsReadyAfter(5*time.Second)) // so a capture can be seen under way
	vxlet := w.start()
	w.deploy("api", 1)
	w.pod("web")
	w.converges()
	w.scale("api", 2)
	w.converges()
	vxlet.kill()
	w.sets.stop()

	must := func(_ any, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	check := func(want ...string) {
		t.Helper()
		found, err := w.checker.Check(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		var ids []string
		for _, one := range found {
			ids = append(ids, one.ID)
		}
		if slices.Sort(ids); !slices.Equal(slices.Compact(ids), want) {
			t.Errorf("found %v, want %v", found, want)
		}
	}
	var fork, first string
	for _, machine := range w.machines() {
		switch has := machine.GetLabels(); {
		case has[state.LabelForkedFrom] != "":
			fork = machine.GetId()
		case has[state.LabelPod] != "web":
			first = machine.GetId()
		}
	}
	if fork == "" || first == "" {
		t.Fatalf("there is no fork among %v", w.machines())
	}

	for _, one := range []struct {
		id, what string
		does     func() (undo func())
	}{
		{I1, "a replica too few", func() func() {
			w.scale("api", 3)
			return func() { w.scale("api", 2) }
		}},
		{I2, "a machine of no pod", func() func() {
			machine := w.orphanMachine()
			return func() {
				must(w.virtax.Machine.Stop(t.Context(), &machinepb.StopRequest{Machine: machine, Force: proto.Bool(true)}))
				must(w.virtax.UntilPhase(t.Context(), machine, modelpb.Phase_PHASE_STOPPED))
				must(w.virtax.Machine.Remove(t.Context(), &machinepb.RemoveRequest{Machine: machine}))
			}
		}},
		{I3, "a root disk of no pod", func() func() {
			disk := w.orphanDisk()
			return func() { must(w.virtax.Disk.Remove(t.Context(), &diskpb.RemoveRequest{Disk: disk})) }
		}},
		{I4, "a second point", func() func() {
			points, err := w.virtax.Point.List(t.Context(), &pointpb.ListRequest{Matching: &modelpb.Matching{Labels: state.ForCluster(clusterName, state.RoleReadyPoint)}})
			if err != nil || len(points.GetPoints()) != 1 {
				t.Fatalf("the points are %v, %v", points, err)
			}
			second, err := w.virtax.Machine.Capture(t.Context(), &machinepb.CaptureRequest{Machine: first, Described: &modelpb.Described{
				Name: proto.String("second"), Labels: &modelpb.Labels{Labels: points.GetPoints()[0].GetLabels()},
			}})
			must(nil, err)
			return func() { must(w.virtax.Point.Remove(t.Context(), &pointpb.RemoveRequest{Point: second.GetId()})) }
		}},
		{I4, "a capture that does not end", func() func() {
			w.checker.Capturing = time.Nanosecond
			point, err := w.virtax.Machine.Capture(t.Context(), &machinepb.CaptureRequest{Machine: first, Described: &modelpb.Described{
				Name: proto.String("slow"), Labels: &modelpb.Labels{Labels: state.ForReadyPoint(clusterName, w.namespace, nobody, "5d4", "hash")},
			}})
			must(nil, err)
			return func() {
				w.checker.Capturing = 0
				must(w.virtax.Point.Remove(t.Context(), &pointpb.RemoveRequest{Point: point.GetId()}))
			}
		}},
		{I4, "a point for a pod that is gone", func() func() {
			point := w.orphanPoint(first)
			return func() { must(w.virtax.Point.Remove(t.Context(), &pointpb.RemoveRequest{Point: point})) }
		}},
		{I5, "a fork that says it is the pod it came from", func() func() {
			w.guests.mu.Lock()
			other := w.guests.machines[first].now.Load()
			w.guests.mu.Unlock()
			return w.guests.replace(fork, other)
		}},
		{I6, "a table that no agent has yet", func() func() {
			now := w.checker.Table
			w.checker.Table = func() uint64 { return now() + 1 }
			return func() { w.checker.Table = now }
		}},
		{I7, "a secret store of no pod", func() func() {
			store := w.orphanStore()
			return func() { must(w.virtax.Secret.RemoveStore(t.Context(), &secretpb.RemoveStoreRequest{Store: store})) }
		}},
	} {
		t.Run(one.id+" "+one.what, func(*testing.T) {
			check()
			undo := one.does()
			check(one.id)
			undo()
			check()
		})
	}
}

// What was made by hand with the labels of a pod that is not there is listed by vxlet gc --dry-run, and removed by
// the next vxlet up. What has other labels is neither.
func TestOrphansAreRemoved(t *testing.T) {
	w := newWorld(t)
	other := func(cluster string, role state.Role) string {
		disk, err := w.virtax.Disk.Create(t.Context(), &diskpb.CreateRequest{Size: 1 << 20, Described: &modelpb.Described{
			Name: proto.String(state.RootName(nobody)), Labels: &modelpb.Labels{Labels: state.ForPod(cluster, role, state.Pod{UID: nobody, Namespace: "default", Name: "nobody"})},
		}})
		if err != nil {
			t.Fatal(err)
		}
		return disk.GetId()
	}
	kept := []string{
		other("another", state.RolePod), other(clusterName, state.RoleVolume), other(clusterName, state.RoleSnapshot),
		other(clusterName, state.RoleK3s), other(clusterName, state.RoleImage),
	}
	gc := func() string {
		cmd := exec.CommandContext(t.Context(), shared.vxlet, "gc", "--dry-run", "--cluster="+clusterName, "--kubeconfig="+shared.api.Kubeconfig)
		cmd.Env = w.environment()
		said, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("vxlet gc: %v: %s", err, said)
		}
		return string(said)
	}
	if said := gc(); said != "nothing is left over\n" {
		t.Errorf("before there is an orphan vxlet gc says:\n%s", said)
	}

	machine := w.orphanMachine()
	if _, err := w.virtax.UntilPhase(t.Context(), machine, modelpb.Phase_PHASE_RUNNING); err != nil {
		t.Fatal(err)
	}
	orphans := []string{machine, w.orphanDisk(), w.orphanPoint(machine), w.orphanStore()}
	before := len(w.fake.Calls())
	said := gc()
	t.Logf("vxlet gc says:\n%s", said)
	for _, id := range orphans {
		if !strings.Contains(said, id) {
			t.Errorf("vxlet gc does not list %s", id)
		}
	}
	if lines := strings.Count(said, "\n"); lines != 1+len(orphans) {
		t.Errorf("vxlet gc lists %d things, want %d", lines-1, len(orphans))
	}
	for _, call := range w.fake.Calls()[before:] {
		if _, does, _ := strings.Cut(call.Method, "."); does != "List" && does != "ListStores" {
			t.Errorf("a dry run called %s", call.Method)
		}
	}

	w.start()
	w.converges()
	if said := gc(); said != "nothing is left over\n" {
		t.Errorf("after vxlet up vxlet gc says:\n%s", said)
	}
	for _, disk := range kept {
		if _, err := w.virtax.Disk.Get(t.Context(), &diskpb.GetRequest{Disk: disk}); err != nil {
			t.Errorf("a disk that is no pod's of this cluster is gone: %v", err)
		}
	}
}
