package csi

import (
	"context"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/Manuel-dev01/vxlet/internal/state"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

func TestAVolumeIsMadeOnce(t *testing.T) {
	r := newRig(t)
	made := r.volume(ask(claimName, 5*gib-1))
	if made.GetCapacityBytes() != 5*gib {
		t.Errorf("it has %d bytes", made.GetCapacityBytes())
	}
	disk := r.disk(made.GetVolumeId())
	if disk.GetName() != "pvc-0a1b2c3d4e5f" || disk.GetSize() != 5*gib {
		t.Errorf("the disk is %v", disk)
	}
	for key, value := range map[string]string{
		state.LabelCluster: "test", state.LabelRole: "volume", state.LabelCSIName: claimName,
	} {
		if disk.GetLabels()[key] != value {
			t.Errorf("its label %s is %q", key, disk.GetLabels()[key])
		}
	}
	if again := r.volume(ask(claimName, 5*gib-1)); !proto.Equal(again, made) {
		t.Errorf("asked again it is %v, and was %v", again, made)
	}
	if disks := r.disks(state.RoleVolume); len(disks) != 1 {
		t.Errorf("there are %d disks", len(disks))
	}
	if other := r.volume(ask(restoreName, 0)); other.GetCapacityBytes() != defaultSize {
		t.Errorf("without a size it has %d bytes", other.GetCapacityBytes())
	}
}

func TestOneNameIsOneVolume(t *testing.T) {
	r := newRig(t)
	first := r.volume(ask(claimName, 2*gib))
	taken := r.take(takeName, first.GetVolumeId())
	clone := ask(restoreName, 2*gib)
	clone.VolumeContentSource = ofVolume(first.GetVolumeId())
	r.volume(clone)

	other := ask(claimName, 3*gib)
	smaller := ask(claimName, gib)
	smaller.CapacityRange.LimitBytes = gib
	filled := ask(claimName, 2*gib)
	filled.VolumeContentSource = ofVolume(first.GetVolumeId())
	otherSource := ask(restoreName, 2*gib)
	otherSource.VolumeContentSource = ofSnapshot(taken.GetSnapshotId())
	for what, request := range map[string]*csi.CreateVolumeRequest{
		"larger": other, "smaller": smaller, "with content": filled, "with other content": otherSource, "empty": ask(restoreName, 2*gib),
	} {
		if _, err := r.CreateVolume(t.Context(), request); status.Code(err) != codes.AlreadyExists {
			t.Errorf("%s: %v", what, err)
		}
	}
	_, err := r.CreateSnapshot(t.Context(), &csi.CreateSnapshotRequest{Name: takeName, SourceVolumeId: r.volume(clone).GetVolumeId()})
	r.wants(err, codes.AlreadyExists)

	// The same request is still the same after the volume was expanded.
	if _, err := r.ControllerExpandVolume(t.Context(), &csi.ControllerExpandVolumeRequest{
		VolumeId: first.GetVolumeId(), CapacityRange: &csi.CapacityRange{RequiredBytes: 4 * gib},
	}); err != nil {
		t.Fatal(err)
	}
	limited := ask(claimName, 2*gib)
	limited.CapacityRange.LimitBytes = 2 * gib
	if again := r.volume(limited); again.GetVolumeId() != first.GetVolumeId() || again.GetCapacityBytes() != 4*gib {
		t.Errorf("after the expansion it is %v", again)
	}
}

// Every way to make a disk, with its answer lost: once after the disk was made, and once before.
func TestALostAnswerMakesNoSecondDisk(t *testing.T) {
	ways := map[string]struct {
		method string
		role   state.Role
		name   string
		do     func(*rig, string) (string, error)
	}{
		"empty": {"Disk.Create", state.RoleVolume, restoreName, func(r *rig, _ string) (string, error) {
			made, err := r.CreateVolume(r.t.Context(), ask(restoreName, gib))
			return made.GetVolume().GetVolumeId(), err
		}},
		"clone": {"Disk.Copy", state.RoleVolume, restoreName, func(r *rig, volume string) (string, error) {
			request := ask(restoreName, gib)
			request.VolumeContentSource = ofVolume(volume)
			made, err := r.CreateVolume(r.t.Context(), request)
			return made.GetVolume().GetVolumeId(), err
		}},
		"snapshot": {"Disk.Copy", state.RoleSnapshot, takeName, func(r *rig, volume string) (string, error) {
			made, err := r.CreateSnapshot(r.t.Context(), &csi.CreateSnapshotRequest{Name: takeName, SourceVolumeId: volume})
			return made.GetSnapshot().GetSnapshotId(), err
		}},
	}
	for what, way := range ways {
		t.Run(what, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newRig(t)
				source := r.volume(ask(claimName, gib)).GetVolumeId()
				count := func() int {
					return len(slices.DeleteFunc(r.disks(way.role), func(d *modelpb.Disk) bool { return d.GetLabels()[state.LabelCSIName] != way.name }))
				}
				r.control.FailNext(way.method, fakecontrol.OutcomeUnknown("a test"), 1)
				_, err := way.do(r, source)
				r.wants(err, codes.Unavailable)
				if n := count(); n != 0 {
					t.Fatalf("there are %d disks after a call that did nothing", n)
				}
				r.control.FailNextAfterChange(way.method, fakecontrol.OutcomeUnknown("a test"), 1)
				id, err := way.do(r, source)
				if err != nil {
					t.Fatalf("it was made, and the driver says %v", err)
				}
				again, err := way.do(r, source)
				if err != nil || again != id {
					t.Errorf("asked again it is %s (%v), and was %s", again, err, id)
				}
				if n := count(); n != 1 {
					t.Errorf("there are %d disks", n)
				}
			})
		})
	}
}

// The provisioner gives up after its timeout and asks again, while virtax is still at it.
func TestACallerThatGivesUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		r.control.Latency("Disk.Create", 20*time.Second)
		short, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		_, err := r.CreateVolume(short, ask(claimName, gib))
		r.wants(err, codes.DeadlineExceeded)
		synctest.Wait()
		_, err = r.CreateVolume(t.Context(), ask(claimName, gib))
		r.wants(err, codes.Aborted)
		time.Sleep(20 * time.Second)
		synctest.Wait()
		r.volume(ask(claimName, gib))
		if asked := len(r.control.Calls("Disk.Create")); asked != 1 {
			t.Errorf("virtax was asked for %d disks", asked)
		}
	})
}

func TestManyCallsForOneName(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		r.control.Latency("Disk.Create", time.Second)
		var calls sync.WaitGroup
		var mu sync.Mutex
		var said []codes.Code
		for range 10 {
			calls.Go(func() {
				_, err := r.CreateVolume(t.Context(), ask(claimName, gib))
				mu.Lock()
				defer mu.Unlock()
				said = append(said, status.Code(err))
			})
		}
		calls.Wait()
		slices.Sort(said)
		if said[0] != codes.OK || said[1] != codes.Aborted || said[9] != codes.Aborted {
			t.Errorf("they were told %v", said)
		}
		if disks := r.disks(state.RoleVolume); len(disks) != 1 {
			t.Errorf("there are %d disks", len(disks))
		}
	})
}

func TestARestoreIsAsLargeAsAskedFor(t *testing.T) {
	r := newRig(t)
	source := r.volume(ask(claimName, 2*gib))
	taken := r.take(takeName, source.GetVolumeId())
	request := ask(restoreName, 5*gib)
	request.VolumeContentSource = ofSnapshot(taken.GetSnapshotId())

	// The controller ends between the copy and its growth: the next call goes on with the same disk.
	r.control.FailNext("Disk.Grow", fakecontrol.NoLeader(), 1)
	_, err := r.CreateVolume(t.Context(), request)
	r.wants(err, codes.Unavailable)
	left := r.disks(state.RoleVolume)
	restored := r.volume(request)
	if restored.GetCapacityBytes() != 5*gib || r.disk(restored.GetVolumeId()).GetSize() != 5*gib {
		t.Errorf("it is %v", restored)
	}
	if len(left) != 2 || left[1].GetId() != restored.GetVolumeId() || len(r.disks(state.RoleVolume)) != 2 {
		t.Errorf("the copy that was there was not used: %v", left)
	}
	if !proto.Equal(restored.GetContentSource(), request.GetVolumeContentSource()) {
		t.Error("its source is not told, and the provisioner removes such a volume")
	}

	small := ask("pvc-small", gib)
	small.VolumeContentSource = ofVolume(source.GetVolumeId())
	if got := r.volume(small).GetCapacityBytes(); got != 2*gib {
		t.Errorf("a copy that may be smaller has %d bytes", got)
	}
	small.Name, small.CapacityRange.LimitBytes = "pvc-smaller", gib
	_, err = r.CreateVolume(t.Context(), small)
	r.wants(err, codes.OutOfRange)
}

func TestAVolumeThatCannotBeMade(t *testing.T) {
	r := newRig(t)
	source := r.volume(ask(claimName, gib)).GetVolumeId()
	request := ask(restoreName, gib)
	request.VolumeContentSource = ofVolume(source)
	r.control.Override("Disk.Ready", func(_ context.Context, asked proto.Message) (proto.Message, error) {
		return &modelpb.Disk{Id: asked.(*diskpb.ReadyRequest).GetDisk(), Failed: proto.String("the pool lost it")}, nil
	})
	_, err := r.CreateVolume(t.Context(), request)
	r.wants(err, codes.Internal)
	if !strings.Contains(err.Error(), "the pool lost it") {
		t.Errorf("why is not told: %v", err)
	}
	r.control.Override("Disk.Ready", nil)
	if disks := r.disks(state.RoleVolume); len(disks) != 1 || disks[0].GetId() != source {
		t.Errorf("the disks are %v", disks)
	}
	r.volume(request)
}

func TestOnlyOwnDisksAreRemoved(t *testing.T) {
	r := newRig(t, fakecontrol.PointsReadyAtOnce())
	volume := r.volume(ask(claimName, gib)).GetVolumeId()
	taken := r.take(takeName, volume).GetSnapshotId()
	other := func(labels state.Labels) string {
		disk, err := r.virtax.Disk.Create(t.Context(), &diskpb.CreateRequest{Size: gib, Described: &modelpb.Described{Labels: &modelpb.Labels{Labels: labels}}})
		if err != nil {
			t.Fatal(err)
		}
		return disk.GetId()
	}
	machine := r.pod(volume, state.ForCluster("test", state.RolePod))
	point, err := r.virtax.Machine.Capture(t.Context(), &machinepb.CaptureRequest{Machine: machine})
	if err != nil {
		t.Fatal(err)
	}
	frozen := ""
	for _, disk := range point.GetDisks() {
		if disk.GetName() == "vol-data" {
			frozen = disk.GetDisk()
		}
	}
	for what, id := range map[string]string{
		"a pod's root disk":              other(state.ForCluster("test", state.RolePod)),
		"another cluster's volume":       other(state.ForCluster("prod", state.RoleVolume)),
		"another cluster's snapshot":     other(state.ForCluster("prod", state.RoleSnapshot)),
		"somebody's disk":                other(nil),
		"a point's frozen copy":          frozen,
		"a volume that a pod has in use": volume,
	} {
		_, err := r.DeleteVolume(t.Context(), &csi.DeleteVolumeRequest{VolumeId: id})
		if status.Code(err) != codes.FailedPrecondition {
			t.Errorf("DeleteVolume of %s: %v", what, err)
		}
		if _, err = r.DeleteSnapshot(t.Context(), &csi.DeleteSnapshotRequest{SnapshotId: id}); status.Code(err) != codes.FailedPrecondition {
			t.Errorf("DeleteSnapshot of %s: %v", what, err)
		}
		r.disk(id)
		if id == volume {
			continue
		}
		copied := ask("pvc-copied", gib)
		copied.VolumeContentSource = ofVolume(id)
		if _, err = r.CreateVolume(t.Context(), copied); status.Code(err) != codes.NotFound {
			t.Errorf("a copy of %s: %v", what, err)
		}
		_, err = r.ControllerExpandVolume(t.Context(), &csi.ControllerExpandVolumeRequest{VolumeId: id, CapacityRange: &csi.CapacityRange{RequiredBytes: 9 * gib}})
		if status.Code(err) != codes.NotFound {
			t.Errorf("the growth of %s: %v", what, err)
		}
	}
	_, err = r.DeleteVolume(t.Context(), &csi.DeleteVolumeRequest{VolumeId: taken})
	r.wants(err, codes.FailedPrecondition)

	for range 2 { // the second finds none, and that is fine
		if _, err := r.DeleteSnapshot(t.Context(), &csi.DeleteSnapshotRequest{SnapshotId: taken}); err != nil {
			t.Error(err)
		}
	}
	if left := r.disks(state.RoleSnapshot); len(left) != 0 {
		t.Errorf("the snapshot is still there: %v", left)
	}
}

// A ready-point keeps frozen copies of its pod's volumes, with their labels, after pod and volume are gone.
func TestAFrozenCopyIsNotTheVolume(t *testing.T) {
	r := newRig(t, fakecontrol.PointsReadyAtOnce())
	volume := r.volume(ask(claimName, gib)).GetVolumeId()
	machine := r.pod(volume, state.ForCluster("test", state.RolePod))
	if _, err := r.virtax.Machine.Capture(t.Context(), &machinepb.CaptureRequest{Machine: machine}); err != nil {
		t.Fatal(err)
	}
	r.control.Idle()
	if _, err := r.virtax.Machine.Stop(t.Context(), &machinepb.StopRequest{Machine: machine}); err != nil {
		t.Fatal(err)
	}
	r.control.Idle()
	if _, err := r.virtax.Machine.Remove(t.Context(), &machinepb.RemoveRequest{Machine: machine}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.DeleteVolume(t.Context(), &csi.DeleteVolumeRequest{VolumeId: volume}); err != nil {
		t.Fatal(err)
	}
	if left := r.disks(state.RoleVolume); len(left) != 1 || !left[0].GetFrozen() {
		t.Fatalf("the point's copy is not there: %v", left)
	}
	if again := r.volume(ask(claimName, gib)); r.disk(again.GetVolumeId()).GetFrozen() {
		t.Error("the volume is the point's copy, which no machine can use")
	}
	if len(r.points()) != 1 {
		t.Error("the pod's own point was removed")
	}
}

func TestASnapshotOutlivesItsVolume(t *testing.T) {
	r := newRig(t)
	volume := r.volume(ask(claimName, gib)).GetVolumeId()
	taken := r.take(takeName, volume)
	if !taken.GetReadyToUse() || taken.GetSourceVolumeId() != volume || taken.GetSizeBytes() != gib || !taken.GetCreationTime().IsValid() {
		t.Errorf("it is %v", taken)
	}
	if disk := r.disk(taken.GetSnapshotId()); disk.GetName() != "snap-f0e1d2c34e5f" || disk.GetLabels()[state.LabelRole] != "snapshot" {
		t.Errorf("its disk is %v", disk)
	}
	if _, err := r.DeleteVolume(t.Context(), &csi.DeleteVolumeRequest{VolumeId: volume}); err != nil {
		t.Fatal(err)
	}
	if again := r.take(takeName, volume); !proto.Equal(again, taken) {
		t.Errorf("asked again it is %v, and was %v", again, taken)
	}
	_, err := r.CreateSnapshot(t.Context(), &csi.CreateSnapshotRequest{Name: "snapshot-late", SourceVolumeId: volume})
	r.wants(err, codes.NotFound)
	restore := ask(restoreName, gib)
	restore.VolumeContentSource = ofSnapshot(taken.GetSnapshotId())
	r.volume(restore)
}

// What a running pod wrote goes to the pool first. Kubernetes is told of the snapshot before that is done.
func TestASnapshotThatIsNotReadyYet(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		volume := r.volume(ask(claimName, gib)).GetVolumeId()
		r.pod(volume, state.ForCluster("test", state.RolePod))
		r.control.Override("Disk.Ready", func(ctx context.Context, _ proto.Message) (proto.Message, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		})
		start := time.Now()
		first := r.take(takeName, volume)
		if first.GetReadyToUse() || time.Since(start) != settleTime {
			t.Errorf("after %v it is %v", time.Since(start), first)
		}
		r.control.Override("Disk.Ready", nil)
		if then := r.take(takeName, volume); !then.GetReadyToUse() || then.GetSnapshotId() != first.GetSnapshotId() {
			t.Errorf("then it is %v", then)
		}
	})
}

func refusedInUse(disk, machine string) error {
	return (&client.Failure{
		Class: client.Conflict, Message: "a machine has the disk", Detail: &modelpb.DiskInUse{Disk: disk, Machine: machine},
	}).GRPCStatus().Err()
}

// The path of a cluster that does not copy a disk in use.
func TestASnapshotByCapture(t *testing.T) {
	lost := fakecontrol.OutcomeUnknown("a test")
	for _, test := range []struct {
		what  string
		fault func(*fakecontrol.Control)
		code  codes.Code // of the first call; the second always works
	}{
		{"all goes well", func(*fakecontrol.Control) {}, codes.OK},
		{"the capture's answer is lost", func(c *fakecontrol.Control) { c.FailNextAfterChange("Machine.Capture", lost, 1) }, codes.OK},
		{"the capture is not made", func(c *fakecontrol.Control) { c.FailNext("Machine.Capture", lost, 1) }, codes.Unavailable},
		{"the point fails", func(c *fakecontrol.Control) { c.FailNext("Point.Ready", fakecontrol.NoLeader(), 1) }, codes.Unavailable},
		{"the point stays at first", func(c *fakecontrol.Control) { c.FailNext("Point.Remove", fakecontrol.NoLeader(), 1) }, codes.OK},
	} {
		t.Run(test.what, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newRig(t, fakecontrol.PointsReadyAtOnce())
				volume := r.volume(ask(claimName, gib)).GetVolumeId()
				machine := r.pod(volume, state.ForCluster("test", state.RolePod).With(state.LabelPodUID, "u"))
				test.fault(r.control)
				r.control.FailNext("Disk.Copy", refusedInUse(volume, machine), 1)
				_, err := r.CreateSnapshot(t.Context(), &csi.CreateSnapshotRequest{Name: takeName, SourceVolumeId: volume})
				r.wants(err, test.code)
				if err != nil {
					r.control.FailNext("Disk.Copy", refusedInUse(volume, machine), 1)
				}
				taken := r.take(takeName, volume)
				if !taken.GetReadyToUse() || taken.GetSourceVolumeId() != volume {
					t.Errorf("it is %v", taken)
				}
				if points := r.points(); len(points) != 0 {
					t.Errorf("a point is left, with the pod's memory: %v", points)
				}
				disks := r.disks(state.RoleSnapshot)
				if len(disks) != 1 || disks[0].GetFrozen() || disks[0].GetName() != "snap-f0e1d2c34e5f" {
					t.Errorf("the snapshots are %v", disks)
				}
				for _, call := range r.control.Calls("Machine.Capture") {
					labels := call.Request.(*machinepb.CaptureRequest).GetDescribed().GetLabels().GetLabels()
					if labels[state.LabelRole] != "snapshot" || labels[state.LabelPodUID] != "" {
						t.Errorf("the point would pass for the pod's: %v", labels)
					}
				}
			})
		})
	}
}

func TestOtherMachinesAreNotCaptured(t *testing.T) {
	r := newRig(t, fakecontrol.PointsReadyAtOnce())
	volume := r.volume(ask(claimName, gib)).GetVolumeId()
	machine := r.pod(volume, state.ForCluster("prod", state.RolePod))
	r.control.FailNext("Disk.Copy", refusedInUse(volume, machine), 1)
	_, err := r.CreateSnapshot(t.Context(), &csi.CreateSnapshotRequest{Name: takeName, SourceVolumeId: volume})
	r.wants(err, codes.FailedPrecondition)
	if calls := r.control.Calls("Machine.Capture"); len(calls) != 0 {
		t.Error("it was captured")
	}
}

func TestListSnapshots(t *testing.T) {
	r := newRig(t)
	first := r.volume(ask(claimName, gib)).GetVolumeId()
	second := r.volume(ask(restoreName, gib)).GetVolumeId()
	var all []string
	for _, name := range []string{"snapshot-1", "snapshot-2", "snapshot-3"} {
		all = append(all, r.take(name, first).GetSnapshotId())
	}
	all = append(all, r.take("snapshot-4", second).GetSnapshotId())
	slices.Sort(all)
	if _, err := r.virtax.Disk.Create(t.Context(), &diskpb.CreateRequest{Size: gib, Described: &modelpb.Described{
		Labels: &modelpb.Labels{Labels: state.ForCluster("prod", state.RoleSnapshot)},
	}}); err != nil {
		t.Fatal(err)
	}
	list := func(request *csi.ListSnapshotsRequest) (ids []string, next string) {
		t.Helper()
		answer, err := r.ListSnapshots(t.Context(), request)
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range answer.GetEntries() {
			ids = append(ids, entry.GetSnapshot().GetSnapshotId())
		}
		return ids, answer.GetNextToken()
	}
	if got, next := list(&csi.ListSnapshotsRequest{}); !slices.Equal(got, all) || next != "" {
		t.Errorf("there are %v (%q), want %v", got, next, all)
	}
	page, next := list(&csi.ListSnapshotsRequest{MaxEntries: 3})
	if !slices.Equal(page, all[:3]) || next == "" {
		t.Errorf("the first page is %v (%q)", page, next)
	}
	if _, err := r.DeleteSnapshot(t.Context(), &csi.DeleteSnapshotRequest{SnapshotId: page[2]}); err != nil {
		t.Fatal(err)
	}
	if page, next = list(&csi.ListSnapshotsRequest{MaxEntries: 3, StartingToken: next}); !slices.Equal(page, all[3:]) || next != "" {
		t.Errorf("the second page is %v (%q)", page, next)
	}
	if got, _ := list(&csi.ListSnapshotsRequest{SourceVolumeId: second}); len(got) != 1 {
		t.Errorf("the second volume has %v", got)
	}
	if got, _ := list(&csi.ListSnapshotsRequest{SnapshotId: all[0]}); !slices.Equal(got, all[:1]) {
		t.Errorf("one by its id is %v", got)
	}
	if got, _ := list(&csi.ListSnapshotsRequest{SnapshotId: "dsk_none"}); len(got) != 0 {
		t.Errorf("one that is not there is %v", got)
	}
	_, err := r.ListSnapshots(t.Context(), &csi.ListSnapshotsRequest{StartingToken: "3"})
	r.wants(err, codes.Aborted)
}

func TestExpand(t *testing.T) {
	r := newRig(t)
	id := r.volume(ask(claimName, 2*gib)).GetVolumeId()
	expand := func(least, most int64) (*csi.ControllerExpandVolumeResponse, error) {
		return r.ControllerExpandVolume(t.Context(), &csi.ControllerExpandVolumeRequest{
			VolumeId: id, CapacityRange: &csi.CapacityRange{RequiredBytes: least, LimitBytes: most}, VolumeCapability: mounted()[0],
		})
	}
	for _, least := range []int64{4*gib - 5, 4 * gib, gib} { // the last two change nothing
		answer, err := expand(least, 0)
		if err != nil || answer.GetCapacityBytes() != 4*gib || answer.GetNodeExpansionRequired() {
			t.Errorf("%d: %v, %v", least, answer, err)
		}
	}
	if grown := len(r.control.Calls("Disk.Grow")); grown != 1 || r.disk(id).GetSize() != 4*gib {
		t.Errorf("it was grown %d times", grown)
	}
	_, err := expand(gib, 3*gib)
	r.wants(err, codes.OutOfRange)
}

func TestCapabilities(t *testing.T) {
	r := newRig(t)
	id := r.volume(ask(claimName, gib)).GetVolumeId()
	for _, test := range []struct {
		what   string
		change func(*csi.VolumeCapability)
		fine   bool
	}{
		{"ReadWriteOnce", func(*csi.VolumeCapability) {}, true},
		{"no file system named", func(c *csi.VolumeCapability) { c.GetMount().FsType = "" }, true},
		{"ReadWriteOncePod", func(c *csi.VolumeCapability) {
			c.AccessMode.Mode = csi.VolumeCapability_AccessMode_SINGLE_NODE_SINGLE_WRITER
		}, true},
		{"ReadWriteMany", func(c *csi.VolumeCapability) {
			c.AccessMode.Mode = csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER
		}, false},
		{"ReadOnlyMany", func(c *csi.VolumeCapability) {
			c.AccessMode.Mode = csi.VolumeCapability_AccessMode_MULTI_NODE_READER_ONLY
		}, false},
		{"no mode", func(c *csi.VolumeCapability) { c.AccessMode = nil }, false},
		{"xfs", func(c *csi.VolumeCapability) { c.GetMount().FsType = "xfs" }, false},
		{"mount options", func(c *csi.VolumeCapability) { c.GetMount().MountFlags = []string{"noatime"} }, false},
		{"a block device", func(c *csi.VolumeCapability) {
			c.AccessType = &csi.VolumeCapability_Block{Block: &csi.VolumeCapability_BlockVolume{}}
		}, false},
	} {
		request := ask("pvc-"+test.what, gib)
		test.change(request.VolumeCapabilities[0])
		want := codes.InvalidArgument
		if test.fine {
			want = codes.OK
		}
		if _, err := r.CreateVolume(t.Context(), request); status.Code(err) != want {
			t.Errorf("%s: %v", test.what, err)
		}
		answer, err := r.ValidateVolumeCapabilities(t.Context(), &csi.ValidateVolumeCapabilitiesRequest{
			VolumeId: id, VolumeCapabilities: request.GetVolumeCapabilities(),
		})
		if err != nil || (answer.GetConfirmed() != nil) != test.fine || (answer.GetMessage() == "") != test.fine {
			t.Errorf("%s: %v, %v", test.what, answer, err)
		}
	}
}

func TestWhatIsLeftOut(t *testing.T) {
	r := newRig(t)
	typo := ask(claimName, gib)
	typo.Parameters = map[string]string{"csi.storage.k8s.io/pvc/name": "data", "replicas": "3"}
	_, err := r.CreateVolume(t.Context(), typo)
	r.wants(err, codes.InvalidArgument)
	delete(typo.Parameters, "replicas")
	r.volume(typo)
	backwards := ask(restoreName, 2*gib)
	backwards.CapacityRange.LimitBytes = gib
	_, err = r.CreateVolume(t.Context(), backwards)
	r.wants(err, codes.OutOfRange)
	unnamed := ask(restoreName, gib)
	unnamed.VolumeContentSource = ofSnapshot("")
	_, err = r.CreateVolume(t.Context(), unnamed)
	r.wants(err, codes.InvalidArgument)
	_, err = r.ControllerExpandVolume(t.Context(), &csi.ControllerExpandVolumeRequest{VolumeId: "dsk_1"})
	r.wants(err, codes.InvalidArgument)
}
