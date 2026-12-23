package csi

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	"github.com/Manuel-dev01/vxlet/internal/chaos"
	"github.com/Manuel-dev01/vxlet/internal/state"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	pointpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/point"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// diskInUse is virtax's code for a disk that a machine has, when the call needs one that no machine has.
const diskInUse = "disk-in-use"

// order is a volume or a snapshot that is to be there.
type order struct {
	role state.Role
	name string // as Kubernetes gave it
	// source is what it is a copy of, as in state.LabelCSISource, and from is that disk. Both are empty for an
	// empty volume.
	source, from string
	size         uint64 // of a volume
}

// key are the labels that the disk of a volume or a snapshot is found by.
func (s *Server) key(role state.Role, name string) state.Labels {
	return state.ForCluster(s.cluster, role).With(state.LabelCSIName, name)
}

func (s *Server) described(o order) (*modelpb.Described, error) {
	labels := s.key(o.role, o.name)
	name := state.SnapshotName(strings.TrimPrefix(o.name, "snapshot-"))
	if o.role == state.RoleVolume { // the provisioner names a volume by its claim's UID
		name = state.VolumeName(strings.TrimPrefix(o.name, "pvc-"))
		labels[state.LabelCSISize] = strconv.FormatUint(o.size, 10)
	}
	if o.source != "" {
		labels[state.LabelCSISource] = o.source
	}
	if err := labels.Validate(); err != nil {
		return nil, refuse(codes.InvalidArgument, "%v", err)
	}
	return &modelpb.Described{Name: &name, Labels: &modelpb.Labels{Labels: labels}}, nil
}

// ours says whether a disk is a volume or a snapshot of this cluster. A point's frozen copy of a volume has the
// volume's labels, and is none.
func (s *Server) ours(disk *modelpb.Disk, role state.Role) bool {
	labels := disk.GetLabels()
	return labels[state.LabelCluster] == s.cluster && labels[state.LabelRole] == string(role) && !disk.GetFrozen()
}

// list gives the disks with these labels, the oldest first.
func (s *Server) list(ctx context.Context, labels state.Labels) ([]*modelpb.Disk, error) {
	answer, err := s.virtax.Disk.List(ctx, &diskpb.ListRequest{Frozen: proto.Bool(false), Matching: &modelpb.Matching{Labels: labels}})
	if err != nil {
		return nil, err
	}
	disks := answer.GetDisks()
	slices.SortFunc(disks, func(a, b *modelpb.Disk) int {
		return cmp.Or(a.GetMade().AsTime().Compare(b.GetMade().AsTime()), strings.Compare(a.GetId(), b.GetId()))
	})
	return disks, nil
}

// find gives the disk of a volume or a snapshot, or nil when there is none.
func (s *Server) find(ctx context.Context, role state.Role, name string) (*modelpb.Disk, error) {
	disks, err := s.list(ctx, s.key(role, name))
	if err != nil {
		return nil, fmt.Errorf("look for the %s %s: %w", role, name, err)
	}
	if len(disks) == 0 {
		return nil, nil
	}
	if len(disks) > 1 {
		// Which of them a PersistentVolume names cannot be told from here, so none is removed.
		s.log.Warn("there are several disks of one name, and the oldest is used",
			"role", role, "name", name, "disks", len(disks), "used", disks[0].GetId())
	}
	return disks[0], nil
}

// get gives a volume or a snapshot of this cluster by its id. Anything else is not found.
func (s *Server) get(ctx context.Context, role state.Role, id string) (*modelpb.Disk, error) {
	disk, err := s.virtax.Disk.Get(ctx, &diskpb.GetRequest{Disk: id})
	if err != nil && !noDisk(err) {
		return nil, fmt.Errorf("the %s %s: %w", role, id, err)
	}
	if err != nil || !s.ours(disk, role) {
		return nil, refuse(codes.NotFound, "there is no %s %s", role, id)
	}
	return disk, nil
}

// noDisk says whether an error of a call that names just a disk means that there is none. A text that cannot be
// an id is the id of none.
func noDisk(err error) bool {
	return client.IsClass(err, client.Missing) || client.IsClass(err, client.Invalid)
}

// remove removes a volume or a snapshot of this cluster. One that is not there is fine.
func (s *Server) remove(ctx context.Context, role state.Role, id string) error {
	end, err := s.begin(string(role) + " " + id)
	if err != nil {
		return err
	}
	defer end()
	disk, err := s.virtax.Disk.Get(ctx, &diskpb.GetRequest{Disk: id})
	if err == nil && !s.ours(disk, role) {
		return refuse(codes.FailedPrecondition, "the disk %s is not a %s of the cluster %s, and is left alone", id, role, s.cluster)
	}
	if err == nil {
		_, err = s.virtax.Disk.Remove(ctx, &diskpb.RemoveRequest{Disk: id})
	}
	if err != nil && !noDisk(err) {
		return fmt.Errorf("remove the %s %s: %w", role, id, err)
	}
	if err == nil {
		s.log.Info("removed", "role", role, "disk", id, "name", disk.GetLabels()[state.LabelCSIName])
	}
	return nil
}

// make makes the disk of an order that has none yet.
//
// The work does not end with the caller's context. What a caller asked for before it gave up could otherwise
// appear after the next call has looked for it, and there would be two.
func (s *Server) make(ctx context.Context, o order) (*modelpb.Disk, error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), makeTime)
	defer cancel()
	described, err := s.described(o)
	if err != nil {
		return nil, err
	}
	look := func() (*modelpb.Disk, error) { return s.find(ctx, o.role, o.name) }
	copyOf := func(id string) (*modelpb.Disk, error) {
		return once(ctx, look, func() (*modelpb.Disk, error) {
			return s.virtax.Disk.Copy(ctx, &diskpb.CopyRequest{Disk: id, Described: described})
		})
	}
	var disk *modelpb.Disk
	if o.from == "" {
		disk, err = once(ctx, look, func() (*modelpb.Disk, error) {
			return s.virtax.Disk.Create(ctx, &diskpb.CreateRequest{Size: o.size, Described: described})
		})
	} else if disk, err = copyOf(o.from); client.Is(err, diskInUse) {
		disk, err = s.capture(ctx, o, err, copyOf)
	}
	if err != nil {
		return nil, fmt.Errorf("make the %s %s: %w", o.role, o.name, err)
	}
	chaos.At("csi.after-disk-create")
	s.log.Info("made", "role", o.role, "disk", disk.GetId(), "name", o.name, "source", o.source)
	return disk, nil
}

// once asks for something that must not be made twice. When the answer is lost it looks for what may have been
// made, and leaves another try to the next call, which begins with a look too.
func once[T any](ctx context.Context, look, ask func() (*T, error)) (*T, error) {
	made, err := ask()
	if err == nil || !client.MayHaveHappened(err) {
		return made, err
	}
	for range 3 {
		select {
		case <-ctx.Done():
			return nil, err
		case <-time.After(lookPause):
		}
		if found, failed := look(); failed == nil && found != nil {
			return found, nil
		}
	}
	return nil, err
}

// capture copies a disk that virtax does not copy while a machine has it: it captures the machine, which holds
// it still for a moment, and copies the point's frozen disk.
//
// Unverified until it is tried on a cluster: virtax's docs say that a disk in use is copied like any other, and
// then this is never needed.
func (s *Server) capture(
	ctx context.Context, o order, refused error, copyOf func(string) (*modelpb.Disk, error),
) (*modelpb.Disk, error) {
	failure, ok := errors.AsType[*client.Failure](client.FromError(refused))
	if !ok {
		return nil, refused
	}
	use, ok := failure.Detail.(*modelpb.DiskInUse)
	if !ok {
		return nil, refused
	}
	machine, err := s.virtax.Machine.Get(ctx, &machinepb.GetRequest{Machine: use.GetMachine()})
	if err != nil {
		return nil, fmt.Errorf("the machine that has the disk: %w", err)
	}
	labels := machine.GetLabels()
	if labels[state.LabelCluster] != s.cluster || labels[state.LabelRole] != string(state.RolePod) {
		return nil, refuse(codes.FailedPrecondition, "the disk %s is in use by the machine %s, which is no pod of the cluster %s",
			o.from, machine.GetId(), s.cluster)
	}
	device := ""
	for _, d := range machine.GetShape().GetDevices() {
		if d.GetBlock().GetDisk() == o.from {
			device = d.GetBlock().GetName()
		}
	}
	if device == "" {
		return nil, refuse(codes.Aborted, "the machine %s has let the disk %s go", machine.GetId(), o.from)
	}

	key := s.key(o.role, o.name)
	defer func() { // it holds the memory of a pod, so it does not outlast this
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), makeTime)
		defer cancel()
		if err := s.dropPoints(ctx, key); err != nil {
			s.log.Warn("a point made for a copy stays until the next call for that copy", "role", o.role, "name", o.name, "error", err)
		}
	}()
	point, err := once(ctx, func() (*modelpb.Point, error) {
		points, err := s.points(ctx, key)
		if err != nil || len(points) == 0 {
			return nil, err
		}
		return points[0], nil
	}, func() (*modelpb.Point, error) {
		return s.virtax.Machine.Capture(ctx, &machinepb.CaptureRequest{Machine: machine.GetId(), Described: &modelpb.Described{
			Name: proto.String("csi-" + state.UID12(o.name)), Labels: &modelpb.Labels{Labels: key},
		}})
	})
	if err != nil {
		return nil, fmt.Errorf("capture the machine that has the disk: %w", err)
	}
	if point, err = s.virtax.PointReady(ctx, point.GetId()); err != nil {
		return nil, fmt.Errorf("the capture of the machine that has the disk: %w", err)
	}
	for _, frozen := range point.GetDisks() {
		if frozen.GetName() != device {
			continue
		}
		disk, err := copyOf(frozen.GetDisk())
		if err != nil {
			return nil, err
		}
		if _, err := s.virtax.DiskReady(ctx, disk.GetId()); err != nil { // before the point goes
			return nil, refuse(codes.Unavailable, "the copy %s: %v", disk.GetId(), err)
		}
		return disk, nil
	}
	return nil, refuse(codes.Internal, "the point %s has no disk %q", point.GetId(), device)
}

// points are those that capture made for a volume or a snapshot. No other point has a CSI name.
func (s *Server) points(ctx context.Context, key state.Labels) ([]*modelpb.Point, error) {
	answer, err := s.virtax.Point.List(ctx, &pointpb.ListRequest{Matching: &modelpb.Matching{Labels: key}})
	return answer.GetPoints(), err
}

func (s *Server) dropPoints(ctx context.Context, key state.Labels) error {
	points, err := s.points(ctx, key)
	if err != nil {
		return fmt.Errorf("look for points left behind: %w", err)
	}
	for _, point := range points {
		_, err := s.virtax.Point.Remove(ctx, &pointpb.RemoveRequest{Point: point.GetId()})
		if err != nil && !client.IsClass(err, client.Missing) {
			return fmt.Errorf("remove the point %s: %w", point.GetId(), err)
		}
	}
	return nil
}
