package csi

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"

	"github.com/Manuel-dev01/vxlet/internal/state"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

const (
	mib         = 1 << 20
	defaultSize = 1 << 30 // of a volume that is asked for without a size
	longestName = 128     // as CSI has it
	fileSystem  = "ext4"  // what virtax makes on an empty disk
	// metadataPrefix begins the parameters that the sidecars add themselves.
	metadataPrefix = "csi.storage.k8s.io/"
	tokenPrefix    = "after:"
)

// ControllerGetCapabilities says what the driver does.
func (s *Server) ControllerGetCapabilities(
	context.Context, *csi.ControllerGetCapabilitiesRequest,
) (*csi.ControllerGetCapabilitiesResponse, error) {
	answer := &csi.ControllerGetCapabilitiesResponse{}
	for _, one := range []csi.ControllerServiceCapability_RPC_Type{
		csi.ControllerServiceCapability_RPC_CREATE_DELETE_VOLUME,
		csi.ControllerServiceCapability_RPC_CREATE_DELETE_SNAPSHOT,
		csi.ControllerServiceCapability_RPC_CLONE_VOLUME,
		csi.ControllerServiceCapability_RPC_EXPAND_VOLUME,
		csi.ControllerServiceCapability_RPC_LIST_SNAPSHOTS,
	} {
		answer.Capabilities = append(answer.Capabilities, &csi.ControllerServiceCapability{
			Type: &csi.ControllerServiceCapability_Rpc{Rpc: &csi.ControllerServiceCapability_RPC{Type: one}},
		})
	}
	return answer, nil
}

// CreateVolume makes an empty volume, or a copy of a snapshot or of another volume, and waits until it is ready.
func (s *Server) CreateVolume(ctx context.Context, r *csi.CreateVolumeRequest) (*csi.CreateVolumeResponse, error) {
	if err := named(r.GetName()); err != nil {
		return nil, err
	}
	if len(r.GetVolumeCapabilities()) == 0 {
		return nil, refuse(codes.InvalidArgument, "no volume capability is given")
	}
	if why := unsupported(r.GetVolumeCapabilities()); why != "" {
		return nil, refuse(codes.InvalidArgument, "%s", why)
	}
	if err := known(r.GetParameters()); err != nil {
		return nil, err
	}
	if len(r.GetMutableParameters()) > 0 {
		return nil, refuse(codes.InvalidArgument, "a volume has no parameters that can be changed")
	}
	o := order{role: state.RoleVolume, name: r.GetName()}
	var fromRole state.Role
	switch from := r.GetVolumeContentSource().GetType().(type) {
	case nil:
		if r.GetVolumeContentSource() != nil {
			return nil, refuse(codes.InvalidArgument, "the volume's source is of no known kind")
		}
	case *csi.VolumeContentSource_Snapshot:
		fromRole, o.from = state.RoleSnapshot, from.Snapshot.GetSnapshotId()
	case *csi.VolumeContentSource_Volume:
		fromRole, o.from = state.RoleVolume, from.Volume.GetVolumeId()
	default:
		return nil, refuse(codes.InvalidArgument, "the volume's source is of no known kind")
	}
	if fromRole != "" {
		if o.from == "" {
			return nil, refuse(codes.InvalidArgument, "the volume's source has no id")
		}
		o.source = string(fromRole) + ":" + o.from
	}
	least, most, err := span(r.GetCapacityRange())
	if err != nil {
		return nil, err
	}

	end, err := s.begin("volume named " + o.name)
	if err != nil {
		return nil, err
	}
	defer end()
	if o.source != "" {
		if err := s.dropPoints(ctx, s.key(o.role, o.name)); err != nil {
			return nil, err
		}
	}
	disk, err := s.find(ctx, o.role, o.name)
	if err != nil {
		return nil, err
	}
	if disk != nil {
		// What was asked for, which is not the disk's size while a copy is still to grow, or once it was expanded.
		o.size, err = strconv.ParseUint(disk.GetLabels()[state.LabelCSISize], 10, 64)
		if err != nil {
			o.size = disk.GetSize()
		}
		if o.size < least || o.size > most {
			return nil, refuse(codes.AlreadyExists, "the volume %s is there with another size: %d bytes", o.name, o.size)
		}
		if disk.GetLabels()[state.LabelCSISource] != o.source {
			return nil, refuse(codes.AlreadyExists, "the volume %s is there with other content", o.name)
		}
	} else {
		o.size = least
		if o.from != "" {
			from, err := s.get(ctx, fromRole, o.from)
			if err != nil {
				return nil, err
			}
			o.size = max(least, from.GetSize())
		} else if least == 0 {
			o.size = min(defaultSize, most)
		}
		if o.size > most {
			return nil, refuse(codes.OutOfRange, "the volume needs %d bytes, and may have %d", o.size, most)
		}
		if disk, err = s.make(ctx, o); err != nil {
			return nil, err
		}
	}

	ready, err := s.virtax.DiskReady(ctx, disk.GetId())
	if client.Is(err, client.CodeNeverReady) { // nobody was given it yet, so another can take its place
		if gone := s.remove(ctx, o.role, disk.GetId()); gone != nil {
			return nil, refuse(codes.Unavailable, "%v; and it is still there: %v", err, gone)
		}
		return nil, refuse(codes.Internal, "make the volume %s: %v", o.name, err)
	}
	if err == nil && ready.GetSize() < o.size {
		ready, err = s.virtax.Disk.Grow(ctx, &diskpb.GrowRequest{Disk: disk.GetId(), Size: o.size})
	}
	if err != nil { // there is a disk, so the provisioner has to ask again
		return nil, refuse(codes.Unavailable, "the volume %s is not ready: %v", o.name, err)
	}
	return &csi.CreateVolumeResponse{Volume: &csi.Volume{
		VolumeId: ready.GetId(), CapacityBytes: int64(ready.GetSize()), ContentSource: r.GetVolumeContentSource(),
	}}, nil
}

// DeleteVolume removes a volume. Only the provisioner calls it, for a volume whose reclaim policy is Delete.
func (s *Server) DeleteVolume(ctx context.Context, r *csi.DeleteVolumeRequest) (*csi.DeleteVolumeResponse, error) {
	if r.GetVolumeId() == "" {
		return nil, refuse(codes.InvalidArgument, "no volume id is given")
	}
	if err := s.remove(ctx, state.RoleVolume, r.GetVolumeId()); err != nil {
		return nil, err
	}
	return &csi.DeleteVolumeResponse{}, nil
}

// ValidateVolumeCapabilities says whether a volume can be used as asked.
func (s *Server) ValidateVolumeCapabilities(
	ctx context.Context, r *csi.ValidateVolumeCapabilitiesRequest,
) (*csi.ValidateVolumeCapabilitiesResponse, error) {
	if r.GetVolumeId() == "" {
		return nil, refuse(codes.InvalidArgument, "no volume id is given")
	}
	if len(r.GetVolumeCapabilities()) == 0 {
		return nil, refuse(codes.InvalidArgument, "no volume capability is given")
	}
	if _, err := s.get(ctx, state.RoleVolume, r.GetVolumeId()); err != nil {
		return nil, err
	}
	why := unsupported(r.GetVolumeCapabilities())
	if err := known(r.GetParameters()); why == "" && err != nil {
		why = err.Error()
	}
	if why != "" {
		return &csi.ValidateVolumeCapabilitiesResponse{Message: why}, nil
	}
	return &csi.ValidateVolumeCapabilitiesResponse{Confirmed: &csi.ValidateVolumeCapabilitiesResponse_Confirmed{
		VolumeContext: r.GetVolumeContext(), VolumeCapabilities: r.GetVolumeCapabilities(), Parameters: r.GetParameters(),
	}}, nil
}

// ControllerExpandVolume makes a volume larger. No node has a part in it: in a running machine init grows the
// file system.
func (s *Server) ControllerExpandVolume(
	ctx context.Context, r *csi.ControllerExpandVolumeRequest,
) (*csi.ControllerExpandVolumeResponse, error) {
	id := r.GetVolumeId()
	if id == "" {
		return nil, refuse(codes.InvalidArgument, "no volume id is given")
	}
	if r.GetCapacityRange() == nil {
		return nil, refuse(codes.InvalidArgument, "no size is given")
	}
	least, most, err := span(r.GetCapacityRange())
	if err != nil {
		return nil, err
	}
	if one := r.GetVolumeCapability(); one != nil {
		if why := unsupported([]*csi.VolumeCapability{one}); why != "" {
			return nil, refuse(codes.InvalidArgument, "%s", why)
		}
	}
	end, err := s.begin(string(state.RoleVolume) + " " + id)
	if err != nil {
		return nil, err
	}
	defer end()
	disk, err := s.get(ctx, state.RoleVolume, id)
	if err != nil {
		return nil, err
	}
	if disk.GetSize() > most {
		return nil, refuse(codes.OutOfRange, "the volume has %d bytes already, and does not get smaller", disk.GetSize())
	}
	if disk.GetSize() < least {
		if disk, err = s.virtax.Disk.Grow(ctx, &diskpb.GrowRequest{Disk: id, Size: least}); err != nil {
			return nil, fmt.Errorf("grow the volume %s: %w", id, err)
		}
		s.log.Info("grew a volume", "disk", id, "bytes", disk.GetSize())
	}
	return &csi.ControllerExpandVolumeResponse{CapacityBytes: int64(disk.GetSize())}, nil
}

// CreateSnapshot copies a volume. The snapshotter asks again until the copy is ready.
func (s *Server) CreateSnapshot(ctx context.Context, r *csi.CreateSnapshotRequest) (*csi.CreateSnapshotResponse, error) {
	if err := named(r.GetName()); err != nil {
		return nil, err
	}
	if r.GetSourceVolumeId() == "" {
		return nil, refuse(codes.InvalidArgument, "no source volume is given")
	}
	if err := known(r.GetParameters()); err != nil {
		return nil, err
	}
	o := order{role: state.RoleSnapshot, name: r.GetName(), from: r.GetSourceVolumeId()}
	o.source = string(state.RoleVolume) + ":" + o.from

	end, err := s.begin("snapshot named " + o.name)
	if err != nil {
		return nil, err
	}
	defer end()
	if err := s.dropPoints(ctx, s.key(o.role, o.name)); err != nil {
		return nil, err
	}
	disk, err := s.find(ctx, o.role, o.name)
	if err != nil {
		return nil, err
	}
	switch {
	case disk == nil:
		if _, err := s.get(ctx, state.RoleVolume, o.from); err != nil {
			return nil, err
		}
		if disk, err = s.make(ctx, o); err != nil {
			return nil, err
		}
	case disk.GetLabels()[state.LabelCSISource] != o.source:
		return nil, refuse(codes.AlreadyExists, "the snapshot %s is there, of another volume", o.name)
	}
	if !disk.GetReady() && disk.Failed == nil {
		soon, cancel := context.WithTimeout(ctx, settleTime)
		defer cancel()
		if now, _ := s.virtax.DiskReady(soon, disk.GetId()); now != nil {
			disk = now
		}
	}
	if disk.Failed != nil {
		// It stays: Kubernetes may know its id already, and does not take another for it.
		return nil, refuse(codes.Internal, "the snapshot %s failed, and another has to be taken: %s", o.name, disk.GetFailed())
	}
	return &csi.CreateSnapshotResponse{Snapshot: snapshot(disk)}, nil
}

// DeleteSnapshot removes a snapshot. Volumes made from it keep what they have of it.
func (s *Server) DeleteSnapshot(ctx context.Context, r *csi.DeleteSnapshotRequest) (*csi.DeleteSnapshotResponse, error) {
	if r.GetSnapshotId() == "" {
		return nil, refuse(codes.InvalidArgument, "no snapshot id is given")
	}
	if err := s.remove(ctx, state.RoleSnapshot, r.GetSnapshotId()); err != nil {
		return nil, err
	}
	return &csi.DeleteSnapshotResponse{}, nil
}

// ListSnapshots lists the cluster's snapshots by id. A page's token is the last id before it, so what is made or
// removed between two pages takes nothing else away.
func (s *Server) ListSnapshots(ctx context.Context, r *csi.ListSnapshotsRequest) (*csi.ListSnapshotsResponse, error) {
	if r.GetMaxEntries() < 0 {
		return nil, refuse(codes.InvalidArgument, "a page cannot have %d entries", r.GetMaxEntries())
	}
	after, ok := strings.CutPrefix(r.GetStartingToken(), tokenPrefix)
	if r.GetStartingToken() != "" && !ok {
		return nil, refuse(codes.Aborted, "%q is no token of this driver", r.GetStartingToken())
	}
	labels := state.ForCluster(s.cluster, state.RoleSnapshot)
	if volume := r.GetSourceVolumeId(); volume != "" {
		labels[state.LabelCSISource] = string(state.RoleVolume) + ":" + volume
	}
	disks, err := s.list(ctx, labels)
	if err != nil {
		return nil, fmt.Errorf("list the snapshots: %w", err)
	}
	disks = slices.DeleteFunc(disks, func(disk *modelpb.Disk) bool {
		return disk.GetId() <= after || r.GetSnapshotId() != "" && disk.GetId() != r.GetSnapshotId()
	})
	slices.SortFunc(disks, func(a, b *modelpb.Disk) int { return cmp.Compare(a.GetId(), b.GetId()) })
	answer := &csi.ListSnapshotsResponse{}
	if most := int(r.GetMaxEntries()); most > 0 && len(disks) > most {
		disks = disks[:most]
		answer.NextToken = tokenPrefix + disks[most-1].GetId()
	}
	for _, disk := range disks {
		answer.Entries = append(answer.Entries, &csi.ListSnapshotsResponse_Entry{Snapshot: snapshot(disk)})
	}
	return answer, nil
}

func snapshot(disk *modelpb.Disk) *csi.Snapshot {
	return &csi.Snapshot{
		SnapshotId:     disk.GetId(),
		SourceVolumeId: strings.TrimPrefix(disk.GetLabels()[state.LabelCSISource], string(state.RoleVolume)+":"),
		CreationTime:   disk.GetMade(),
		SizeBytes:      int64(disk.GetSize()),
		ReadyToUse:     disk.GetReady() && disk.Failed == nil,
	}
}

func named(name string) error {
	if name == "" || len(name) > longestName {
		return refuse(codes.InvalidArgument, "a name has 1 to %d bytes, and this one %d", longestName, len(name))
	}
	return nil
}

// known refuses parameters of a class that would do nothing, as they are most likely a mistake.
func known(parameters map[string]string) error {
	for key := range parameters {
		if !strings.HasPrefix(key, metadataPrefix) {
			return refuse(codes.InvalidArgument, "%s has no parameter %q", DriverName, key)
		}
	}
	return nil
}

// span reads a size: the least in whole MiB, and the most, which has no end when none is given.
func span(r *csi.CapacityRange) (least, most uint64, err error) {
	if r.GetRequiredBytes() < 0 || r.GetLimitBytes() < 0 {
		return 0, 0, refuse(codes.InvalidArgument, "a size cannot be less than nothing")
	}
	least = (uint64(r.GetRequiredBytes()) + mib - 1) / mib * mib
	most = math.MaxInt64
	if r.GetLimitBytes() > 0 {
		most = uint64(r.GetLimitBytes())
	}
	if least > most {
		return 0, 0, refuse(codes.OutOfRange, "no size in whole MiB is at least %d and at most %d bytes", r.GetRequiredBytes(), most)
	}
	return least, most, nil
}

// unsupported says why a volume cannot be used in one of these ways, and nothing when it can.
func unsupported(capabilities []*csi.VolumeCapability) string {
	for _, one := range capabilities {
		switch mode := one.GetAccessMode().GetMode(); mode {
		case csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER, csi.VolumeCapability_AccessMode_SINGLE_NODE_SINGLE_WRITER:
		default:
			return fmt.Sprintf("a volume is of one pod at a time, so its access mode is ReadWriteOnce and not %v", mode)
		}
		mount := one.GetMount()
		switch {
		case mount == nil:
			return "a volume is used as a file system (volumeMode: Filesystem)"
		case mount.GetFsType() != "" && mount.GetFsType() != fileSystem:
			return fmt.Sprintf("the file system of a volume is %s, not %s", fileSystem, mount.GetFsType())
		case len(mount.GetMountFlags()) > 0:
			return fmt.Sprintf("mount options are not supported: %s", strings.Join(mount.GetMountFlags(), ","))
		}
	}
	return ""
}
