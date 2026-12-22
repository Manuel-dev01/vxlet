package csi

import (
	"context"
	"net"
	"testing"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	"github.com/Manuel-dev01/vxlet/internal/state"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	networkpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/network"
	pointpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/point"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

const (
	gib         = 1 << 30
	claimName   = "pvc-0a1b2c3d-4e5f-4061-8273-849506a7b8c9"
	restoreName = "pvc-99999999-4e5f-4061-8273-849506a7b8c9"
	takeName    = "snapshot-f0e1d2c3-4e5f-4061-8273-849506a7b8c9"
)

// rig is the driver behind its gRPC services, in front of a fake cluster.
type rig struct {
	csi.ControllerClient
	t       *testing.T
	control *fakecontrol.Control
	virtax  *client.Client
}

func newRig(t *testing.T, options ...fakecontrol.Option) *rig {
	t.Helper()
	control := fakecontrol.New(t, options...)
	control.CapacityMemory(1<<40, 2)
	virtax := control.Dial()
	server := New(Config{Virtax: virtax, Cluster: "test"}).GRPC()
	listener := bufconn.Listen(1 << 20)
	done := make(chan struct{})
	go func() { defer close(done); _ = server.Serve(listener) }()
	conn, err := grpc.NewClient("passthrough:///csi", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
		server.Stop()
		<-done
	})
	return &rig{ControllerClient: csi.NewControllerClient(conn), t: t, control: control, virtax: virtax}
}

func mounted() []*csi.VolumeCapability {
	return []*csi.VolumeCapability{{
		AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
		AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{FsType: "ext4"}},
	}}
}

func ask(name string, size int64) *csi.CreateVolumeRequest {
	return &csi.CreateVolumeRequest{Name: name, CapacityRange: &csi.CapacityRange{RequiredBytes: size}, VolumeCapabilities: mounted()}
}

func ofSnapshot(id string) *csi.VolumeContentSource {
	return &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Snapshot{
		Snapshot: &csi.VolumeContentSource_SnapshotSource{SnapshotId: id},
	}}
}

func ofVolume(id string) *csi.VolumeContentSource {
	return &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Volume{
		Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: id},
	}}
}

func (r *rig) volume(request *csi.CreateVolumeRequest) *csi.Volume {
	r.t.Helper()
	made, err := r.CreateVolume(r.t.Context(), request)
	if err != nil {
		r.t.Fatal(err)
	}
	return made.GetVolume()
}

func (r *rig) take(name, volume string) *csi.Snapshot {
	r.t.Helper()
	made, err := r.CreateSnapshot(r.t.Context(), &csi.CreateSnapshotRequest{Name: name, SourceVolumeId: volume})
	if err != nil {
		r.t.Fatal(err)
	}
	return made.GetSnapshot()
}

func (r *rig) disks(role state.Role) []*modelpb.Disk {
	r.t.Helper()
	list, err := r.virtax.Disk.List(r.t.Context(), &diskpb.ListRequest{Matching: &modelpb.Matching{Labels: state.ForCluster("test", role)}})
	if err != nil {
		r.t.Fatal(err)
	}
	return list.GetDisks()
}

func (r *rig) disk(id string) *modelpb.Disk {
	r.t.Helper()
	disk, err := r.virtax.Disk.Get(r.t.Context(), &diskpb.GetRequest{Disk: id})
	if err != nil {
		r.t.Fatal(err)
	}
	return disk
}

func (r *rig) points() []*modelpb.Point {
	r.t.Helper()
	list, err := r.virtax.Point.List(r.t.Context(), &pointpb.ListRequest{})
	if err != nil {
		r.t.Fatal(err)
	}
	return list.GetPoints()
}

// pod starts a machine that has a volume.
func (r *rig) pod(volume string, labels state.Labels) string {
	r.t.Helper()
	image, err := r.virtax.Disk.FromImage(r.t.Context(), &diskpb.FromImageRequest{Image: "docker.io/library/postgres:18"})
	if err != nil {
		r.t.Fatal(err)
	}
	network, err := r.virtax.Network.Create(r.t.Context(), &networkpb.CreateRequest{})
	if err != nil {
		r.t.Fatal(err)
	}
	machine, err := r.virtax.Machine.Create(r.t.Context(), &machinepb.CreateRequest{
		Start: &modelpb.Start{From: &modelpb.Start_Oci{Oci: &modelpb.FromOci{
			Disk: image.GetId(), Size: &modelpb.Size{Cpus: 1, Memory: 128 * mib},
		}}},
		Devices: []*modelpb.Device{
			{Kind: &modelpb.Device_Net{Net: &modelpb.NetDevice{Name: "eth0", Network: network.GetId()}}},
			{Kind: &modelpb.Device_Block{Block: &modelpb.BlockDevice{Name: "vol-data", Disk: volume, MountAt: proto.String("/data")}}},
		},
		Described: &modelpb.Described{Labels: &modelpb.Labels{Labels: labels}},
	})
	if err != nil {
		r.t.Fatal(err)
	}
	r.control.Idle()
	return machine.GetId()
}

func (r *rig) wants(err error, code codes.Code) {
	r.t.Helper()
	if status.Code(err) != code {
		r.t.Errorf("got %v, want %v", err, code)
	}
}
