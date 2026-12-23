package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"time"

	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"

	"github.com/Manuel-dev01/vxlet/internal/mapping"
	"github.com/Manuel-dev01/vxlet/internal/state"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	pointpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/point"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// The figures of virtax itself, without vxlet and Kubernetes, to compare this server with the one of virtax's docs.
const (
	figureCopy    = "virtax.disk_copy"   // from the call until the disk is ready
	figureBoot    = "virtax.cold_boot"   // from the call that makes a machine on a disk that is ready until it answers a command
	figureCapture = "virtax.capture"     // from the call until the point is ready
	figureStart   = "virtax.start_point" // as cold_boot, for a machine from the point
	modeVirtax    = "virtax"
)

const (
	// roleBench is of what a bench makes in virtax. vxlet leaves it alone.
	roleBench state.Role = "bench"
	// askEvery is how often a machine that starts is asked whether it answers.
	askEvery = 20 * time.Millisecond
)

// primitives measures virtax's own steps with a machine of 1 CPU and 2 GiB and no network.
func (b *bench) primitives(ctx context.Context) error {
	image, err := b.imageDisk(ctx)
	if err != nil {
		return err
	}
	out, err := openResults(b.out)
	if err != nil {
		return err
	}
	defer out.close()
	b.from, b.to = 1, 1
	if err := out.describe(ctx, b, corev1.Container{Image: b.image}, map[string]any{
		"scenario": modeVirtax, "runs": b.runs, "image_disk": image.GetName(), "cpus": 1, "memory": "2 GiB", "asked_every": askEvery.String(),
	}); err != nil {
		return err
	}
	labels := state.ForCluster(b.cluster, roleBench).With(state.LabelRun, "bench-"+rand.Text()[:8])
	defer func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Minute)
		defer cancel()
		if err := b.removeAll(ctx, labels); err != nil {
			b.log.Error("something of the bench is left in virtax", "label", state.LabelRun+"="+labels[state.LabelRun], "error", err)
		}
	}()
	for i := range b.runs {
		if err := errors.Join(b.primitivesOnce(ctx, out, image, labels, i), b.removeAll(ctx, labels)); err != nil {
			return fmt.Errorf("run %d: %w", i, err)
		}
	}
	return nil
}

// imageDisk is the disk that vxlet keeps of an image. It is there once a pod has used the image.
func (b *bench) imageDisk(ctx context.Context) (*modelpb.Disk, error) {
	list, err := b.virtax.Disk.List(ctx, &diskpb.ListRequest{Matching: &modelpb.Matching{Labels: state.ForCluster(b.cluster, state.RoleImage).With(state.LabelImage, b.image)}})
	if err != nil {
		return nil, err
	}
	for _, disk := range list.GetDisks() {
		if disk.GetReady() {
			return disk, nil
		}
	}
	return nil, fmt.Errorf("vxlet has no disk of the image %s: start a pod of it first", b.image)
}

func (b *bench) primitivesOnce(ctx context.Context, out *results, image *modelpb.Disk, labels state.Labels, run int) error {
	described := func(what string) *modelpb.Described {
		return &modelpb.Described{Name: proto.String(fmt.Sprintf("%s-%d-%s", labels[state.LabelRun], run, what)), Labels: &modelpb.Labels{Labels: labels}}
	}
	sample := func(figure string, took time.Duration) error {
		b.log.Info("measured", "figure", figure, "run", run, "took", took)
		return out.sample(sample{Figure: figure, Mode: modeVirtax, From: 1, N: 1, Run: run, Value: took.Seconds(), Unit: "s", T: time.Now().UTC()})
	}
	copied := func(of, what string) (string, time.Duration, error) {
		began := time.Now()
		disk, err := b.virtax.Disk.Copy(ctx, &diskpb.CopyRequest{Disk: of, Described: described(what)})
		if err == nil && !disk.GetReady() {
			disk, err = b.virtax.DiskReady(ctx, disk.GetId())
		}
		return disk.GetId(), time.Since(began), err
	}
	started := func(what string, start *modelpb.Start) (string, time.Duration, error) {
		began := time.Now()
		machine, err := b.virtax.Machine.Create(ctx, &machinepb.CreateRequest{Start: start, Described: described(what)})
		if err != nil {
			return "", 0, err
		}
		took, err := b.answers(ctx, machine.GetId(), began)
		return machine.GetId(), took, err
	}

	disk, took, err := copied(image.GetId(), "root")
	if err != nil {
		return fmt.Errorf("copy the disk: %w", err)
	}
	failed := []error{sample(figureCopy, took)}
	source, took, err := started("source", &modelpb.Start{From: &modelpb.Start_Oci{Oci: &modelpb.FromOci{
		Disk: disk, Size: &modelpb.Size{Cpus: 1, Memory: 2 << 30}, Inside: &modelpb.Inside{Run: &modelpb.Run{Command: []string{"sleep", "infinity"}}},
	}}})
	if err != nil {
		return fmt.Errorf("boot: %w", err)
	}
	failed = append(failed, sample(figureBoot, took))

	began := time.Now()
	point, err := b.virtax.Machine.Capture(ctx, &machinepb.CaptureRequest{Machine: source, Described: described("point")})
	if err == nil {
		point, err = b.virtax.PointReady(ctx, point.GetId())
	}
	if err != nil {
		return fmt.Errorf("capture: %w", err)
	}
	failed = append(failed, sample(figureCapture, time.Since(began)))

	boot := ""
	for _, one := range point.GetDisks() {
		if one.GetName() == mapping.BootBlock {
			boot = one.GetDisk()
		}
	}
	if disk, _, err = copied(boot, "fork-root"); err != nil {
		return fmt.Errorf("copy the point's disk: %w", err)
	}
	if _, took, err = started("fork", &modelpb.Start{From: &modelpb.Start_Point{Point: &modelpb.FromPoint{Point: point.GetId(), Disk: disk}}}); err != nil {
		return fmt.Errorf("start from the point: %w", err)
	}
	return errors.Join(append(failed, sample(figureStart, took))...)
}

// answers waits until a machine runs a command, and says how long after began that was.
func (b *bench) answers(ctx context.Context, machine string, began time.Time) (time.Duration, error) {
	ctx, cancel := context.WithTimeout(ctx, b.limit)
	defer cancel()
	for {
		ran, err := b.virtax.Exec(ctx, machine, []string{"true"}, client.ExecOptions{})
		if err == nil && ran.Code == 0 && ran.Signal == "" {
			return time.Since(began), nil
		}
		if wait(ctx, askEvery) != nil {
			return 0, errors.Join(fmt.Errorf("it did not answer in %s", b.limit), err)
		}
	}
}

// removeAll removes what has the labels: the machines, then the points, then the disks.
func (b *bench) removeAll(ctx context.Context, labels state.Labels) error {
	if labels[state.LabelRun] == "" || labels[state.LabelRole] != string(roleBench) {
		return errors.New("the labels would match what is not the bench's")
	}
	matching := &modelpb.Matching{Labels: labels}
	var failed []error
	note := func(what, id string, err error) {
		if err != nil && !client.IsClass(err, client.Missing) {
			failed = append(failed, fmt.Errorf("remove the %s %s: %w", what, id, err))
		}
	}
	machines, err := b.virtax.Machine.List(ctx, &machinepb.ListRequest{Matching: matching})
	note("machines", "", err)
	for _, one := range machines.GetMachines() {
		_, err := b.virtax.Machine.Stop(ctx, &machinepb.StopRequest{Machine: one.GetId(), Force: proto.Bool(true)})
		if err == nil {
			_, err = b.virtax.UntilPhase(ctx, one.GetId(), modelpb.Phase_PHASE_STOPPED)
		}
		if err == nil {
			_, err = b.virtax.Machine.Remove(ctx, &machinepb.RemoveRequest{Machine: one.GetId()})
		}
		note("machine", one.GetId(), err)
	}
	points, err := b.virtax.Point.List(ctx, &pointpb.ListRequest{Matching: matching})
	note("points", "", err)
	for _, one := range points.GetPoints() {
		_, err := b.virtax.Point.Remove(ctx, &pointpb.RemoveRequest{Point: one.GetId()})
		note("point", one.GetId(), err)
	}
	disks, err := b.virtax.Disk.List(ctx, &diskpb.ListRequest{Matching: matching, Frozen: proto.Bool(false)})
	note("disks", "", err)
	for _, one := range disks.GetDisks() {
		_, err := b.virtax.Disk.Remove(ctx, &diskpb.RemoveRequest{Disk: one.GetId()})
		note("disk", one.GetId(), err)
	}
	return errors.Join(failed...)
}
