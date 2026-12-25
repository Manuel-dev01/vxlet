// Command fork boots a machine, keeps something in its memory, and starts a second machine from a point of the first.
// Both then have the same memory, and the second was never booted.
//
//	export VIRTAX_API=http://SERVER_IP:7400 VIRTAX_API_KEY=...
//	go run ./examples/fork
//
// It removes all that it made, also after a failure or Ctrl-C.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	pointpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/point"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

const image = "docker.io/library/alpine:3.21"

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	if err := run(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "fork:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context) (err error) {
	virtax, err := client.Connect(client.FromEnv())
	if err != nil {
		return err
	}
	defer virtax.Close()

	// What was made last goes first. The removal has a context of its own, for ctx may have ended.
	cleaning, cancel := context.WithTimeout(context.WithoutCancel(ctx), 6*time.Minute)
	defer cancel()
	later := func(remove func(context.Context) error) { err = errors.Join(err, remove(cleaning)) }

	disk, err := virtax.Disk.FromImage(ctx, &diskpb.FromImageRequest{Image: image, Described: named("boot")})
	if err != nil {
		return fmt.Errorf("ask for the disk: %w", err)
	}
	defer later(func(ctx context.Context) error { return removeDisk(ctx, virtax, disk.GetId()) })
	if _, err := virtax.DiskReady(ctx, disk.GetId()); err != nil {
		return fmt.Errorf("the disk: %w", err)
	}

	first, err := virtax.Machine.Create(ctx, &machinepb.CreateRequest{Described: named("first"), Start: &modelpb.Start{From: &modelpb.Start_Oci{Oci: &modelpb.FromOci{
		Disk: disk.GetId(), Size: &modelpb.Size{Cpus: 1, Memory: 256 << 20}, Inside: &modelpb.Inside{Run: &modelpb.Run{Command: []string{"sleep", "infinity"}}},
	}}}})
	if client.IsClass(err, client.Exhausted) {
		return fmt.Errorf("no worker has 256 MiB free: %w", err)
	}
	if err != nil {
		return fmt.Errorf("the first machine: %w", err)
	}
	defer later(func(ctx context.Context) error { return removeMachine(ctx, virtax, first.GetId()) })
	// /dev/shm is a file system in memory, so this is on no disk.
	if _, err := sh(ctx, virtax, first.GetId(), "mountpoint -q /dev/shm || mount -t tmpfs none /dev/shm; cat /proc/sys/kernel/random/uuid > /dev/shm/note"); err != nil {
		return fmt.Errorf("write the note: %w", err)
	}

	point, err := virtax.Machine.Capture(ctx, &machinepb.CaptureRequest{Machine: first.GetId(), Described: named("point")})
	if err != nil {
		return fmt.Errorf("capture: %w", err)
	}
	defer later(func(ctx context.Context) error {
		_, err := virtax.Point.Remove(ctx, &pointpb.RemoveRequest{Point: point.GetId()})
		return err
	})
	if point, err = virtax.PointReady(ctx, point.GetId()); err != nil {
		return fmt.Errorf("the point: %w", err)
	}

	// The second machine writes to a copy of the disk that the point kept. The copy shares its blocks until then.
	copied, err := virtax.Disk.Copy(ctx, &diskpb.CopyRequest{Disk: point.GetDisks()[0].GetDisk(), Described: named("copy")})
	if err != nil {
		return fmt.Errorf("copy the disk: %w", err)
	}
	defer later(func(ctx context.Context) error { return removeDisk(ctx, virtax, copied.GetId()) })
	if _, err := virtax.DiskReady(ctx, copied.GetId()); err != nil {
		return fmt.Errorf("the copy: %w", err)
	}
	began := time.Now()
	second, err := virtax.Machine.Create(ctx, &machinepb.CreateRequest{Described: named("second"), Start: &modelpb.Start{From: &modelpb.Start_Point{
		Point: &modelpb.FromPoint{Point: point.GetId(), Disk: copied.GetId()},
	}}})
	if err != nil {
		return fmt.Errorf("the second machine: %w", err)
	}
	defer later(func(ctx context.Context) error { return removeMachine(ctx, virtax, second.GetId()) })

	forked, err := sh(ctx, virtax, second.GetId(), "cat /dev/shm/note")
	if err != nil {
		return fmt.Errorf("read the note in the second machine: %w", err)
	}
	took := time.Since(began)
	original, err := sh(ctx, virtax, first.GetId(), "cat /dev/shm/note")
	if err != nil {
		return fmt.Errorf("read the note in the first machine: %w", err)
	}
	fmt.Printf("first   %s  %s\nsecond  %s  %s\nthe second answered %s after it was asked for\n", first.GetId(), original, second.GetId(), forked, took.Round(time.Millisecond))
	if original != forked {
		return errors.New("the memory is not the same")
	}
	return nil
}

func named(what string) *modelpb.Described {
	return &modelpb.Described{Name: proto.String("example-fork-" + what), Labels: &modelpb.Labels{Labels: map[string]string{"example": "fork"}}}
}

// sh runs a command in a machine as soon as that takes one, and gives what it prints.
func sh(ctx context.Context, virtax *client.Client, machine, script string) (string, error) {
	for {
		ran, err := virtax.Exec(ctx, machine, []string{"sh", "-c", script}, client.ExecOptions{Timeout: 20 * time.Second})
		if err == nil && ran.Code != 0 {
			return "", fmt.Errorf("exit code %d: %s", ran.Code, ran.Errors)
		}
		if err == nil {
			return strings.TrimSpace(string(ran.Output)), nil
		}
		if ctx.Err() != nil || client.MayHaveHappened(err) || client.IsClass(err, client.Invalid) {
			return "", err
		}
		time.Sleep(20 * time.Millisecond) // it is still starting
	}
}

func removeMachine(ctx context.Context, virtax *client.Client, id string) error {
	if _, err := virtax.Machine.Stop(ctx, &machinepb.StopRequest{Machine: id, Force: proto.Bool(true)}); err != nil {
		return fmt.Errorf("stop %s: %w", id, err)
	}
	if _, err := virtax.UntilPhase(ctx, id, modelpb.Phase_PHASE_STOPPED); err != nil {
		return fmt.Errorf("wait for the end of %s: %w", id, err)
	}
	_, err := virtax.Machine.Remove(ctx, &machinepb.RemoveRequest{Machine: id})
	return err
}

func removeDisk(ctx context.Context, virtax *client.Client, id string) error {
	_, err := virtax.Disk.Remove(ctx, &diskpb.RemoveRequest{Disk: id})
	return err
}
