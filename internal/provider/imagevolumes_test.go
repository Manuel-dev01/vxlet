package provider

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/internal/mapping"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// mountsImages gives a pod two volumes of one image. Every container has the first, and the main one both.
func mountsImages(p *corev1.Pod) {
	of := corev1.VolumeSource{Image: &corev1.ImageVolumeSource{Reference: "files:1", PullPolicy: corev1.PullAlways}}
	p.Spec.Volumes = append(p.Spec.Volumes, corev1.Volume{Name: "model", VolumeSource: of}, corev1.Volume{Name: "main", VolumeSource: of})
	for _, all := range [][]corev1.Container{p.Spec.InitContainers, p.Spec.Containers} {
		for i := range all {
			all[i].VolumeMounts = append(all[i].VolumeMounts, corev1.VolumeMount{Name: "model", MountPath: "/model"})
		}
	}
	p.Spec.Containers[0].VolumeMounts = append(p.Spec.Containers[0].VolumeMounts, corev1.VolumeMount{Name: "main", MountPath: "/main", SubPath: "etc"})
}

// serves gives the rig another image besides the one of containers, for volumes, and notes who asks for it.
func (r *rig) serves() (asked func() []string) {
	made, err := r.api.Disk.FromImage(r.t.Context(), &diskpb.FromImageRequest{Image: "files"})
	if err == nil {
		made, err = r.api.DiskReady(r.t.Context(), made.GetId())
	}
	if err != nil {
		r.t.Fatal(err)
	}
	var mu sync.Mutex
	var all []string
	image := r.Provider.Config.Image
	r.Provider.Config.Image = func(ctx context.Context, pod *corev1.Pod, container *corev1.Container) (*modelpb.Disk, error) {
		if container.Image != "files:1" {
			return image(ctx, pod, container)
		}
		mu.Lock()
		defer mu.Unlock()
		all = append(all, fmt.Sprint(container.Image, " ", container.ImagePullPolicy))
		return made, nil
	}
	return func() []string { mu.Lock(); defer mu.Unlock(); return slices.Clone(all) }
}

// blocks are the disks of the only machine: the names, the places, and the images that they are copies of.
func (r *rig) blocks() (all []string) {
	r.t.Helper()
	seen := map[string]bool{}
	for _, device := range r.machines()[0].GetShape().GetDevices() {
		block := device.GetBlock()
		if block == nil {
			continue
		}
		disk, err := r.api.Disk.Get(r.t.Context(), &diskpb.GetRequest{Disk: block.GetDisk()})
		if err != nil || seen[disk.GetId()] {
			r.t.Errorf("the disk of %s: %v, or it is another's too", block.GetName(), err)
		}
		seen[disk.GetId()] = true
		if strings.HasPrefix(block.GetName(), mapping.ImageBlock) {
			all = append(all, fmt.Sprintf("%s at %s from %s", block.GetName(), block.GetMountAt(), disk.GetSays().GetImage()))
		}
	}
	return all
}

func TestImageVolumes(t *testing.T) {
	t.Parallel()
	for name, change := range map[string]func(*corev1.Pod){"one container": func(*corev1.Pod) {}, "several": withOthers} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := newRealRig(t, ends("migrate", 0))
			asked := r.serves()
			pod := podOf("web", change, mountsImages)
			disks := 1 + len(withDisks(pod))

			// The disks are there, and the machine is not, when the controller goes away.
			r.cluster.Override("Machine.Create", func(context.Context, proto.Message) (proto.Message, error) { return nil, errors.New("not now") })
			r.create(pod)
			r.until("the disks are made", func() bool { _, n, _ := r.left(); return n == disks && len(r.cluster.Calls("Machine.Create")) > 0 })
			if got := asked(); len(got) < 2 || got[0] != "files:1 Always" {
				t.Errorf("asked for %q", got)
			}
			r.restart()
			r.serves()
			r.cluster.Override("Machine.Create", nil)
			r.until("the pod is taken up", func() bool { _, err := r.Machine("default", "web"); return err == nil })
			r.ready(pod)
			if m, d, _ := r.left(); m != 1 || d != disks {
				t.Errorf("%d machines and %d disks, want 1 and %d", m, d, disks)
			}
			const at = agentv1.VolumesDir
			image := ""
			if got := r.blocks(); len(got) == 2 {
				_, image, _ = strings.Cut(got[0], " from ")
			}
			if want := []string{"img0 at " + at + "/model from " + image, "img1 at " + at + "/main from " + image}; image == "" || !strings.HasPrefix(image, "files") || !slices.Equal(r.blocks(), want) {
				t.Errorf("disks %q", r.blocks())
			}
			if err := r.DeletePod(t.Context(), pod); err != nil {
				t.Fatal(err)
			}
			r.nothingLeft()
		})
	}
}

// The first container that mounts the volume waits with the reason, as one does whose own image fails.
func TestImageVolumeThatFails(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name   string
		change func(*corev1.Pod)
		want   string
	}{
		{"one container", mountsImages, "Pending: main ImagePullBackOff"},
		{"the third of several", func(p *corev1.Pod) {
			withOthers(p)
			p.Spec.Volumes = []corev1.Volume{{Name: "model", VolumeSource: corev1.VolumeSource{Image: &corev1.ImageVolumeSource{Reference: "files:1"}}}}
			p.Spec.Containers[1].VolumeMounts = []corev1.VolumeMount{{Name: "model", MountPath: "/model"}}
		}, "Pending: migrate PodInitializing, proxy PodInitializing, main PodInitializing, log ImagePullBackOff"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			r := newRig(t)
			image := r.Provider.Config.Image
			r.Provider.Config.Image = func(ctx context.Context, pod *corev1.Pod, container *corev1.Container) (*modelpb.Disk, error) {
				if container.Image == "files:1" {
					return nil, &Waiting{Reason: "ImagePullBackOff", Message: "no such image"}
				}
				return image(ctx, pod, container)
			}
			pod := podOf("web", c.change)
			r.create(pod)
			r.shows(pod, c.want)
			if err := r.DeletePod(t.Context(), pod); err != nil {
				t.Fatal(err)
			}
			r.nothingLeft()
		})
	}
}

// What waits for the image of a volume ends when the pod is deleted.
func TestDeletedWhileAnImageVolumeIsFetched(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	var waits atomic.Bool
	image := r.Provider.Config.Image
	r.Provider.Config.Image = func(ctx context.Context, pod *corev1.Pod, container *corev1.Container) (*modelpb.Disk, error) {
		if container.Image == "files:1" {
			waits.Store(true)
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return image(ctx, pod, container)
	}
	pod := podOf("web", mountsImages)
	r.create(pod)
	r.until("it waits", waits.Load)
	if err := r.DeletePod(t.Context(), pod); err != nil {
		t.Fatal(err)
	}
	r.nothingLeft()
}
