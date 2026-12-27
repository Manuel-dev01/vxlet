package images

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	corev1listers "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"

	"github.com/Manuel-dev01/vxlet/internal/metrics"
	"github.com/Manuel-dev01/vxlet/internal/metrics/metricstest"
	"github.com/Manuel-dev01/vxlet/internal/state"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	pointpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/point"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

const unused = time.Hour

// cleans has a bench whose Cache removes what is unused, and the store of its node's pods.
func cleans(t *testing.T) (*bench, cache.Indexer) {
	b := setUp(t)
	pods := cache.NewIndexer(cache.MetaNamespaceKeyFunc, nil)
	b.unused, b.architecture, b.metrics = unused, amd64, metrics.New("v1")
	b.pods = corev1listers.NewPodLister(pods)
	return b, pods
}

// looks has the Cache look at the disks after a while.
func (b *bench) looks(after time.Duration) {
	b.t.Helper()
	b.clock = b.clock.Add(after)
	if err := b.clean(b.t.Context()); err != nil {
		b.t.Fatal(err)
	}
}

func (b *bench) there(disk *modelpb.Disk) bool {
	b.t.Helper()
	return slices.ContainsFunc(b.disks(), func(d *modelpb.Disk) bool { return d.GetId() == disk.GetId() })
}

func (b *bench) removed(want float64) {
	b.t.Helper()
	if got := metricstest.Read(b.t, b.metrics)[`vxlet_gc_removed_total{kind="image"}`]; got != want {
		b.t.Errorf("%v removed disks are counted, want %v", got, want)
	}
}

func podWith(image, imageID string) *corev1.Pod {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "web"},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: image}}},
	}
	if imageID != "" {
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "main", ImageID: imageID}}
	}
	return pod
}

func TestCleanWhatIsUsed(t *testing.T) {
	const image = "docker.io/library/app@"
	points := func(b *bench, points ...*modelpb.Point) {
		b.control.Override("Point.List", func(context.Context, proto.Message) (proto.Message, error) {
			return &pointpb.ListAnswer{Points: points}, nil
		})
	}
	copied := func(b *bench, disk *modelpb.Disk, labels map[string]string) *modelpb.Disk {
		made, err := b.virtax.Disk.Copy(b.t.Context(), &diskpb.CopyRequest{Disk: disk.GetId(), Described: &modelpb.Described{Labels: &modelpb.Labels{Labels: labels}}})
		if err != nil {
			b.t.Fatal(err)
		}
		return made
	}
	for _, test := range []struct {
		name  string
		stays bool
		use   func(b *bench, pods cache.Indexer, disk *modelpb.Disk, digest string)
	}{
		{"nothing uses it", false, func(*bench, cache.Indexer, *modelpb.Disk, string) {}},
		{"a pod runs from it", true, func(_ *bench, pods cache.Indexer, _ *modelpb.Disk, digest string) {
			_ = pods.Add(podWith("app:gone", image+digest))
		}},
		{"an init container ran from it", true, func(_ *bench, pods cache.Indexer, _ *modelpb.Disk, digest string) {
			pod := podWith("app:gone", "")
			pod.Status.InitContainerStatuses = []corev1.ContainerStatus{{Name: "first", ImageID: image + digest}}
			_ = pods.Add(pod)
		}},
		{"a pod waits that has it by its tag", true, func(_ *bench, pods cache.Indexer, _ *modelpb.Disk, _ string) {
			_ = pods.Add(podWith("app:1", ""))
		}},
		{"a pod waits that has it by its digest", true, func(b *bench, pods cache.Indexer, _ *modelpb.Disk, digest string) {
			b.known = map[question]source{}
			_ = pods.Add(podWith("app@"+digest, ""))
		}},
		{"a pod waits that has it for an init container", true, func(_ *bench, pods cache.Indexer, _ *modelpb.Disk, _ string) {
			pod := podWith("app:2", "")
			pod.Spec.InitContainers = []corev1.Container{{Name: "first", Image: "app:1"}}
			_ = pods.Add(pod)
		}},
		{"an ephemeral container waits for it", true, func(_ *bench, pods cache.Indexer, _ *modelpb.Disk, _ string) {
			pod := podWith("app:2", "")
			pod.Spec.EphemeralContainers = []corev1.EphemeralContainer{{EphemeralContainerCommon: corev1.EphemeralContainerCommon{Name: "debug", Image: "app:1"}}}
			_ = pods.Add(pod)
		}},
		{"an image volume of a pod that waits has it", true, func(_ *bench, pods cache.Indexer, _ *modelpb.Disk, _ string) {
			pod := podWith("app:2", "")
			pod.Spec.Volumes = []corev1.Volume{{Name: "files", VolumeSource: corev1.VolumeSource{Image: &corev1.ImageVolumeSource{Reference: "app:1"}}}}
			pod.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{Name: "files", MountPath: "/files"}}
			_ = pods.Add(pod)
		}},
		{"a pod of another image", false, func(_ *bench, pods cache.Indexer, _ *modelpb.Disk, _ string) {
			_ = pods.Add(podWith("app:2", image+"sha256:"+strings.Repeat("a", 64)))
		}},
		{"the root disk of a pod that this controller has not seen", true, func(b *bench, _ cache.Indexer, disk *modelpb.Disk, _ string) {
			copied(b, disk, state.ForPod("test", state.RolePod, state.Pod{UID: "1", Namespace: "default", Name: "x"}))
		}},
		{"a disk of another cluster", false, func(b *bench, _ cache.Indexer, disk *modelpb.Disk, _ string) {
			copied(b, disk, state.ForPod("other", state.RolePod, state.Pod{UID: "1", Namespace: "default", Name: "x"}))
		}},
		{"a ready-point says so", true, func(b *bench, _ cache.Indexer, _ *modelpb.Disk, digest string) {
			points(b, &modelpb.Point{Id: "pnt_1", Labels: map[string]string{state.LabelImage: image + digest}})
		}},
		{"a disk of a ready-point says so", true, func(b *bench, _ cache.Indexer, disk *modelpb.Disk, _ string) {
			frozen := copied(b, disk, map[string]string{"some": "body"})
			points(b, &modelpb.Point{Id: "pnt_1", Disks: []*modelpb.PointDisk{{Name: "boot", Disk: frozen.GetId()}}})
		}},
		{"a ready-point that has failed", false, func(b *bench, _ cache.Indexer, _ *modelpb.Disk, digest string) {
			points(b, &modelpb.Point{Id: "pnt_1", Failed: proto.String("no"), Labels: map[string]string{state.LabelImage: image + digest}})
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			b, pods := cleans(t)
			digest := b.push("app:1", b.image())
			disk := b.ensure(Request{Reference: "app:1", Architecture: amd64})
			test.use(b, pods, disk, digest)
			b.looks(0)
			b.looks(unused - time.Second)
			if !b.there(disk) {
				t.Fatal("it is gone before its time")
			}
			b.looks(time.Second)
			if b.there(disk) != test.stays {
				t.Errorf("it is there: %v, want %v", !test.stays, test.stays)
			}
			b.removed(map[bool]float64{true: 0, false: 1}[test.stays])
		})
	}
}

// A point of which nobody knows what it needs could need any of them.
func TestCleanNothingForAPointThatDoesNotSay(t *testing.T) {
	b, _ := cleans(t)
	b.push("app:1", b.image())
	disk := b.ensure(Request{Reference: "app:1", Architecture: amd64})
	b.looks(0)
	b.control.Override("Point.List", func(context.Context, proto.Message) (proto.Message, error) {
		return &pointpb.ListAnswer{Points: []*modelpb.Point{{Id: "pnt_1", Disks: []*modelpb.PointDisk{{Name: "boot", Disk: "dsk_gone"}}}}}, nil
	})
	b.clock = b.clock.Add(2 * unused)
	if err := b.clean(t.Context()); err == nil || !strings.Contains(err.Error(), "pnt_1") {
		t.Errorf("got %v, want an error that names the point", err)
	}
	if !b.there(disk) {
		t.Error("the disk is gone")
	}
}

// Only what has the labels of this cluster's images is ever removed, and of those only what is for this node.
func TestCleanLeavesOthersAlone(t *testing.T) {
	b, _ := cleans(t)
	digest := "sha256:" + strings.Repeat("b", 64)
	image := "docker.io/library/app@" + digest
	theirs := []*modelpb.Disk{
		b.disk(state.ForCluster("other", state.RoleImage).With(state.LabelImageDigest, digest), image),
		b.disk(state.Labels{state.LabelImageDigest: digest}, image),
		b.disk(state.ForCluster("test", state.RoleImage), image), // no digest: Ensure did not make it
	}
	for _, role := range []state.Role{state.RoleK3s, state.RoleVolume, state.RoleSnapshot, state.RoleGateway} {
		theirs = append(theirs, b.disk(state.ForCluster("test", role).With(state.LabelImageDigest, "sha256:"+strings.Repeat("c", 64)), image))
	}
	b.push("single:1", b.image())
	theirs = append(theirs, b.ensure(Request{Reference: "single:1", Architecture: arm64}))
	ours := b.ensure(Request{Reference: "single:1", Architecture: amd64})
	b.looks(0)
	b.looks(2 * unused)
	if b.there(ours) {
		t.Error("the disk of this node is still there")
	}
	for i, disk := range theirs {
		if !b.there(disk) {
			t.Errorf("the disk %d is gone, with the labels %v", i, disk.GetLabels())
		}
	}
}

// A pod that comes while the disks are looked at gets one that stays.
func TestCleanWhileAPodComes(t *testing.T) {
	for _, policy := range []corev1.PullPolicy{corev1.PullIfNotPresent, corev1.PullAlways, corev1.PullNever} {
		b, _ := cleans(t)
		b.push("app:1", b.image())
		disk := b.ensure(Request{Reference: "app:1", Architecture: amd64})
		b.looks(0)
		b.control.Override("Point.List", func(context.Context, proto.Message) (proto.Message, error) { // after the list of the disks
			b.ensure(Request{Reference: "app:1", Architecture: amd64, Policy: policy})
			return &pointpb.ListAnswer{}, nil
		})
		b.looks(2 * unused)
		b.removeUnused(t.Context(), disk) // also when it was chosen before the pod came
		if !b.there(disk) {
			t.Errorf("%s: the disk that the pod was given is gone", policy)
		}
	}
}

// A disk that is still being made is for somebody, however long that takes.
func TestCleanWhileItIsMade(t *testing.T) {
	b, _ := cleans(t)
	digest := "sha256:" + strings.Repeat("b", 64)
	disk := &modelpb.Disk{Id: "dsk_1", Labels: b.labels(digest)}
	b.control.Override("Disk.List", func(context.Context, proto.Message) (proto.Message, error) {
		return &diskpb.ListAnswer{Disks: []*modelpb.Disk{disk}}, nil
	})
	b.looks(0)
	b.looks(2 * unused)
	if n := len(b.control.Calls("Disk.Remove")); n != 0 {
		t.Fatal("it was removed")
	}
	disk.Failed = proto.String("no")
	b.looks(unused)
	if n := len(b.control.Calls("Disk.Remove")); n != 1 {
		t.Errorf("%d removals of the disk that failed, want 1", n)
	}
}

// A pod is given a disk that took longer to be made than one may be unused.
func TestCleanOnceItIsMade(t *testing.T) {
	b, _ := cleans(t)
	b.push("app:1", b.image())
	disk := b.ensure(Request{Reference: "app:1", Architecture: amd64})
	b.control.Override("Disk.Ready", func(context.Context, proto.Message) (proto.Message, error) {
		b.clock = b.clock.Add(2 * unused)
		return disk, nil
	})
	b.ensure(Request{Reference: "app:1", Architecture: amd64})
	b.removeUnused(t.Context(), disk)
	if !b.there(disk) {
		t.Error("the disk that the pod was given is gone")
	}
}

// What was removed is fetched again, for a pod by tag and for one by digest.
func TestEnsureAfterClean(t *testing.T) {
	for _, policy := range []corev1.PullPolicy{corev1.PullIfNotPresent, corev1.PullAlways} {
		b, _ := cleans(t)
		b.unused = tagLife / 2 // so that the answer of the registry is still remembered
		digest := b.push("app:1", b.image())
		for _, reference := range []string{"app:1", "app@" + digest} {
			request := Request{Reference: reference, Architecture: amd64, Policy: policy}
			disk := b.ensure(request)
			b.looks(0)
			b.looks(b.unused)
			if b.there(disk) {
				t.Fatalf("%s: the disk is still there", reference)
			}
			if again := b.ensure(request); again.GetId() == disk.GetId() || !b.there(again) {
				t.Errorf("%s: got %s, which was removed", reference, again.GetId())
			}
		}
	}
}

func TestCleanThatFails(t *testing.T) {
	b, _ := cleans(t)
	b.push("app:1", b.image())
	disk := b.ensure(Request{Reference: "app:1", Architecture: amd64})
	b.looks(0)
	b.control.FailNext("Disk.Remove", errors.New("not now"), 1)
	b.looks(unused)
	if !b.there(disk) || !strings.Contains(b.log.String(), "not now") {
		t.Errorf("there: %v, and the log says\n%s", b.there(disk), b.log)
	}
	b.removed(0)
	for _, method := range []string{"Disk.List", "Point.List"} {
		b.control.FailNext(method, fakecontrol.OutcomeUnknown("no"), 1)
		if err := b.clean(t.Context()); err == nil {
			t.Errorf("no error although %s failed", method)
		}
	}
	if !b.there(disk) {
		t.Error("it is gone although not all could be looked at")
	}
	b.looks(0)
	if b.there(disk) {
		t.Error("the removal was not tried again")
	}
	b.removed(1)
}

// A controller that starts anew does not know since when a disk is unused, and so gives it the whole time.
func TestCleanAfterRestart(t *testing.T) {
	b, _ := cleans(t)
	b.push("app:1", b.image())
	disk := b.ensure(Request{Reference: "app:1", Architecture: amd64})
	b.used = map[string]time.Time{}
	b.looks(2 * unused)
	b.looks(unused - time.Second)
	if !b.there(disk) {
		t.Fatal("it is gone before its time")
	}
	b.looks(time.Second)
	if b.there(disk) {
		t.Error("it is still there")
	}
}

func TestRunOfClean(t *testing.T) {
	b, _ := cleans(t)
	b.push("app:1", b.image())
	disk := b.ensure(Request{Reference: "app:1", Architecture: amd64})
	b.now, b.unused = time.Now, 0
	run := func(atMost time.Duration) {
		ctx, cancel := context.WithTimeout(t.Context(), atMost)
		defer cancel()
		if err := b.Run(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("it ended with %v", err)
		}
	}
	b.used = map[string]time.Time{disk.GetId(): time.Now().Add(-time.Hour)}
	run(20 * time.Millisecond)
	if !b.there(disk) {
		t.Error("0 is for never")
	}
	b.unused = 10 * time.Millisecond
	run(300 * time.Millisecond)
	if b.there(disk) {
		t.Error("it is still there")
	}
}
