package images

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/registry"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/random"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"

	"github.com/Manuel-dev01/vxlet/internal/state"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

const (
	amd64 = modelpb.Architecture_ARCHITECTURE_X86_64
	arm64 = modelpb.Architecture_ARCHITECTURE_ARM64
)

// hub is every registry there is. It is called without a network, so nothing can reach the internet.
type hub struct {
	handler http.Handler

	mu       sync.Mutex
	asked    []string // method and path
	down     bool
	password string // that robot has to give; anybody may read when empty
}

func (h *hub) RoundTrip(r *http.Request) (*http.Response, error) {
	h.mu.Lock()
	h.asked = append(h.asked, r.Method+" "+r.URL.Path)
	down, password := h.down, h.password
	h.mu.Unlock()
	if down {
		return nil, errors.New("the registry is down")
	}
	if err := r.Context().Err(); err != nil {
		return nil, err
	}
	answer := httptest.NewRecorder()
	if user, given, _ := r.BasicAuth(); password != "" && (user != "robot" || given != password) {
		answer.Header().Set("WWW-Authenticate", `Basic realm="hub"`)
		// A registry that repeats what it was given.
		http.Error(answer, `{"errors":[{"code":"UNAUTHORIZED","message":"no entry with `+given+`"}]}`, http.StatusUnauthorized)
	} else {
		if r.Body == nil {
			r.Body = http.NoBody
		}
		h.handler.ServeHTTP(answer, r)
	}
	response := answer.Result()
	response.Request = r
	return response, nil
}

func (h *hub) set(change func(*hub)) {
	h.mu.Lock()
	defer h.mu.Unlock()
	change(h)
}

// count says how often a manifest was asked for with a method.
func (h *hub) count(method string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for _, one := range h.asked {
		if strings.HasPrefix(one, method+" ") && strings.Contains(one, "/manifests/") {
			n++
		}
	}
	return n
}

type bench struct {
	*Cache
	t       *testing.T
	control *fakecontrol.Control
	hub     *hub
	log     *bytes.Buffer
	clock   time.Time
}

func setUp(t *testing.T) *bench {
	t.Helper()
	b := &bench{
		t: t, control: fakecontrol.New(t), log: &bytes.Buffer{}, clock: time.Unix(1_800_000_000, 0),
		hub: &hub{handler: registry.New(registry.Logger(log.New(io.Discard, "", 0)))},
	}
	b.Cache = New(Config{
		Virtax: b.control.Dial(), Cluster: "test", Transport: b.hub,
		Log: slog.New(slog.NewTextHandler(b.log, &slog.HandlerOptions{Level: slog.LevelDebug})),
	})
	b.pause = time.Millisecond
	b.now = func() time.Time { return b.clock }
	return b
}

func (b *bench) image() v1.Image {
	b.t.Helper()
	image, err := random.Image(64, 1)
	if err != nil {
		b.t.Fatal(err)
	}
	return image
}

func (b *bench) push(reference string, image remote.Taggable) string {
	b.t.Helper()
	ref, err := name.ParseReference(reference)
	if err != nil {
		b.t.Fatal(err)
	}
	options := []remote.Option{remote.WithTransport(b.hub)}
	if index, ok := image.(v1.ImageIndex); ok {
		err = remote.WriteIndex(ref, index, options...)
	} else {
		err = remote.Write(ref, image.(v1.Image), options...)
	}
	if err != nil {
		b.t.Fatal(err)
	}
	b.hub.set(func(h *hub) { h.asked = nil })
	return digestOf(b.t, image)
}

func digestOf(t *testing.T, image any) string {
	t.Helper()
	digest, err := image.(interface{ Digest() (v1.Hash, error) }).Digest()
	if err != nil {
		t.Fatal(err)
	}
	return digest.String()
}

func platform(image v1.Image, os, architecture, variant string) mutate.IndexAddendum {
	return mutate.IndexAddendum{Add: image, Descriptor: v1.Descriptor{
		Platform: &v1.Platform{OS: os, Architecture: architecture, Variant: variant},
	}}
}

func (b *bench) made() []*diskpb.FromImageRequest {
	var made []*diskpb.FromImageRequest
	for _, call := range b.control.Calls("Disk.FromImage") {
		made = append(made, call.Request.(*diskpb.FromImageRequest))
	}
	return made
}

func (b *bench) disks() []*modelpb.Disk {
	b.t.Helper()
	answer, err := b.virtax.Disk.List(b.t.Context(), &diskpb.ListRequest{})
	if err != nil {
		b.t.Fatal(err)
	}
	return answer.GetDisks()
}

func (b *bench) ensure(r Request) *modelpb.Disk {
	b.t.Helper()
	disk, err := b.Ensure(b.t.Context(), r)
	if err != nil {
		b.t.Fatalf("Ensure(%s): %v", r.Reference, err)
	}
	return disk
}

// refused asks for an image and checks the reason it cannot be had.
func (b *bench) refused(r Request, reason string) *Error {
	b.t.Helper()
	disk, err := b.Ensure(b.t.Context(), r)
	failure, ok := errors.AsType[*Error](err)
	if !ok || failure.Reason != reason {
		b.t.Fatalf("Ensure(%s) = %v, %v, want %s", r.Reference, disk.GetId(), err, reason)
	}
	return failure
}

func TestEnsurePlatform(t *testing.T) {
	b := setUp(t)
	plain, newer, arm, windows, single := b.image(), b.image(), b.image(), b.image(), b.image()
	index := mutate.AppendManifests(empty.Index,
		mutate.IndexAddendum{Add: b.image()}, // no platform
		platform(windows, "windows", "amd64", ""),
		platform(newer, "linux", "amd64", "v3"),
		platform(plain, "linux", "amd64", ""),
		platform(arm, "linux", "arm64", "v8"),
		platform(b.image(), "unknown", "unknown", ""), // an attestation
	)
	top := b.push("app:1", index)
	b.push("quay.io/team/single", single)
	b.push("newer:1", mutate.AppendManifests(empty.Index, platform(newer, "linux", "amd64", "v3")))
	b.push("windows:1", mutate.AppendManifests(empty.Index, platform(windows, "windows", "amd64", "")))

	for _, test := range []struct {
		name, reference string
		architecture    modelpb.Architecture
		repository      string
		want            v1.Image // none when nil
	}{
		{"short name", "app:1", amd64, "docker.io/library/app", plain},
		{"arm64", "docker.io/library/app:1", arm64, "docker.io/library/app", arm},
		{"index by digest", "app@" + top, amd64, "docker.io/library/app", plain},
		{"tag and digest", "app:other@" + top, amd64, "docker.io/library/app", plain},
		{"platform manifest by digest", "app@" + digestOf(t, arm), arm64, "docker.io/library/app", arm},
		{"no index, and no tag", "quay.io/team/single", amd64, "quay.io/team/single", single},
		{"only for newer processors", "newer:1", amd64, "docker.io/library/newer", newer},
		{"no such platform", "windows:1", amd64, "", nil},
		{"no such tag", "app:2", amd64, "", nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			request := Request{Reference: test.reference, Architecture: test.architecture}
			if test.want == nil {
				b.refused(request, ReasonPull)
				return
			}
			disk := b.ensure(request)
			digest := digestOf(t, test.want)
			name, err := state.ImageName(digest)
			if err != nil {
				t.Fatal(err)
			}
			if !disk.GetReady() || disk.GetName() != name || disk.GetArchitecture() != test.architecture {
				t.Errorf("disk %v, want a ready one named %s for %v", disk, name, test.architecture)
			}
			// The repository of the first who asked stays, so only the digest is the same for all.
			if !strings.HasSuffix(disk.GetSays().GetImage(), "@"+digest) {
				t.Errorf("made from %s, want %s", disk.GetSays().GetImage(), digest)
			}
			for key, want := range map[string]string{
				state.LabelCluster: "test", state.LabelRole: "image", state.LabelImage: test.repository, state.LabelImageDigest: digest,
			} {
				if got := disk.GetLabels()[key]; got != want && !(key == state.LabelImage && test.want == newer) {
					t.Errorf("label %s is %q, want %q", key, got, want)
				}
			}
		})
	}
}

// One manifest with no index is asked for by the nodes of both architectures. The disk of one must not be
// given to the other: virtax refuses a machine whose boot disk is of another architecture.
func TestEnsureSameManifestOtherArchitecture(t *testing.T) {
	b := setUp(t)
	b.push("single:1", b.image())
	one := b.ensure(Request{Reference: "single:1", Architecture: amd64})
	other := b.ensure(Request{Reference: "single:1", Architecture: arm64})
	if one.GetId() == other.GetId() || other.GetArchitecture() != arm64 {
		t.Errorf("both architectures got %v and %v", one, other)
	}
}

func TestEnsureManyAtOnce(t *testing.T) {
	b := setUp(t)
	b.push("app:1", mutate.AppendManifests(empty.Index, platform(b.image(), "linux", "amd64", "")))
	b.control.Latency("Disk.FromImage", 50*time.Millisecond)
	var all sync.WaitGroup
	ids := make([]string, 50)
	for i := range ids {
		all.Go(func() {
			disk, err := b.Ensure(t.Context(), Request{Reference: "app:1", Policy: corev1.PullAlways})
			if err != nil {
				t.Error(err)
			}
			ids[i] = disk.GetId()
		})
	}
	all.Wait()
	for _, id := range ids {
		if id != ids[0] {
			t.Fatalf("different disks: %q", ids)
		}
	}
	if made := b.made(); len(made) != 1 {
		t.Errorf("%d disks were asked for, want 1", len(made))
	}
	// Docker Hub counts a GET as a pull, and limits those.
	if n := b.hub.count("GET"); n != 1 {
		t.Errorf("%d manifests were read, want 1", n)
	}
}

func TestEnsureCancelled(t *testing.T) {
	b := setUp(t)
	b.push("app:1", b.image())
	b.control.Latency("Disk.FromImage", 100*time.Millisecond)

	first, cancel := context.WithCancel(t.Context())
	gone := make(chan error)
	go func() {
		_, err := b.Ensure(first, Request{Reference: "app:1"})
		gone <- err
	}()
	for len(b.control.Calls("Disk.List")) == 0 { // the first has begun the work
		time.Sleep(time.Millisecond)
	}
	second := make(chan error)
	go func() {
		_, err := b.Ensure(t.Context(), Request{Reference: "app:1"})
		second <- err
	}()
	cancel()
	if err := <-gone; !errors.Is(err, context.Canceled) {
		t.Errorf("the cancelled caller got %v", err)
	}
	if err := <-second; err != nil {
		t.Errorf("the other caller got %v", err)
	}
	if made := b.made(); len(made) != 1 {
		t.Errorf("%d disks were asked for, want 1", len(made))
	}
	b.ensure(Request{Reference: "app:1"}) // the cancelled call holds nothing up
}

func TestEnsurePolicy(t *testing.T) {
	b := setUp(t)
	old := b.push("app:1", b.image())
	request := Request{Reference: "app:1", Policy: corev1.PullIfNotPresent}
	is := func(disk *modelpb.Disk, digest string) {
		t.Helper()
		if got := disk.GetLabels()[state.LabelImageDigest]; got != digest {
			t.Errorf("got the image %s, want %s", got, digest)
		}
	}
	is(b.ensure(request), old)
	moved := b.push("app:1", b.image())

	b.clock = b.clock.Add(tagLife - time.Second)
	is(b.ensure(request), old)
	if n := b.hub.count("HEAD"); n != 0 {
		t.Errorf("the registry was asked %d times within the life of the answer", n)
	}
	always := request
	always.Policy = corev1.PullAlways
	is(b.ensure(always), moved)
	is(b.ensure(always), moved)
	if n := b.hub.count("HEAD"); n != 2 {
		t.Errorf("the registry was asked %d times for two pods with Always, want 2", n)
	}

	b.push("app:1", b.image())
	b.clock = b.clock.Add(tagLife + time.Second)
	b.hub.set(func(h *hub) { h.down = true })
	is(b.ensure(request), moved) // as last known
	b.refused(always, ReasonPull)
	b.hub.set(func(h *hub) { h.down = false })
	b.clock = b.clock.Add(tagRetry + time.Second)
	if disk := b.ensure(request); disk.GetLabels()[state.LabelImageDigest] == moved {
		t.Error("the old answer is still used after the registry came back")
	}
}

// A digest that has a disk needs no registry, also in a controller that has just started.
func TestEnsureDigestWithoutRegistry(t *testing.T) {
	b := setUp(t)
	digest := b.push("app:1", b.image())
	first := b.ensure(Request{Reference: "app:1"})
	b.hub.set(func(h *hub) { h.down = true })
	b.Cache.known = map[question]source{}
	if disk := b.ensure(Request{Reference: "app@" + digest}); disk.GetId() != first.GetId() {
		t.Errorf("got %s, want %s", disk.GetId(), first.GetId())
	}
}

func TestEnsureNever(t *testing.T) {
	b := setUp(t)
	digest := b.push("app:1", b.image())
	never := Request{Reference: "app:1", Policy: corev1.PullNever}
	b.refused(never, ReasonNeverPull)
	b.refused(never, ReasonNeverPull) // and no backoff
	b.refused(Request{Reference: "app:none", Policy: corev1.PullNever}, ReasonNeverPull)
	if len(b.made()) != 0 {
		t.Fatal("a disk was made")
	}
	made := b.ensure(Request{Reference: "app:1"})
	if disk := b.ensure(never); disk.GetId() != made.GetId() {
		t.Errorf("got %v, want %v", disk, made)
	}
	b.hub.set(func(h *hub) { h.down = true })
	b.ensure(Request{Reference: "app@" + digest, Policy: corev1.PullNever})
}

func TestEnsureInvalidName(t *testing.T) {
	b := setUp(t)
	for _, reference := range []string{"", "Upper/Case", "app:a b", "app@sha256:short", "app@sha512:" + strings.Repeat("a", 128)} {
		b.refused(Request{Reference: reference}, ReasonInvalidName)
	}
}

func TestEnsureFailedDisk(t *testing.T) {
	b := setUp(t)
	digest := b.push("app:1", b.image())
	image := "docker.io/library/app@" + digest
	b.control.ImageFails(image, "the layer cannot be read")
	request := Request{Reference: "app:1"}

	for i, delay := range []time.Duration{10, 20, 40, 80, 160, 300, 300} {
		if failure := b.refused(request, ReasonPull); !strings.Contains(failure.Error(), "the layer cannot be read") {
			t.Fatalf("the error does not say why: %v", failure)
		}
		if n := len(b.made()); n != i+1 {
			t.Fatalf("%d disks were asked for in %d tries", n, i+1)
		}
		if left := b.disks(); len(left) != 0 {
			t.Fatalf("the failed disk is still there: %v", left)
		}
		b.clock = b.clock.Add(delay*time.Second - time.Millisecond)
		if failure := b.refused(request, ReasonBackOff); !strings.Contains(failure.Error(), "the layer cannot be read") {
			t.Fatalf("the backoff does not say why: %v", failure)
		}
		b.clock = b.clock.Add(time.Millisecond)
	}
	b.control.Image(image, &modelpb.ImageSays{Command: []string{"/app"}})
	if disk := b.ensure(request); disk.GetSays().GetCommand()[0] != "/app" {
		t.Errorf("the disk says %v", disk.GetSays())
	}
	if len(b.waits) != 0 {
		t.Error("the backoff goes on after a success")
	}
}

// Many pods that wait for one failure are one failure.
func TestEnsureFailureCountsOnce(t *testing.T) {
	b := setUp(t)
	b.control.ImageFails("docker.io/library/app@"+b.push("app:1", b.image()), "no")
	b.control.Latency("Disk.FromImage", 50*time.Millisecond)
	var all sync.WaitGroup
	for range 20 {
		all.Go(func() { _, _ = b.Ensure(t.Context(), Request{Reference: "app:1"}) })
	}
	all.Wait()
	b.clock = b.clock.Add(firstBackOff)
	b.refused(Request{Reference: "app:1"}, ReasonPull)
}

func (b *bench) disk(labels state.Labels, image string) *modelpb.Disk {
	b.t.Helper()
	digest := image[strings.Index(image, "sha256:"):]
	name, err := state.ImageName(digest)
	if err != nil {
		b.t.Fatal(err)
	}
	disk, err := b.virtax.Disk.FromImage(b.t.Context(), &diskpb.FromImageRequest{
		Image: image, Described: &modelpb.Described{Name: &name, Labels: &modelpb.Labels{Labels: labels}},
	})
	if err != nil {
		b.t.Fatal(err)
	}
	return disk
}

func TestEnsureLeavesOthersAlone(t *testing.T) {
	b := setUp(t)
	digest := b.push("app:1", b.image())
	image := "docker.io/library/app@" + digest
	b.control.ImageFails(image, "no")
	theirs := b.disk(state.ForCluster("other", state.RoleImage).With(state.LabelImageDigest, digest), image)
	ours := b.disk(b.labels(digest), image) // failed, from an earlier run
	b.control.Image(image, &modelpb.ImageSays{})

	disk := b.ensure(Request{Reference: "app:1"})
	if disk.GetId() == theirs.GetId() || disk.GetId() == ours.GetId() {
		t.Errorf("got the disk %s, which has failed", disk.GetId())
	}
	b.remove(t.Context(), theirs)
	left := b.disks()
	if len(left) != 2 || left[0].GetId() != theirs.GetId() || left[1].GetId() != disk.GetId() {
		t.Errorf("left are %v, want the other cluster's and the new one", left)
	}
}

func TestEnsureKeepsOldest(t *testing.T) {
	b := setUp(t)
	digest := b.push("app:1", b.image())
	image := "docker.io/library/app@" + digest
	oldest := b.disk(b.labels(digest), image)
	time.Sleep(2 * time.Millisecond) // Windows' clock is coarse
	b.disk(b.labels(digest), image)
	if disk := b.ensure(Request{Reference: "app:1"}); disk.GetId() != oldest.GetId() {
		t.Errorf("got %s, want the oldest, %s", disk.GetId(), oldest.GetId())
	}
	if left := b.disks(); len(left) != 1 || left[0].GetId() != oldest.GetId() {
		t.Errorf("left are %v, want the oldest", left)
	}
}

func TestEnsureOutcomeUnknown(t *testing.T) {
	b := setUp(t)
	b.push("app:1", b.image())
	b.push("app:2", b.image())

	b.control.FailNextAfterChange("Disk.FromImage", fakecontrol.OutcomeUnknown("the leader stopped"), 1)
	b.ensure(Request{Reference: "app:1"})
	if n := len(b.made()); n != 1 {
		t.Errorf("%d disks were asked for, want 1: the first was made", n)
	}

	b.control.FailNext("Disk.FromImage", fakecontrol.OutcomeUnknown("the leader stopped"), 1)
	_, err := b.Ensure(t.Context(), Request{Reference: "app:2"})
	if !client.Is(err, client.CodeOutcomeUnknown) {
		t.Fatalf("got %v, want the cluster's own error", err)
	}
	if n := len(b.made()); n != 2 {
		t.Errorf("%d disks were asked for, want 2: the second may still come", n)
	}
	b.ensure(Request{Reference: "app:2"}) // at once: trouble with the cluster is no reason for a backoff
}

func TestEnsureCredentials(t *testing.T) {
	const password = "correct-horse"
	b := setUp(t)
	b.push("quay.io/team/app:1", mutate.AppendManifests(empty.Index, platform(b.image(), "linux", "amd64", "")))
	b.hub.set(func(h *hub) { h.password = password })
	secrets := func(data ...string) *PullSecrets {
		var all []*corev1.Secret
		for _, one := range data {
			all = append(all, jsonSecret(one))
		}
		keychain, err := NewPullSecrets(all...)
		if err != nil {
			t.Fatal(err)
		}
		return keychain
	}
	wrong := `{"auths":{"quay.io/team":{"username":"robot","password":"wrong-battery"}}}`
	right := `{"auths":{"quay.io":{"username":"robot","password":"` + password + `"}}}`
	request := func(keychain authn.Keychain) Request {
		return Request{Reference: "quay.io/team/app:1", Credentials: keychain}
	}

	b.refused(request(nil), ReasonPull)
	if failure := b.refused(request(secrets(wrong)), ReasonPull); strings.Contains(failure.Error()+errors.Unwrap(failure).Error(), "wrong-battery") {
		t.Errorf("the error tells the password: %v", failure)
	}
	b.refused(request(secrets(wrong)), ReasonBackOff)
	// The next pod has both, and the failure of the others is not its own.
	b.ensure(request(secrets(wrong, right)))
	made := b.made()
	if len(made) != 1 {
		t.Fatalf("%d disks were asked for, want 1", len(made))
	}
	want := &diskpb.Credentials{Username: "robot", Password: &diskpb.Credentials_Text{Text: password}}
	if !proto.Equal(made[0].GetCredentials(), want) {
		t.Error("virtax was not given the credentials that opened the registry")
	}
	if log := b.log.String(); strings.Contains(log, password) || strings.Contains(log, "wrong-battery") {
		t.Errorf("the log tells a password:\n%s", log)
	}
}

// virtax's own words are scrubbed as well.
func TestEnsureFailedDiskTellsNoPassword(t *testing.T) {
	b := setUp(t)
	digest := b.push("quay.io/team/app:1", b.image())
	b.control.ImageFails("quay.io/team/app@"+digest, "401 for robot:correct-horse")
	keychain, err := NewPullSecrets(jsonSecret(`{"auths":{"quay.io":{"username":"robot","password":"correct-horse"}}}`))
	if err != nil {
		t.Fatal(err)
	}
	failure := b.refused(Request{Reference: "quay.io/team/app:1", Credentials: keychain}, ReasonPull)
	if strings.Contains(failure.Error(), "correct-horse") || !strings.Contains(failure.Error(), "401 for robot") {
		t.Errorf("the error is %v", failure)
	}
}

func TestEnsureClusterTrouble(t *testing.T) {
	b := setUp(t)
	b.push("app:1", b.image())
	for _, method := range []string{"Disk.List", "Disk.FromImage", "Disk.Ready"} {
		b.control.FailNext(method, fakecontrol.NoLeader(), 1)
		_, err := b.Ensure(t.Context(), Request{Reference: "app:1"})
		if _, ok := errors.AsType[*Error](err); ok || !client.Is(err, client.CodeNoLeader) {
			t.Errorf("%s: got %v, want the cluster's own error", method, err)
		}
	}
	b.ensure(Request{Reference: "app:1"})
	if n := len(b.disks()); n != 1 {
		t.Errorf("%d disks, want 1", n)
	}
}
