// Package images turns the image of a container into a virtax disk that pods' root disks are copied from.
//
// There is one disk for each platform manifest and vxlet cluster. It is found again by its labels, so it is
// made once however many pods ask for it, and a controller that starts anew goes on with the same disks.
package images

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	"golang.org/x/sync/singleflight"
	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	corev1listers "k8s.io/client-go/listers/core/v1"

	"github.com/Manuel-dev01/vxlet/internal/metrics"
	"github.com/Manuel-dev01/vxlet/internal/state"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// The reasons of an Error: what a waiting container shows, in the kubelet's words.
const (
	ReasonPull         = "ErrImagePull"
	ReasonBackOff      = "ImagePullBackOff"
	ReasonInvalidName  = "InvalidImageName"
	ReasonNeverPull    = "ErrImageNeverPull"
	firstBackOff       = 10 * time.Second
	mostBackOff        = 5 * time.Minute
	defaultMakeTimeout = 15 * time.Minute
)

// Error says that an image cannot be had. Trouble with virtax's API is not one: that error comes as the
// client gave it, and holds up no later try.
type Error struct {
	Reason  string
	Message string // for the container's status; it holds no password
	cause   error
}

func (e *Error) Error() string { return e.Reason + ": " + e.Message }

// Unwrap gives what the registry or the cluster said, when it can be told.
func (e *Error) Unwrap() error { return e.cause }

// Config is what a Cache is made from.
type Config struct {
	Virtax  *client.Client
	Cluster string // the vxlet cluster, as in state.LabelCluster
	// Transport reaches the registries. go-containerregistry's default when nil.
	Transport http.RoundTripper
	Log       *slog.Logger

	// The rest is for Run, which removes the disks of one node's architecture that nothing has used for as long as
	// Unused says, and none when that is 0. Pods are those of the node. Metrics may be nil.
	Unused       time.Duration
	Architecture modelpb.Architecture
	Pods         corev1listers.PodLister
	Metrics      *metrics.Metrics
}

// Cache finds and makes image disks. It is safe for use by several goroutines.
type Cache struct {
	virtax    *client.Client
	cluster   string
	transport http.RoundTripper
	log       *slog.Logger

	now         func() time.Time
	pause       time.Duration // between looks for a disk that may have been made
	makeTimeout time.Duration

	unused       time.Duration
	architecture modelpb.Architecture
	pods         corev1listers.PodLister
	metrics      *metrics.Metrics
	removing     sync.RWMutex // held while a disk that nobody uses goes, and for reading while one is looked for

	flights   singleflight.Group
	platforms sync.Map // index and architecture → digest; true for ever, and small

	mu    sync.Mutex
	known map[question]source
	waits map[question]*wait
	used  map[string]time.Time // by disk: when it was last seen to be used, or first seen
}

// wait is the backoff of a question that failed.
type wait struct {
	until time.Time
	delay time.Duration
	last  string
}

// New makes an empty Cache.
func New(cfg Config) *Cache {
	log := cfg.Log
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &Cache{
		virtax: cfg.Virtax, cluster: cfg.Cluster, transport: cfg.Transport, log: log,
		now: time.Now, pause: time.Second, makeTimeout: defaultMakeTimeout,
		unused: cfg.Unused, architecture: cfg.Architecture, pods: cfg.Pods, metrics: cfg.Metrics,
		known: map[question]source{}, waits: map[question]*wait{}, used: map[string]time.Time{},
	}
}

// Request names an image as a container does.
type Request struct {
	Reference string
	// Policy is taken as IfNotPresent when empty; the API server always fills it in.
	Policy corev1.PullPolicy
	// Credentials may be nil. PullSecrets makes them from a pod's imagePullSecrets.
	Credentials  authn.Keychain
	Architecture modelpb.Architecture
}

// Ensure gives the ready disk of an image, and makes it when there is none. Disk.Says is what the image
// declares. It waits as long as that takes: give ctx a deadline. When ctx ends, the work goes on for the
// others that wait for the same image, and for the next call.
//
// The registry is asked what a tag means with the pod's own credentials. A digest that has a disk already
// needs no registry, unless the policy is Always, so any pod that knows the digest gets the disk.
func (c *Cache) Ensure(ctx context.Context, r Request) (*modelpb.Disk, error) {
	ref, err := name.ParseReference(r.Reference)
	if err != nil {
		message := fmt.Sprintf("failed to parse the image %q: %v", r.Reference, err)
		return nil, &Error{Reason: ReasonInvalidName, Message: message, cause: err}
	}
	if digest, ok := ref.(name.Digest); ok {
		if _, err := state.ImageName(digest.DigestStr()); err != nil {
			return nil, &Error{Reason: ReasonInvalidName, Message: err.Error(), cause: err}
		}
	}
	auths, err := credentials(ctx, r.Credentials, ref.Context())
	if err != nil {
		return nil, pullError(r.Reference, nil, err)
	}
	q := question{ref.Name(), r.Architecture, fingerprint(auths)}

	if r.Policy == corev1.PullNever {
		return c.present(ctx, r, ref, q, auths)
	}
	if err := c.held(q, r.Reference); err != nil {
		return nil, err
	}
	disk, err := c.ensure(ctx, r, ref, q, auths)
	c.settle(q, err)
	return disk, err
}

func (c *Cache) ensure(
	ctx context.Context, r Request, ref name.Reference, q question, auths []authn.AuthConfig,
) (*modelpb.Disk, error) {
	from, err := c.resolve(ctx, ref, q, r.Policy, auths)
	if err != nil {
		return nil, err
	}
	key := fmt.Sprint("disk ", from.digest, r.Architecture)
	disk, err := share(ctx, c, key, c.makeTimeout, func(ctx context.Context) (*modelpb.Disk, error) {
		return c.disk(ctx, from, r.Architecture)
	})
	if err != nil {
		return nil, err
	}
	return proto.CloneOf(disk), nil // the others have the same one
}

// present is Ensure for the policy Never. The registry may be asked which digest a tag means, and nothing is
// fetched.
func (c *Cache) present(
	ctx context.Context, r Request, ref name.Reference, q question, auths []authn.AuthConfig,
) (*modelpb.Disk, error) {
	from, err := c.resolve(ctx, ref, q, r.Policy, auths)
	if _, refused := errors.AsType[*Error](err); err != nil && !refused {
		return nil, err
	}
	if err == nil {
		disks, err := c.find(ctx, from.digest, r.Architecture)
		if err != nil {
			return nil, err
		}
		if usable, _ := sortOut(disks); len(usable) > 0 {
			return c.virtax.DiskReady(ctx, usable[0].GetId())
		}
	}
	return nil, &Error{
		Reason:  ReasonNeverPull,
		Message: fmt.Sprintf("Container image %q is not present with pull policy of Never", r.Reference),
	}
}

// disk finds or makes the disk of a manifest, and waits until it is ready.
func (c *Cache) disk(ctx context.Context, from source, architecture modelpb.Architecture) (*modelpb.Disk, error) {
	disks, err := c.find(ctx, from.digest, architecture)
	if err != nil {
		return nil, err
	}
	usable, failed := sortOut(disks)
	for _, d := range failed { // left by a controller that stopped before it removed them
		c.remove(ctx, d)
	}
	if len(usable) == 0 {
		made, err := c.create(ctx, from, architecture)
		if err != nil {
			return nil, err
		}
		usable = append(usable, made)
	}
	ready, err := c.virtax.DiskReady(ctx, usable[0].GetId())
	if client.Is(err, client.CodeNeverReady) {
		c.remove(ctx, usable[0])
		return nil, pullError(from.repository+"@"+from.digest, []authn.AuthConfig{from.auth}, err)
	}
	if err != nil {
		return nil, fmt.Errorf("wait for the disk of %s@%s: %w", from.repository, from.digest, err)
	}
	c.touch(ready)                 // to be made can have taken long
	for _, d := range usable[1:] { // two controllers made one each; everybody uses the oldest
		c.remove(ctx, d)
	}
	return ready, nil
}

func (c *Cache) labels(digest string) state.Labels {
	return state.ForCluster(c.cluster, state.RoleImage).With(state.LabelImageDigest, digest)
}

// look lists the disks of a manifest, the oldest first. The nodes of both architectures can ask for one
// manifest when its tag is no index, so the architecture has to match too.
func (c *Cache) look(ctx context.Context, digest string, architecture modelpb.Architecture) ([]*modelpb.Disk, error) {
	name, err := state.ImageName(digest)
	if err != nil {
		return nil, err
	}
	answer, err := c.virtax.Disk.List(ctx, &diskpb.ListRequest{
		Matching: &modelpb.Matching{Name: &name, Labels: c.labels(digest)},
	})
	if err != nil {
		return nil, fmt.Errorf("look for the disk of image %s: %w", digest, err)
	}
	disks := slices.DeleteFunc(answer.GetDisks(), func(d *modelpb.Disk) bool {
		return d.GetArchitecture() != architecture
	})
	slices.SortFunc(disks, func(a, b *modelpb.Disk) int {
		return cmp.Or(a.GetMade().AsTime().Compare(b.GetMade().AsTime()), strings.Compare(a.GetId(), b.GetId()))
	})
	return disks, nil
}

func sortOut(disks []*modelpb.Disk) (usable, failed []*modelpb.Disk) {
	for _, d := range disks {
		if d.Failed != nil {
			failed = append(failed, d)
		} else {
			usable = append(usable, d)
		}
	}
	return usable, failed
}

// create asks for the disk once. When it cannot be told whether that was done, it looks for the disk, and
// leaves another try to the next call, which begins with a look too.
func (c *Cache) create(ctx context.Context, from source, architecture modelpb.Architecture) (*modelpb.Disk, error) {
	name, err := state.ImageName(from.digest)
	if err != nil {
		return nil, err
	}
	image := from.repository + "@" + from.digest
	// A name can be longer than a label. The label is for people; the digest is what is looked for.
	labels := c.labels(from.digest).With(state.LabelImage, from.repository[:min(len(from.repository), 255)])
	if err := labels.Validate(); err != nil {
		return nil, err
	}
	request := &diskpb.FromImageRequest{
		Image:        image,
		Architecture: &architecture,
		Described:    &modelpb.Described{Name: &name, Labels: &modelpb.Labels{Labels: labels}},
	}
	if from.auth != (authn.AuthConfig{}) {
		if from.auth.Password == "" {
			return nil, pullError(image, nil, errors.New("virtax signs in to a registry with a username and a password, "+
				"and the credentials have no password"))
		}
		request.Credentials = &diskpb.Credentials{
			Username: from.auth.Username,
			Password: &diskpb.Credentials_Text{Text: from.auth.Password},
		}
	}
	made, err := c.virtax.Disk.FromImage(ctx, request)
	if err == nil {
		c.log.Info("image disk asked for", "image", image, "disk", made.GetId())
		return made, nil
	}
	if client.IsClass(err, client.Invalid) {
		return nil, pullError(image, []authn.AuthConfig{from.auth}, err)
	}
	if client.MayHaveHappened(err) {
		for range 3 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(c.pause):
			}
			if disks, err := c.look(ctx, from.digest, architecture); err == nil && len(disks) > 0 {
				return disks[0], nil
			}
		}
	}
	return nil, fmt.Errorf("make the disk of image %s: %w", image, scrub([]authn.AuthConfig{from.auth}, err))
}

// remove takes a disk away when it is an image disk of this cluster that nothing uses. A disk that stays
// does no harm, so a failure is only told.
func (c *Cache) remove(ctx context.Context, d *modelpb.Disk) {
	unused := true
	answer, err := c.virtax.Disk.List(ctx, &diskpb.ListRequest{
		Unused: &unused, Matching: &modelpb.Matching{Labels: state.ForCluster(c.cluster, state.RoleImage)},
	})
	if err == nil {
		same := func(other *modelpb.Disk) bool { return other.GetId() == d.GetId() }
		if !slices.ContainsFunc(answer.GetDisks(), same) {
			c.log.Warn("an image disk is left alone: it is in use, or not of this cluster", "disk", d.GetId())
			return
		}
		_, err = c.virtax.Disk.Remove(ctx, &diskpb.RemoveRequest{Disk: d.GetId()})
	}
	if err != nil {
		c.log.Warn("an image disk could not be removed", "disk", d.GetId(), "error", err)
	}
}

// held is the error of a question whose next try is not due.
func (c *Cache) held(q question, reference string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if w := c.waits[q]; w != nil && c.now().Before(w.until) {
		return &Error{Reason: ReasonBackOff, Message: fmt.Sprintf("Back-off pulling image %q: %s", reference, w.last)}
	}
	return nil
}

// settle keeps count of the failures of a question. Only an image that cannot be had counts.
func (c *Cache) settle(q question, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err == nil {
		delete(c.waits, q)
		return
	}
	failure, ok := errors.AsType[*Error](err)
	if !ok {
		return
	}
	now := c.now()
	for q, w := range c.waits {
		if now.Sub(w.until) > 2*mostBackOff { // as the kubelet, it starts over after a long quiet time
			delete(c.waits, q)
		}
	}
	w := c.waits[q]
	if w == nil {
		w = &wait{delay: firstBackOff / 2}
		c.waits[q] = w
	}
	if now.Before(w.until) {
		return // the same failure, seen by another that waited for it
	}
	w.delay = min(2*w.delay, mostBackOff)
	w.until, w.last = now.Add(w.delay), failure.Error()
}

// share does work once for all who ask for it at the same time. The work does not end with the context of
// the one that began it.
func share[T any](
	ctx context.Context, c *Cache, key string, limit time.Duration, do func(context.Context) (T, error),
) (T, error) {
	done := c.flights.DoChan(key, func() (any, error) {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), limit)
		defer cancel()
		return do(ctx)
	})
	var none T
	select {
	case <-ctx.Done():
		return none, ctx.Err()
	case result := <-done:
		if result.Err != nil {
			return none, result.Err
		}
		return result.Val.(T), nil
	}
}

func pullError(image string, auths []authn.AuthConfig, err error) *Error {
	err = scrub(auths, err)
	return &Error{Reason: ReasonPull, Message: fmt.Sprintf("failed to pull image %q: %v", image, err), cause: err}
}

// scrub takes passwords out of an error. Neither registries nor the cluster should repeat one, and this is
// for the one that does.
func scrub(auths []authn.AuthConfig, err error) error {
	text := err.Error()
	for _, auth := range auths {
		for _, secret := range []string{auth.Password, auth.Auth, auth.IdentityToken, auth.RegistryToken} {
			if secret != "" {
				text = strings.ReplaceAll(text, secret, "***")
			}
		}
	}
	if text == err.Error() {
		return err
	}
	return errors.New(text)
}
