package images

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/google/go-containerregistry/pkg/name"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"

	"github.com/Manuel-dev01/vxlet/internal/mapping"
	"github.com/Manuel-dev01/vxlet/internal/metrics"
	"github.com/Manuel-dev01/vxlet/internal/state"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	pointpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/point"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

const (
	// cleanEvery is how often it is looked for disks that nobody uses, as the kubelet does.
	cleanEvery = 5 * time.Minute
	// removeTime is how long the removal of a disk may take. Whoever wants an image waits meanwhile.
	removeTime = 30 * time.Second
)

// Run removes the disks of images that nothing has used for Config.Unused, until ctx ends. A disk that was copied
// can go without harm to the copies. So when one is removed that a pod was about to copy, that pod's next try fetches
// the image again, and nothing worse comes of it.
//
// Since when a disk is unused is known only to this Cache. After a restart each counts from the first look at it.
func (c *Cache) Run(ctx context.Context) error {
	if c.unused <= 0 {
		<-ctx.Done()
		return ctx.Err()
	}
	tick := time.NewTicker(min(cleanEvery, c.unused))
	defer tick.Stop()
	for {
		if err := c.clean(ctx); err != nil && ctx.Err() == nil {
			c.log.Warn("the image disks could not all be looked at, and will be again", "error", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
}

// clean looks once at the disks, and removes those that were unused for too long.
func (c *Cache) clean(ctx context.Context) error {
	list, err := c.virtax.Disk.List(ctx, &diskpb.ListRequest{Matching: &modelpb.Matching{Labels: map[string]string{state.LabelCluster: c.cluster}}})
	if err != nil {
		return fmt.Errorf("list the disks: %w", err)
	}
	needed, err := c.needed(ctx, list.GetDisks())
	if err != nil {
		return err
	}
	now := c.now()
	there := map[string]bool{}
	var old []*modelpb.Disk
	c.mu.Lock()
	for _, d := range list.GetDisks() {
		has := d.GetLabels()
		digest := has[state.LabelImageDigest]
		// The node of the other architecture has a Cache of its own, and only that knows what its pods wait for.
		if has[state.LabelCluster] != c.cluster || has[state.LabelRole] != string(state.RoleImage) || digest == "" || d.GetArchitecture() != c.architecture {
			continue
		}
		there[d.GetId()] = true
		last, seen := c.used[d.GetId()]
		switch {
		case !seen, needed[digest], !d.GetReady() && d.Failed == nil: // the last is still being made, for somebody
			c.used[d.GetId()] = now
		case now.Sub(last) >= c.unused:
			old = append(old, d)
		}
	}
	for id := range c.used {
		if !there[id] { // one that was made since the list was is seen for the first time at the next look
			delete(c.used, id)
		}
	}
	c.mu.Unlock()
	for _, d := range old {
		c.removeUnused(ctx, d)
	}
	return nil
}

// removeUnused removes a disk, unless somebody came to use it since it was looked at.
func (c *Cache) removeUnused(ctx context.Context, d *modelpb.Disk) {
	if !c.removing.TryLock() { // somebody looks for an image, and it can wait for the next time
		return
	}
	defer c.removing.Unlock()
	c.mu.Lock()
	last := c.used[d.GetId()]
	c.mu.Unlock()
	if c.now().Sub(last) < c.unused {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, removeTime)
	defer cancel()
	log := c.log.With("disk", d.GetId(), "image", d.GetLabels()[state.LabelImage]+"@"+d.GetLabels()[state.LabelImageDigest])
	_, err := c.virtax.Disk.Remove(ctx, &diskpb.RemoveRequest{Disk: d.GetId()})
	switch {
	case err == nil:
		log.Info("removed an image disk that nothing used", "for", c.now().Sub(last).Round(time.Second))
		c.metrics.Removed(metrics.KindImage)
	case !client.IsClass(err, client.Missing):
		log.Warn("an image disk that nothing uses could not be removed, and it will be tried again", "error", err)
	}
}

// touch notes that somebody uses disks now.
func (c *Cache) touch(disks ...*modelpb.Disk) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, d := range disks {
		c.used[d.GetId()] = c.now()
	}
}

// find is look for somebody who goes on to use what is found, so that it is not removed under them.
func (c *Cache) find(ctx context.Context, digest string, architecture modelpb.Architecture) ([]*modelpb.Disk, error) {
	c.removing.RLock()
	defer c.removing.RUnlock()
	disks, err := c.look(ctx, digest, architecture)
	c.touch(disks...)
	return disks, err
}

// needed are the digests of the images that a pod runs from or waits for, and of those that a new pod is to have
// that starts from the memory of another: also such a pod asks for its image first.
func (c *Cache) needed(ctx context.Context, disks []*modelpb.Disk) (map[string]bool, error) {
	needed := map[string]bool{}
	of := map[string]string{} // by disk
	for _, d := range disks {
		if d.GetLabels()[state.LabelRole] == string(state.RoleImage) {
			continue
		}
		if digest := digestIn(d.GetSays().GetImage()); digest != "" { // a copy says the same as the image's disk
			needed[digest] = true
			of[d.GetId()] = digest
		}
	}

	points, err := c.virtax.Point.List(ctx, &pointpb.ListRequest{Matching: &modelpb.Matching{Labels: map[string]string{state.LabelCluster: c.cluster}}})
	if err != nil {
		return nil, fmt.Errorf("list the points: %w", err)
	}
	for _, point := range points.GetPoints() {
		if point.Failed != nil {
			continue
		}
		digest := digestIn(point.GetLabels()[state.LabelImage])
		for _, disk := range point.GetDisks() {
			if digest != "" {
				break
			}
			if digest = of[disk.GetDisk()]; digest != "" {
				break
			}
			// The frozen disks of a point may have no labels of vxlet's.
			frozen, err := c.virtax.Disk.Get(ctx, &diskpb.GetRequest{Disk: disk.GetDisk()})
			if err != nil && !client.IsClass(err, client.Missing) {
				return nil, fmt.Errorf("look at a disk of the point %s: %w", point.GetId(), err)
			}
			digest = digestIn(frozen.GetSays().GetImage())
		}
		if digest == "" {
			return nil, errors.New("the point " + point.GetId() + " does not say which image it needs, so none is removed")
		}
		needed[digest] = true
	}

	pods, err := c.pods.List(labels.Everything())
	if err != nil {
		return nil, fmt.Errorf("list the pods: %w", err)
	}
	answers := c.answers()
	for _, pod := range pods {
		for _, container := range slices.Concat(pod.Status.InitContainerStatuses, pod.Status.ContainerStatuses, pod.Status.EphemeralContainerStatuses) {
			needed[digestIn(container.ImageID)] = true
		}
		// A pod that waits for something else, such as a volume, has no disk yet and does not say what it is to have.
		all := slices.Concat(pod.Spec.InitContainers, pod.Spec.Containers)
		for _, one := range pod.Spec.EphemeralContainers {
			all = append(all, corev1.Container(one.EphemeralContainerCommon))
		}
		for _, volume := range mapping.ImageVolumes(pod) {
			all = append(all, *volume)
		}
		for _, container := range all {
			needed[digestIn(container.Image)] = true
			for _, digest := range answers[fullName(container)] {
				needed[digest] = true
			}
		}
	}
	delete(needed, "")
	return needed, nil
}

// answers has the digests that references were last found to have.
func (c *Cache) answers() map[string][]string {
	c.mu.Lock()
	defer c.mu.Unlock()
	answers := map[string][]string{}
	for q, from := range c.known {
		if q.architecture == c.architecture {
			answers[q.reference] = append(answers[q.reference], from.digest)
		}
	}
	return answers
}

// fullName is a container's image as a question has it, and empty for one that is no image's name.
func fullName(container corev1.Container) string {
	ref, err := name.ParseReference(container.Image)
	if err != nil {
		return ""
	}
	return ref.Name()
}

// digestIn is the digest at the end of an image's name, if it has one.
func digestIn(image string) string {
	_, digest, _ := strings.Cut(image, "@")
	return digest
}
