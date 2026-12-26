// Ported in part from virtax v0.1.18, sdk/typescript/src/testing/control.ts.
// Copyright the virtax authors, licensed under the Apache License, Version 2.0; see
// ../../proto/LICENSE-Apache-2.0.txt. Changed: rewritten in Go. Beyond the original, a disk is ready
// only after the answer that made it, and a disk that a point holds is not removed.

package fakecontrol

import (
	"context"
	"path"
	"strings"

	"google.golang.org/protobuf/proto"

	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	clusterapi "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/cluster"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

type diskServer struct {
	diskpb.UnimplementedDiskServer
	*Control
}

// image is what a test said of an image. why is set for one that cannot be fetched.
type image struct {
	says *modelpb.ImageSays
	why  string
}

func (c *Control) disk(id string) (*modelpb.Disk, error) {
	if d, ok := c.disks.get(id); ok {
		return d, nil
	}
	return nil, noSuchDisk(id)
}

// newDisk adds a disk, and answers it as it is before the work is done: a disk is made in the
// background, after the answer. The work itself takes no time here, so what is asked next finds it done.
func (c *Control) newDisk(d *modelpb.Disk, from description, ready bool) *modelpb.Disk {
	d.Id, d.Made, d.Ready = c.id("dsk"), now(), ready
	d.Name, d.Labels, d.Tags = from.name, from.labels, from.tags
	c.disks.put(d.Id, d)
	c.happen(&clusterapi.Event{What: &clusterapi.Event_DiskCreated{DiskCreated: &clusterapi.DiskCreated{Disk: d.Id}}})
	answer := proto.CloneOf(d)
	answer.Failed = nil
	if d.Failed == nil {
		d.Ready = true
		c.happen(&clusterapi.Event{What: &clusterapi.Event_DiskReady{DiskReady: &clusterapi.DiskReady{Disk: d.Id}}})
	}
	return answer
}

func (s diskServer) Create(_ context.Context, r *diskpb.CreateRequest) (*modelpb.Disk, error) {
	from, err := describe(r.GetDescribed())
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.newDisk(&modelpb.Disk{Size: r.GetSize()}, from, false), nil
}

func (s diskServer) FromImage(_ context.Context, r *diskpb.FromImageRequest) (*modelpb.Disk, error) {
	from, err := describe(r.GetDescribed())
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if r.Credential != nil { // the fake serves no RegistryCredential, so there is none
		return nil, failure(client.Missing, "no such registry credential", &modelpb.NoSuchCredential{Credential: r.GetCredential()})
	}
	if ref := r.GetCredentials().GetSecret(); ref != nil {
		if err := s.secretThere(ref); err != nil {
			return nil, err
		}
	}
	reference := r.GetImage()
	d := &modelpb.Disk{Size: 10 * gib, Architecture: r.GetArchitecture().Enum()}
	switch known, ok := s.images[reference]; {
	case known.why != "":
		d.Failed = proto.String(known.why)
	case ok:
		d.Says = proto.CloneOf(known.says)
	default:
		name, _, _ := strings.Cut(path.Base(reference), "@")
		name, _, _ = strings.Cut(name, ":")
		d.Says = &modelpb.ImageSays{
			Command: []string{"/usr/bin/" + name},
			Env:     map[string]string{"PATH": "/usr/local/bin:/usr/bin:/bin"},
			Workdir: proto.String("/"),
		}
	}
	if d.Says != nil {
		d.Says.Image = reference
	}
	return s.newDisk(d, from, false), nil
}

func (s diskServer) FromUrl(_ context.Context, r *diskpb.FromUrlRequest) (*modelpb.Disk, error) {
	from, err := describe(r.GetDescribed())
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.newDisk(&modelpb.Disk{Size: 40 * gib}, from, false), nil
}

func (s diskServer) Copy(_ context.Context, r *diskpb.CopyRequest) (*modelpb.Disk, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	source, err := s.disk(r.GetDisk())
	if err != nil {
		return nil, err
	}
	if source.Failed != nil {
		return nil, neverReady(source.Id, source.GetFailed())
	}
	if !source.GetReady() {
		return nil, diskNotReady(source.Id)
	}
	from, err := inherit(r.GetDescribed(), source)
	if err != nil {
		return nil, err
	}
	// Ready at once for a disk that no worker has, and else once what was written is in the pool.
	user := s.userOf(source.Id, nil)
	made := &modelpb.Disk{Size: source.Size, Says: proto.CloneOf(source.Says), Architecture: source.Architecture}
	return s.newDisk(made, from, user == nil || user.On == nil), nil
}

// on makes a change to a disk, and answers the disk after it.
func (s diskServer) on(id string, do func(*modelpb.Disk) error) (*modelpb.Disk, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	d, err := s.disk(id)
	if err != nil {
		return nil, err
	}
	if err := do(d); err != nil {
		return nil, err
	}
	return proto.CloneOf(d), nil
}

func (s diskServer) Grow(_ context.Context, r *diskpb.GrowRequest) (*modelpb.Disk, error) {
	return s.on(r.GetDisk(), func(d *modelpb.Disk) error {
		switch {
		case d.GetFrozen():
			return diskFrozen(d.Id)
		case r.GetSize() < d.GetSize():
			return failure(client.Invalid, "a disk can be made larger, never smaller", &modelpb.NotSmaller{Size: r.GetSize()})
		}
		d.Size = r.GetSize()
		return nil
	})
}

func (s diskServer) Get(_ context.Context, r *diskpb.GetRequest) (*modelpb.Disk, error) {
	return s.on(r.GetDisk(), func(*modelpb.Disk) error { return nil })
}

func (s diskServer) List(_ context.Context, r *diskpb.ListRequest) (*diskpb.ListAnswer, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	answer := &diskpb.ListAnswer{}
	for _, d := range s.disks.all() {
		if !matches(d, r.GetMatching()) || (r.Frozen != nil && d.GetFrozen() != r.GetFrozen()) || (r.GetUnused() && s.userOf(d.Id, nil) != nil) {
			continue
		}
		answer.Disks = append(answer.Disks, proto.CloneOf(d))
	}
	return answer, nil
}

func (s diskServer) Update(_ context.Context, r *diskpb.UpdateRequest) (*modelpb.Disk, error) {
	return s.on(r.GetDisk(), func(d *modelpb.Disk) error {
		return redescribe(r.GetDescribed(), &d.Name, &d.Labels, &d.Tags)
	})
}

func (s diskServer) Ready(ctx context.Context, r *diskpb.ReadyRequest) (*modelpb.Disk, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var d *modelpb.Disk
	var err error
	if gaveUp := s.until(ctx, func() bool {
		d, err = s.disk(r.GetDisk())
		return err != nil || d.GetReady() || d.Failed != nil
	}); gaveUp != nil {
		return nil, gaveUp
	}
	if err != nil {
		return nil, err
	}
	return proto.CloneOf(d), nil
}

func (s diskServer) Remove(_ context.Context, r *diskpb.RemoveRequest) (*diskpb.RemoveAnswer, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	d, err := s.disk(r.GetDisk())
	if err != nil {
		return nil, err
	}
	if user := s.userOf(d.Id, nil); user != nil {
		return nil, diskInUse(d.Id, user.Id)
	}
	// A new machine gets such a disk here. virtax documents only from 0.1.22 that it does not, so this is the worse case.
	if worker := s.held[d.Id]; worker != "" {
		return nil, failure(client.Conflict, "a worker has not let the disk go yet", &modelpb.DiskNotLetGo{Disk: d.Id, Worker: worker})
	}
	// A point holds its frozen disks. That it does not hold the disks it was captured from is unverified. The
	// TypeScript fake removes a frozen disk; the docs say that one a point holds stays.
	for _, p := range s.points.all() {
		for _, held := range p.Disks {
			if held.GetDisk() == d.Id {
				return nil, failure(client.Conflict, "a point still has the disk", &modelpb.DiskHeld{Disk: d.Id, Point: p.Id})
			}
		}
	}
	s.disks.remove(d.Id)
	s.happen(&clusterapi.Event{What: &clusterapi.Event_DiskRemoved{DiskRemoved: &clusterapi.DiskRemoved{Disk: d.Id}}})
	return &diskpb.RemoveAnswer{Removed: d.Id}, nil
}

func (s diskServer) Pin(_ context.Context, r *diskpb.PinRequest) (*modelpb.Disk, error) {
	return s.on(r.GetDisk(), func(d *modelpb.Disk) (err error) {
		if !d.GetReady() {
			return diskNotReady(d.Id)
		}
		d.Pinned, err = s.pinned(r.GetOn())
		return err
	})
}

func (s diskServer) Unpin(_ context.Context, r *diskpb.UnpinRequest) (*modelpb.Disk, error) {
	return s.on(r.GetDisk(), func(d *modelpb.Disk) error {
		d.Pinned = nil
		return nil
	})
}
