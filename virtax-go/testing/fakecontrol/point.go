// Ported in part from virtax v0.1.18, sdk/typescript/src/testing/control.ts.
// Copyright the virtax authors, licensed under the Apache License, Version 2.0; see
// ../../proto/LICENSE-Apache-2.0.txt. Changed: rewritten in Go. Beyond the original, a point fails when
// its machine stops too early.

package fakecontrol

import (
	"context"

	"google.golang.org/protobuf/proto"

	clusterapi "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/cluster"
	pointpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/point"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

type pointServer struct {
	pointpb.UnimplementedPointServer
	*Control
}

type point struct {
	*modelpb.Point
	// inside is not in the answers, as in the TypeScript fake, although the message has a field for it.
	// Unverified until S3.
	inside   *modelpb.Inside
	on       string          // the worker it was captured on
	captured bool            // memory is taken
	memory   map[string]held // of each guest service, by its name
}

// held is what a guest service had at a capture. The configuration is the one it was last given, which
// is not always what the machine's services say by then.
type held struct {
	config string
	memory any
}

func (c *Control) point(id string) (*point, error) {
	if p, ok := c.points.get(id); ok {
		return p, nil
	}
	return nil, noSuchPoint(id)
}

func (c *Control) pointReady(p *point) {
	if p.Ready {
		return
	}
	p.Ready = true
	for _, frozen := range p.Disks {
		if d, ok := c.disks.get(frozen.GetDisk()); ok {
			d.Ready = true
		}
	}
	c.happen(&clusterapi.Event{What: &clusterapi.Event_PointReady{PointReady: &clusterapi.PointReady{Point: p.Id, Of: p.Of}}})
}

// failPoints fails the points of a machine that are not whole in the pool yet. The docs do not give the
// words of why.
func (c *Control) failPoints(m *machine, why string) {
	for _, p := range c.points.all() {
		if p.Of != m.Id || p.Ready || p.Failed != nil {
			continue
		}
		p.Failed = proto.String(why)
		for _, frozen := range p.Disks {
			if d, ok := c.disks.get(frozen.GetDisk()); ok {
				d.Failed = proto.String(why)
			}
		}
		c.happen(&clusterapi.Event{What: &clusterapi.Event_PointFailed{PointFailed: &clusterapi.PointFailed{Point: p.Id, Of: p.Of, Why: why}}})
	}
}

// on makes a change to a point, and answers the point after it.
func (s pointServer) on(id string, do func(*point) error) (*modelpb.Point, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, err := s.point(id)
	if err != nil {
		return nil, err
	}
	if err := do(p); err != nil {
		return nil, err
	}
	return proto.CloneOf(p.Point), nil
}

func (s pointServer) Get(_ context.Context, r *pointpb.GetRequest) (*modelpb.Point, error) {
	return s.on(r.GetPoint(), func(*point) error { return nil })
}

func (s pointServer) List(_ context.Context, r *pointpb.ListRequest) (*pointpb.ListAnswer, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	answer := &pointpb.ListAnswer{}
	for _, p := range s.points.all() {
		if matches(p, r.GetMatching()) && (r.Of == nil || p.Of == r.GetOf()) {
			answer.Points = append(answer.Points, proto.CloneOf(p.Point))
		}
	}
	return answer, nil
}

func (s pointServer) Update(_ context.Context, r *pointpb.UpdateRequest) (*modelpb.Point, error) {
	return s.on(r.GetPoint(), func(p *point) error {
		return redescribe(r.GetDescribed(), &p.Name, &p.Labels, &p.Tags)
	})
}

func (s pointServer) Ready(ctx context.Context, r *pointpb.ReadyRequest) (*modelpb.Point, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var p *point
	var err error
	if gaveUp := s.until(ctx, func() bool {
		p, err = s.point(r.GetPoint())
		return err != nil || p.Ready || p.Failed != nil
	}); gaveUp != nil {
		return nil, gaveUp
	}
	if err != nil {
		return nil, err
	}
	return proto.CloneOf(p.Point), nil
}

// Remove takes the frozen disks along.
func (s pointServer) Remove(_ context.Context, r *pointpb.RemoveRequest) (*pointpb.RemoveAnswer, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, err := s.point(r.GetPoint())
	if err != nil {
		return nil, err
	}
	for _, frozen := range p.Disks {
		s.disks.remove(frozen.GetDisk())
	}
	s.points.remove(p.Id)
	s.happen(&clusterapi.Event{What: &clusterapi.Event_PointRemoved{PointRemoved: &clusterapi.PointRemoved{Point: p.Id, Of: p.Of}}})
	return &pointpb.RemoveAnswer{Removed: p.Id}, nil
}

func (s pointServer) Pin(_ context.Context, r *pointpb.PinRequest) (*modelpb.Point, error) {
	return s.on(r.GetPoint(), func(p *point) (err error) {
		if !p.Ready {
			return pointNotReady(p.Id)
		}
		p.Pinned, err = s.pinned(r.GetOn())
		return err
	})
}

func (s pointServer) Unpin(_ context.Context, r *pointpb.UnpinRequest) (*modelpb.Point, error) {
	return s.on(r.GetPoint(), func(p *point) error {
		p.Pinned = nil
		return nil
	})
}
