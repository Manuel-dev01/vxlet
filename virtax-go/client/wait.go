package client

import (
	"context"
	"fmt"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	clusterapi "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/cluster"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	pointpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/point"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// DiskReady waits until a disk is ready. A disk that can never be is the failure "never-ready", with
// the disk beside it. The cluster sets no limit to the wait: give ctx a deadline.
func (c *Client) DiskReady(ctx context.Context, id string) (*modelpb.Disk, error) {
	disk, err := c.Disk.Ready(ctx, &diskpb.ReadyRequest{Disk: id})
	switch {
	case err != nil:
		return nil, FromError(err)
	case disk.Failed != nil:
		return disk, never(CodeNeverReady, "the disk could not be made, and never becomes ready", disk.GetFailed(),
			&modelpb.NeverReady{Disk: id, Why: disk.GetFailed()})
	case !disk.GetReady():
		return disk, notReady(&modelpb.NotReady{What: &modelpb.NotReady_Disk{Disk: id}})
	}
	return disk, nil
}

// PointReady waits until a point is ready. A point that can never be is the failure "point-failed",
// with the point beside it. The cluster sets no limit to the wait: give ctx a deadline.
func (c *Client) PointReady(ctx context.Context, id string) (*modelpb.Point, error) {
	point, err := c.Point.Ready(ctx, &pointpb.ReadyRequest{Point: id})
	switch {
	case err != nil:
		return nil, FromError(err)
	case point.Failed != nil:
		return point, never(CodePointFailed, "the point could not be kept, and never becomes ready", point.GetFailed(),
			&modelpb.PointFailed{Point: id, Why: point.GetFailed()})
	case !point.GetReady():
		return point, notReady(&modelpb.NotReady{What: &modelpb.NotReady_Point{Point: id}})
	}
	return point, nil
}

func never(code, message, why string, detail proto.Message) *Failure {
	if why != "" {
		message += ": " + why
	}
	return &Failure{Class: Conflict, Code: code, Message: message, Detail: detail, GRPC: codes.FailedPrecondition}
}

// notReady is for an answer that is neither ready nor failed, which the API does not promise never
// to give. To take it as ready would be wrong.
func notReady(detail *modelpb.NotReady) *Failure {
	return &Failure{Class: Conflict, Code: "not-ready", Message: "it is still being made", Detail: detail, GRPC: codes.FailedPrecondition}
}

// UntilPhase waits until a machine is in a phase that was asked for before, by Create, Start, Stop,
// Pause, Resume, Hibernate or Wake. It always gives the machine as last seen, also with an error, and
// nil when it was never seen. The cluster sets no limit to the wait: give ctx a deadline.
//
// When the machine is not in the phase and is wanted in another one, the wait is over. The failure is
// "called-off" when the cluster gave up on the start or the hibernation, and "overtaken" otherwise.
// Its Detail is the machine's *clusterpb.LastCalledOff whenever the machine has one. That is the last
// thing that was ever called off, so with "overtaken" it may be an old story.
//
// It is therefore not a way to wait for a running machine's command to end by itself: that machine is
// wanted running until the moment it stops. Use Follow for that.
func (c *Client) UntilPhase(ctx context.Context, machine string, phase modelpb.Phase) (*clusterpb.Placed, error) {
	watching, stop := context.WithCancel(ctx)
	wake := make(chan struct{}, 1)
	look := func() {
		select {
		case wake <- struct{}{}:
		default: // a look is due already
		}
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer look() // when it cannot be followed, Get says why
		// The stream is opened before the first look, so nothing falls between the two. The second
		// look, in Resync, is for a server that had not begun to watch at the first.
		_ = c.follow(watching, &clusterapi.EventsRequest{Machine: &machine}, Handler{
			Resync: func(context.Context) { look() },
			Event:  func(context.Context, *clusterapi.Event) { look() },
		}, look)
	}()
	defer func() {
		stop()
		<-done
	}()

	// The stream may break, and nothing says when the server began to watch, so also look now and
	// then without an event.
	poll := time.NewTicker(c.timing.poll)
	defer poll.Stop()
	var last *clusterpb.Placed
	var trouble error
	for {
		select {
		case <-ctx.Done():
			return last, gaveUp(ctx.Err(), last, phase, trouble)
		case <-wake:
		case <-poll.C:
		}
		placed, err := c.Machine.Get(ctx, &machinepb.GetRequest{Machine: machine})
		if err != nil {
			err = FromError(err)
			if ctx.Err() == nil && (hopeless(err) || !IsClass(err, Unavailable)) {
				return last, err
			}
			trouble = err // the control node may be back at the next look
			continue
		}
		last, trouble = placed, nil
		if placed.GetPhase() == phase {
			return placed, nil
		}
		if placed.GetWanted() != phase {
			return placed, turned(placed, phase)
		}
	}
}

// turned is the failure of a machine that is wanted in another phase than the one waited for.
func turned(placed *clusterpb.Placed, phase modelpb.Phase) *Failure {
	f := &Failure{Class: Conflict, Code: CodeOvertaken, GRPC: codes.Aborted}
	f.Message = fmt.Sprintf("the machine is %s and is now wanted %s, not %s",
		phaseName(placed.GetPhase()), phaseName(placed.GetWanted()), phaseName(phase))
	off := placed.GetCalledOff()
	if off == nil {
		return f
	}
	f.Detail = off
	switch {
	case off.GetDoing() == clusterpb.Doing_DOING_START && phase == modelpb.Phase_PHASE_RUNNING:
		f.Code, f.Message = CodeCalledOff, "the start was called off: "+off.GetWhy()
	case off.GetDoing() == clusterpb.Doing_DOING_HIBERNATION && phase == modelpb.Phase_PHASE_HIBERNATED:
		f.Code, f.Message = CodeCalledOff, "the hibernation was called off: "+off.GetWhy()
	}
	return f
}

// gaveUp is the failure when the context ended the wait. It says what the wait hung on.
func gaveUp(cause error, last *clusterpb.Placed, phase modelpb.Phase, trouble error) error {
	f := &Failure{Class: Unavailable, Code: CodeTimedOut, GRPC: codes.DeadlineExceeded, cause: cause}
	if cause == context.Canceled {
		f.Code, f.GRPC = CodeCancelled, codes.Canceled
	}
	f.Message = "the wait for the machine to be " + phaseName(phase) + " was ended"
	if last != nil {
		f.Message += ": it is " + phaseName(last.GetPhase())
		if last.GetWaiting() != "" {
			f.Message += ", waiting: " + last.GetWaiting()
		}
	}
	if trouble != nil {
		f.Message += "; the last look at it failed: " + trouble.Error()
	}
	return f
}

func phaseName(phase modelpb.Phase) string {
	return strings.ToLower(strings.TrimPrefix(phase.String(), "PHASE_"))
}
