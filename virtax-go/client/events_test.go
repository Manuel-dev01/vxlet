package client

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"

	clusterapi "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/cluster"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// run is one opening of the events stream: what it sends, and how it ends.
type run struct {
	at  []uint64
	end error
	cut bool // break the connection instead of ending the stream
}

func TestFollow(t *testing.T) {
	refused := detailed(t, codes.InvalidArgument, "", &modelpb.OverLimit{})
	unproven := detailed(t, codes.PermissionDenied, "", &modelpb.NoSuchMachine{})
	for _, test := range []struct {
		name   string
		runs   []run    // the last one stays open
		after  []string // the cursor each opening asked with
		heard  []string // what the handler heard; "broke" is left out
		breaks int
	}{
		{
			name:  "one stream",
			runs:  []run{{at: []uint64{1, 2}}},
			after: []string{"none"},
			heard: []string{"resync", "1", "2"},
		},
		{
			name:   "the control node stops",
			runs:   []run{{at: []uint64{5, 6}}, {at: []uint64{7}}},
			after:  []string{"none", "6"},
			heard:  []string{"resync", "5", "6", "resync", "7"},
			breaks: 1,
		},
		{
			name:   "the connection is lost",
			runs:   []run{{at: []uint64{5}, cut: true}, {at: []uint64{6}}},
			after:  []string{"none", "5"},
			heard:  []string{"resync", "5", "resync", "6"},
			breaks: 1,
		},
		{
			name:   "it breaks before any event",
			runs:   []run{{}, {at: []uint64{9}}},
			after:  []string{"none", "none"},
			heard:  []string{"resync", "9"},
			breaks: 1,
		},
		{
			name:   "the cursor is refused",
			runs:   []run{{at: []uint64{5}}, {end: refused}, {at: []uint64{40}}},
			after:  []string{"none", "5", "none"},
			heard:  []string{"resync", "5", "resync", "40"},
			breaks: 2,
		},
		{
			name:   "positions start again lower",
			runs:   []run{{at: []uint64{100}}, {at: []uint64{3}}, {at: []uint64{4}}},
			after:  []string{"none", "100", "3"},
			heard:  []string{"resync", "100", "resync", "3", "resync", "4"},
			breaks: 2,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			var w *wire
			var mu sync.Mutex
			var after []string
			w = serve(t, func(s *grpc.Server) {
				clusterapi.RegisterClusterServer(s, &clusters{events: func(r *clusterapi.EventsRequest, stream clusterapi.Cluster_EventsServer) error {
					mu.Lock()
					n := len(after)
					cursor := "none"
					if r.After != nil {
						cursor = fmt.Sprint(r.GetAfter())
					}
					after = append(after, cursor)
					mu.Unlock()
					if n >= len(test.runs) {
						return errors.New("opened too often")
					}
					this := test.runs[n]
					for _, at := range this.at {
						if err := stream.Send(&clusterapi.Event{At: at}); err != nil {
							return err
						}
					}
					if this.cut {
						time.Sleep(20 * time.Millisecond) // until the client has read the events
						w.cut()
					}
					if this.cut || n == len(test.runs)-1 {
						<-stream.Context().Done()
					}
					return this.end
				}})
			})
			// The headers come with the first event or the end, so a long settle shows that Follow does
			// not wait for it when there is a sign.
			c := w.client(t, Config{}, func(times *timing) { times.settle = time.Hour })
			ctx, cancel := context.WithCancel(within(t, 5*time.Second))
			var heard []string
			breaks := 0
			hear := func(what string) {
				heard = append(heard, what)
				if len(heard) == len(test.heard) {
					cancel()
				}
			}
			err := c.Follow(ctx, Handler{
				Resync: func(context.Context) { hear("resync") },
				Event:  func(_ context.Context, e *clusterapi.Event) { hear(fmt.Sprint(e.GetAt())) },
				Broke:  func(error) { breaks++ },
			})
			if !errors.Is(err, context.Canceled) {
				t.Errorf("Follow returned %v", err)
			}
			if !slices.Equal(heard, test.heard) {
				t.Errorf("heard %v, want %v", heard, test.heard)
			}
			mu.Lock()
			defer mu.Unlock()
			if !slices.Equal(after, test.after) {
				t.Errorf("the streams were opened after %v, want %v", after, test.after)
			}
			if breaks != test.breaks {
				t.Errorf("Broke was called %d times, want %d", breaks, test.breaks)
			}
			noFollowers(t)
		})
	}

	t.Run("a key that is not accepted", func(t *testing.T) {
		w := serve(t, func(s *grpc.Server) {
			clusterapi.RegisterClusterServer(s, &clusters{events: func(*clusterapi.EventsRequest, clusterapi.Cluster_EventsServer) error {
				return unproven
			}})
		})
		err := w.client(t, Config{}).Follow(within(t, 5*time.Second), Handler{})
		if !IsClass(err, Forbidden) {
			t.Errorf("Follow returned %v", err)
		}
		noFollowers(t)
	})
}

// A server that keeps its headers back still gets a resync, once the wait for them is over.
func TestFollowResyncsWithoutASign(t *testing.T) {
	w := serve(t, func(s *grpc.Server) {
		clusterapi.RegisterClusterServer(s, &clusters{events: func(_ *clusterapi.EventsRequest, stream clusterapi.Cluster_EventsServer) error {
			<-stream.Context().Done()
			return nil
		}})
	})
	ctx, cancel := context.WithCancel(within(t, 5*time.Second))
	defer cancel()
	resynced := false
	err := w.client(t, Config{}).Follow(ctx, Handler{Resync: func(context.Context) { resynced = true; cancel() }})
	if !resynced || !errors.Is(err, context.Canceled) {
		t.Errorf("resynced: %v, and Follow returned %v", resynced, err)
	}
}
