package node

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
)

// The longest that a vxlet waits after a Lease was renewed last, or given up. It looks every 2 to 4.4 s.
const (
	lookMost     = 4400 * time.Millisecond
	takeoverMost = leaseTime + 2*lookMost
)

// rival is one vxlet of a node, with its own way to the shared API.
type rival struct {
	name  string
	api   *fake.Clientset
	cut   atomic.Bool // none of its calls gets there
	mute  atomic.Bool // its calls get there, and the answers do not come back
	stop  context.CancelFunc
	ended chan error

	mu         sync.Mutex
	begin, end time.Time // of its run
	lost       error
	renewals   int
}

func (r *rival) began() time.Time { r.mu.Lock(); defer r.mu.Unlock(); return r.begin }
func (r *rival) over() time.Time  { r.mu.Lock(); defer r.mu.Unlock(); return r.end }

func start(t *testing.T, shared *fake.Clientset, name string) *rival {
	r := &rival{name: name, api: fake.NewClientset(), ended: make(chan error, 1)}
	r.api.PrependReactor("*", "*", func(action clienttesting.Action) (bool, runtime.Object, error) {
		if r.cut.Load() {
			return true, nil, errors.New("no route to host")
		}
		answer, err := shared.Invokes(action, &coordinationv1.Lease{})
		if r.mute.Load() {
			return true, nil, errors.New("the connection was lost")
		}
		return true, answer, err
	})
	ctx, cancel := context.WithCancel(t.Context())
	r.stop = cancel
	go func() {
		r.ended <- Lead(ctx, LeaderConfig{
			Client: r.api, NodeName: "virtax-amd64", Namespace: "vxlet-system", Identity: name,
			Renewed: func(time.Time) { r.mu.Lock(); r.renewals++; r.mu.Unlock() },
			Lost:    func(why error) { r.mu.Lock(); r.lost = why; r.mu.Unlock() },
		}, func(ctx context.Context) error {
			r.mu.Lock()
			r.begin = time.Now()
			r.mu.Unlock()
			<-ctx.Done()
			r.mu.Lock()
			r.end = time.Now()
			r.mu.Unlock()
			return ctx.Err()
		})
	}()
	return r
}

func held(t *testing.T, api *fake.Clientset) *coordinationv1.Lease {
	t.Helper()
	lease, err := api.CoordinationV1().Leases("vxlet-system").Get(t.Context(), "vxlet-virtax-amd64", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return lease
}

// Whatever takes the Lease from its holder, that one has ended before the other begins, and the other does so in time.
func TestLead(t *testing.T) {
	for _, c := range []struct {
		name string
		do   func(t *testing.T, shared *fake.Clientset, leader *rival)
		lost bool          // the leader has to notice, and not the one who stops it
		most time.Duration // until the other begins
		gap  time.Duration // between the end of the one and the start of the other, at the least
	}{
		{"it is stopped", func(_ *testing.T, _ *fake.Clientset, leader *rival) { leader.stop() }, false, lookMost, 0},
		{"it does not reach the API", func(_ *testing.T, _ *fake.Clientset, leader *rival) { leader.cut.Store(true) }, true, takeoverMost, leaseTime - stopTime},
		{"it hears no answers", func(_ *testing.T, _ *fake.Clientset, leader *rival) { leader.mute.Store(true) }, true, stopTime + takeoverMost, leaseTime - stopTime},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				shared := fake.NewClientset()
				one := start(t, shared, "one")
				time.Sleep(time.Second)
				other := start(t, shared, "other")
				time.Sleep(time.Minute)
				if one.began().IsZero() || !one.over().IsZero() || !other.began().IsZero() {
					t.Fatalf("after a minute: one from %v to %v, the other from %v", one.began(), one.over(), other.began())
				}
				if one.renewals < 25 || other.renewals != 0 {
					t.Errorf("renewals: %d and %d", one.renewals, other.renewals)
				}
				did := time.Now()
				c.do(t, shared, one)
				time.Sleep(c.most + time.Millisecond)
				if other.began().IsZero() || one.over().IsZero() {
					t.Fatalf("after %v: one ended at %v, the other began at %v", c.most, one.over(), other.began())
				}
				if gap := other.began().Sub(one.over()); gap < c.gap {
					t.Errorf("the other began %v after the end of the one, want %v at the least", gap, c.gap)
				}
				if (one.lost != nil) != c.lost {
					t.Errorf("lost: %v", one.lost)
				}
				if took := one.over().Sub(did); took > stopTime {
					t.Errorf("it went on for %v", took)
				}
				if err := <-one.ended; errors.Is(err, errLeaseLost) != c.lost {
					t.Errorf("Lead gives %v", err)
				}
				other.stop()
				synctest.Wait()
				if lease := held(t, shared); lease.Spec.HolderIdentity != nil && *lease.Spec.HolderIdentity != "" {
					t.Errorf("the Lease is still held by %s", *lease.Spec.HolderIdentity)
				}
			})
		})
	}
}

// A holder that was not there for a while, as when its server was frozen, stops as soon as it sees that it is none.
// client-go alone would go on for ten seconds.
func TestLeadSeesAnother(t *testing.T) {
	for name, change := range map[string]func(*testing.T, *fake.Clientset){
		"another holds it": func(t *testing.T, shared *fake.Clientset) {
			lease, now, who := held(t, shared), metav1.NowMicro(), "another"
			lease.Spec.HolderIdentity, lease.Spec.RenewTime = &who, &now
			if _, err := shared.CoordinationV1().Leases(lease.Namespace).Update(t.Context(), lease, metav1.UpdateOptions{}); err != nil {
				t.Error(err)
			}
		},
		"it was deleted": func(t *testing.T, shared *fake.Clientset) {
			if err := shared.CoordinationV1().Leases("vxlet-system").Delete(t.Context(), "vxlet-virtax-amd64", metav1.DeleteOptions{}); err != nil {
				t.Error(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				shared := fake.NewClientset()
				// The fake API takes every write. The real one refuses that of a holder who has not seen the last one.
				var refuse atomic.Bool
				shared.PrependReactor("update", "leases", func(clienttesting.Action) (bool, runtime.Object, error) {
					return refuse.Load(), nil, errors.New("the object has been modified")
				})
				one := start(t, shared, "one")
				time.Sleep(5 * time.Second)
				change(t, shared)
				refuse.Store(true)
				did := time.Now()
				time.Sleep(renewEvery + time.Millisecond)
				if one.over().IsZero() || one.lost == nil {
					t.Fatalf("it still runs after %v", time.Since(did))
				}
				<-one.ended
			})
		})
	}
}

// Who stands by and is stopped leaves the Lease alone.
func TestLeadStopsStandingBy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		shared := fake.NewClientset()
		one := start(t, shared, "one")
		time.Sleep(time.Second)
		other := start(t, shared, "other")
		time.Sleep(10 * time.Second)
		other.stop()
		if err := <-other.ended; !errors.Is(err, context.Canceled) {
			t.Errorf("Lead gives %v", err)
		}
		if who := *held(t, shared).Spec.HolderIdentity; who != "one" || !one.over().IsZero() || !other.began().IsZero() {
			t.Errorf("%s holds the Lease; one ended at %v, the other began at %v", who, one.over(), other.began())
		}
		for _, action := range other.api.Actions() {
			if action.GetVerb() != "get" {
				t.Errorf("it stood by, and did %s %s", action.GetVerb(), action.GetResource().Resource)
			}
		}
		one.stop()
		<-one.ended
	})
}

func TestIdentity(t *testing.T) {
	if one, next := Identity(), Identity(); one == next {
		t.Errorf("two processes of one host are both %s", one)
	}
}
