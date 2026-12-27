package node

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
)

// How long a Lease is good for, when its holder stops, and how often it is renewed and looked at. They are those of
// Kubernetes' own controllers. A holder is gone 5 seconds before another may begin.
const (
	leaseTime  = 15 * time.Second
	stopTime   = 10 * time.Second
	renewEvery = 2 * time.Second
	// leaseCall ends a call for the Lease that hangs, so that there is time for another.
	leaseCall = 3 * time.Second
)

// LeaderConfig says who wants to lead which node.
type LeaderConfig struct {
	Client kubernetes.Interface // not the one that the controller works with, whose calls can wait for each other
	// NodeName is the node. Its Lease is LeaseName(NodeName) in Namespace.
	NodeName  string
	Namespace string
	// Identity is this process and no other, also not the one before it on the same host: see Identity.
	Identity string
	// Renewed is told of each renewal. It may be nil.
	Renewed func(at time.Time)
	// Lost has to end the process. Another vxlet begins soon after, and nothing here may act any more then.
	Lost func(why error)
	Log  *slog.Logger
}

// LeaseName is the Lease of the vxlet that runs a node.
func LeaseName(nodeName string) string { return "vxlet-" + nodeName }

// Identity is a name for this process: its host, and something that no other process has.
func Identity() string {
	host, _ := os.Hostname()
	return cmp.Or(host, "vxlet") + "_" + utilrand.String(10)
}

var errLeaseLost = errors.New("the Lease is lost")

// Lead waits until this process holds the node's Lease, and then calls run. It gives the Lease up once run is over,
// so that another need not wait until it runs out. Until it holds the Lease it changes nothing, and it makes no
// calls but for the Lease. It returns what run does, or the error of ctx when that ends before.
//
// client-go's elector alone does not do. It counts from when the answer to a renewal came and not from when it was
// asked for, goes on for ten seconds after it has seen that somebody else holds the Lease, and tries to give the Lease
// up before it says that it is lost. So a guard of our own ends the process.
func Lead(ctx context.Context, cfg LeaderConfig, run func(context.Context) error) error {
	if cfg.Log == nil {
		cfg.Log = slog.New(slog.DiscardHandler)
	}
	log := cfg.Log.With("lease", cfg.Namespace+"/"+LeaseName(cfg.NodeName))
	g := &guard{cfg: cfg, lost: make(chan error, 1), LeaseLock: &resourcelock.LeaseLock{
		LeaseMeta: metav1.ObjectMeta{Namespace: cfg.Namespace, Name: LeaseName(cfg.NodeName)},
		Client:    cfg.Client.CoordinationV1(), LockConfig: resourcelock.ResourceLockConfig{Identity: cfg.Identity},
	}}

	// The Lease is held for longer than ctx: until run has returned.
	electing, letGo := context.WithCancel(context.WithoutCancel(ctx))
	defer letGo()
	won, over := make(chan struct{}), make(chan struct{})
	elector, err := leaderelection.NewLeaderElector(leaderelection.LeaderElectionConfig{
		Lock: g, Name: LeaseName(cfg.NodeName), LeaseDuration: leaseTime, RenewDeadline: stopTime, RetryPeriod: renewEvery,
		Callbacks: leaderelection.LeaderCallbacks{
			OnStartedLeading: func(context.Context) { close(won) },
			OnStoppedLeading: func() {},
			OnNewLeader: func(who string) {
				if who != "" && who != cfg.Identity {
					log.Info("another vxlet runs the node, and this one stands by", "leader", who)
				}
			},
		},
	})
	if err != nil {
		return fmt.Errorf("the leader election: %w", err)
	}
	log.Info("waiting for the Lease", "identity", cfg.Identity)
	go func() {
		defer close(over)
		elector.Run(electing)
	}()
	select {
	case <-won:
	case <-ctx.Done():
		letGo()
		<-over
		g.release(log) // it may have come at the same moment
		return ctx.Err()
	}

	log.Info("this vxlet runs the node", "identity", cfg.Identity)
	running, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	watched := make(chan struct{})
	go func() {
		defer close(watched)
		if why := g.watch(electing); why != nil {
			why = fmt.Errorf("%w: %w", errLeaseLost, why)
			if cfg.Lost != nil {
				cfg.Lost(why)
			}
			stop(why)
		}
	}()
	err = run(running)
	letGo()
	<-watched
	<-over
	if why := context.Cause(running); errors.Is(why, errLeaseLost) {
		return why
	}
	g.release(log)
	return err
}

// guard is the Lease as the elector sees it. It knows until when it is surely held.
type guard struct {
	*resourcelock.LeaseLock
	cfg  LeaderConfig
	lost chan error

	mu   sync.Mutex
	held time.Time // when the last renewal that went through was asked for; zero before the first
}

func (g *guard) since() time.Time {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.held
}

func (g *guard) renewed(asked time.Time) {
	g.mu.Lock()
	g.held = asked
	g.mu.Unlock()
	if g.cfg.Renewed != nil {
		g.cfg.Renewed(asked)
	}
}

func (g *guard) lose(why error) {
	select {
	case g.lost <- why:
	default:
	}
}

// Get also sees to it that a holder stops as soon as it knows that it is none.
func (g *guard) Get(ctx context.Context) (*resourcelock.LeaderElectionRecord, []byte, error) {
	ctx, cancel := context.WithTimeout(ctx, leaseCall)
	defer cancel()
	record, raw, err := g.LeaseLock.Get(ctx)
	switch {
	case g.since().IsZero():
	case apierrors.IsNotFound(err):
		g.lose(errors.New("it was deleted"))
	case err == nil && record.HolderIdentity != g.cfg.Identity:
		g.lose(fmt.Errorf("%q holds it", record.HolderIdentity))
	}
	return record, raw, err
}

func (g *guard) Create(ctx context.Context, record resourcelock.LeaderElectionRecord) error {
	ctx, cancel := context.WithTimeout(ctx, leaseCall)
	defer cancel()
	asked := time.Now()
	err := g.LeaseLock.Create(ctx, record)
	if apierrors.IsNotFound(err) { // the namespace is not there yet
		_, err = g.cfg.Client.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: g.cfg.Namespace}}, metav1.CreateOptions{})
		if err != nil && !apierrors.IsAlreadyExists(err) {
			return err
		}
		err = g.LeaseLock.Create(ctx, record)
	}
	if err == nil {
		g.renewed(asked)
	}
	return err
}

func (g *guard) Update(ctx context.Context, record resourcelock.LeaderElectionRecord) error {
	ctx, cancel := context.WithTimeout(ctx, leaseCall)
	defer cancel()
	asked := time.Now()
	err := g.LeaseLock.Update(ctx, record)
	if err == nil {
		g.renewed(asked)
	}
	return err
}

// watch returns why the Lease is not held any more, or nil when ctx ends first.
func (g *guard) watch(ctx context.Context) error {
	for {
		since := g.since()
		left := stopTime - time.Since(since)
		if left <= 0 {
			return fmt.Errorf("it could not be renewed since %s", since.UTC().Format(time.RFC3339))
		}
		timer := time.NewTimer(left)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case why := <-g.lost:
			timer.Stop()
			return why
		case <-timer.C:
		}
	}
}

// release lets the next one begin at once. The elector must not run any more. When it does not work the Lease runs out.
func (g *guard) release(log *slog.Logger) {
	if g.since().IsZero() {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), leaseCall)
	defer cancel()
	record, _, err := g.LeaseLock.Get(ctx)
	if err == nil && record.HolderIdentity != g.cfg.Identity {
		return
	}
	if err == nil {
		now := metav1.Now()
		err = g.LeaseLock.Update(ctx, resourcelock.LeaderElectionRecord{ // refused when somebody has written it since
			LeaseDurationSeconds: 1, AcquireTime: now, RenewTime: now, LeaderTransitions: record.LeaderTransitions,
		})
	}
	if err != nil {
		log.Warn("the Lease could not be given up, and the next vxlet waits until it runs out", "error", err)
		return
	}
	log.Info("the Lease is given up")
}
