// Package controller puts the parts of vxlet together: a virtual node, the pods on it, the Services they
// see, and the kubelet API that kubectl reaches them through.
package controller

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"path/filepath"
	"slices"
	"sync"
	"time"

	vklog "github.com/virtual-kubelet/virtual-kubelet/log"
	vknode "github.com/virtual-kubelet/virtual-kubelet/node"
	"github.com/virtual-kubelet/virtual-kubelet/node/api"
	"github.com/virtual-kubelet/virtual-kubelet/node/nodeutil"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
	corev1listers "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/workqueue"

	"github.com/Manuel-dev01/vxlet/internal/csi"
	"github.com/Manuel-dev01/vxlet/internal/expose"
	"github.com/Manuel-dev01/vxlet/internal/forkscale"
	"github.com/Manuel-dev01/vxlet/internal/idle"
	"github.com/Manuel-dev01/vxlet/internal/images"
	"github.com/Manuel-dev01/vxlet/internal/inside"
	"github.com/Manuel-dev01/vxlet/internal/mapping"
	"github.com/Manuel-dev01/vxlet/internal/metrics"
	"github.com/Manuel-dev01/vxlet/internal/netsvc"
	"github.com/Manuel-dev01/vxlet/internal/node"
	"github.com/Manuel-dev01/vxlet/internal/provider"
	"github.com/Manuel-dev01/vxlet/internal/relay"
	"github.com/Manuel-dev01/vxlet/internal/report"
	"github.com/Manuel-dev01/vxlet/internal/stats"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

const (
	// podWorkers is how many pods virtual-kubelet hands over or updates at one time.
	podWorkers = 64
	// changeTime is how long bringing one changed Secret or ConfigMap to the pods may take.
	changeTime = 30 * time.Second
	// streamTime ends an exec or a port-forward that carries nothing, as in the kubelet.
	streamTime = 4 * time.Hour
	// headerTime is how long a caller of the kubelet API may take to send a request's headers.
	headerTime = 30 * time.Second
)

// Config is what a controller is started with.
type Config struct {
	Virtax *client.Client
	Kube   kubernetes.Interface
	// Cluster is the vxlet cluster's name. All that vxlet makes in virtax is labelled with it.
	Cluster      string
	Architecture modelpb.Architecture
	// Address and Port are where the API server finds the kubelet API: the vxlet-kubelet relay's.
	Address netip.Addr
	Port    int32
	// Listen is where the kubelet API listens: the relay's target.
	Listen string

	// WakeListen is where the connections come from the relay that wake pods which sleep, and WakePorts the ports
	// that it takes them on. No pod sleeps when one of them is empty.
	WakeListen string
	WakePorts  relay.PortRange

	// PublicRange is the range in virtax's configuration that gives out the public ports of Services: any that does
	// when it is empty, and expose.Nothing for none. PublicAddress is the address that clients use for them, when that
	// is another than virtax has.
	PublicRange   string
	PublicAddress netip.Addr

	// Domain, DNS and ServiceCIDR are the Kubernetes cluster's.
	Domain      string
	DNS         netip.Addr
	ServiceCIDR netip.Prefix

	// Dir keeps the node's certificate between runs. It is kept nowhere when empty.
	Dir string
	// KubeCA is the CA of the Kubernetes cluster, as in the kubeconfig.
	KubeCA []byte
	// ClientCAFile holds the CA of the kubelet API's callers. It is read from the cluster when empty.
	ClientCAFile string

	// Debug is where the timeline of the pods' starts and the metrics are served, over plain HTTP to whoever asks: an
	// address of the loopback interface. They are served nowhere when empty.
	Debug string
	// Metrics counts what the controller does. The calls of Virtax are in it when it is their client's Observe. When
	// nil, the controller makes one of its own.
	Metrics *metrics.Metrics

	// UnusedImages is how long the disk of an image stays that nothing uses. It stays for ever when 0.
	UnusedImages time.Duration

	// AllowedSysctls are the settings of the kernel that pods may have besides the safe ones: see mapping.ParseSysctls.
	AllowedSysctls []string

	// CSISocket is where the CSI driver listens for its sidecars. There is none when it is empty: of the nodes of
	// a cluster only one serves it.
	CSISocket string

	// Version is shown as the node's kubelet version.
	Version string
	Log     *slog.Logger
}

// Run runs a node and its pods until ctx ends. It returns early when a part of it cannot go on. The pods stay
// as they are when it ends, and the next Run takes them up.
func Run(ctx context.Context, cfg Config) error {
	ctx, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	ctx = vklog.WithLogger(ctx, logger{cfg.Log.With("part", "virtual-kubelet")})
	name := node.Name(cfg.Architecture)
	if cfg.Metrics == nil {
		cfg.Metrics = metrics.New(cfg.Version)
	}

	network, err := provider.EnsureNetwork(ctx, cfg.Virtax, cfg.Cluster)
	if err != nil {
		return fmt.Errorf("the pod network: %w", err)
	}
	nodeConfig := node.Config{
		Virtax: cfg.Virtax, Cluster: cfg.Cluster, Architecture: cfg.Architecture, Address: cfg.Address, Port: cfg.Port,
		Version: cfg.Version, Log: cfg.Log,
	}
	status, err := node.New(nodeConfig)
	if err != nil {
		return err
	}
	certificate := node.NewCertificate(node.CertificateConfig{
		Client: cfg.Kube, NodeName: name, Address: cfg.Address, Dir: cfg.Dir, CA: cfg.KubeCA, Log: cfg.Log,
	})
	if err := certificate.Ensure(ctx); err != nil {
		return fmt.Errorf("the kubelet API's certificate: %w", err)
	}

	broadcaster := record.NewBroadcaster(record.WithContext(ctx), record.WithCorrelatorOptions(correlation))
	defer broadcaster.Shutdown()
	broadcaster.StartRecordingToSink(&corev1client.EventSinkImpl{Interface: cfg.Kube.CoreV1().Events("")})
	events := broadcaster.NewRecorder(scheme.Scheme, corev1.EventSource{Component: "vxlet", Host: name})

	mine := informers.NewSharedInformerFactoryWithOptions(cfg.Kube, 0, nodeutil.PodInformerFilter(name))
	all := informers.NewSharedInformerFactory(cfg.Kube, 0)
	pods, core := mine.Core().V1().Pods(), all.Core().V1()

	var p *provider.Provider
	var public *expose.Manager
	services, err := netsvc.NewWatcher(all, cfg.ServiceCIDR, func() { p.ServicesChanged(); public.Look() }, cfg.Log)
	if err != nil {
		return err
	}
	services.Node = cfg.Address
	disks := images.New(images.Config{
		Virtax: cfg.Virtax, Cluster: cfg.Cluster, Log: cfg.Log,
		Unused: cfg.UnusedImages, Architecture: cfg.Architecture, Pods: pods.Lister(), Metrics: cfg.Metrics,
	})
	forks := forkscale.New(ctx, forkscale.Config{
		Virtax: cfg.Virtax, Cluster: cfg.Cluster, Node: name, Pods: pods.Lister(), ReplicaSets: all.Apps().V1().ReplicaSets().Lister(),
		Events: events, Changed: func(rs types.UID) { p.ForksChanged(rs) }, Metrics: cfg.Metrics, Log: cfg.Log.With("part", "ready-points"),
	})
	bundles, err := trustBundles(cfg.Kube, all, func() *provider.Provider { return p })
	if err != nil {
		return err
	}
	p = provider.New(ctx, provider.Config{
		Virtax: cfg.Virtax, Kube: cfg.Kube,
		Cluster: mapping.Cluster{
			Name: cfg.Cluster, NetworkID: network, NodeName: name, HostIP: cfg.Address.String(),
			Domain: cfg.Domain, DNS: cfg.DNS.String(), ServiceCIDR: cfg.ServiceCIDR.String(),
		},
		Pods: pods.Lister(), ConfigMaps: core.ConfigMaps().Lister(), Secrets: core.Secrets().Lister(), Services: core.Services().Lister(),
		TrustBundles: bundles, Claims: core.PersistentVolumeClaims().Lister(), Volumes: core.PersistentVolumes().Lister(),
		Image: image(disks, core.Secrets().Lister(), cfg.Architecture, cfg.Log),
		Table: services.Table, Forks: forks, AgentVersion: cfg.Version, AllowedSysctls: cfg.AllowedSysctls, LogDir: filepath.Join(cfg.Dir, "logs", name), Events: events, Metrics: cfg.Metrics, Log: cfg.Log,
	})
	sleeper, err := scaleToZero(ctx, cfg, p, forks, network, services, mine, all, events)
	if err != nil {
		return err
	}
	if public, err = publicPorts(cfg, p, services, mine, all, events); err != nil {
		return err
	}
	cfg.Metrics.Watch(pods.Lister(), services.Table)
	if err := follow(ctx, core.Secrets().Informer(), core.ConfigMaps().Informer(), p, cfg.Log); err != nil {
		return err
	}

	bound := func(claim any) { p.ClaimChanged(claim.(*corev1.PersistentVolumeClaim)) }
	if _, err := core.PersistentVolumeClaims().Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: bound, UpdateFunc: func(_, now any) { bound(now) },
	}); err != nil {
		return err
	}
	there := func(volume any) { p.VolumeChanged(volume.(*corev1.PersistentVolume)) }
	if _, err := core.PersistentVolumes().Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: there, UpdateFunc: func(_, now any) { there(now) },
	}); err != nil {
		return err
	}
	if err := release(ctx, pods.Informer(), cfg.Kube, p, cfg.Log); err != nil {
		return err
	}

	podController, err := vknode.NewPodController(vknode.PodControllerConfig{
		PodClient: podClient{cfg.Kube.CoreV1(), p}, PodInformer: pods, EventRecorder: events, Provider: p,
		ConfigMapInformer: core.ConfigMaps(), SecretInformer: core.Secrets(), ServiceInformer: core.Services(),
		SyncPodsFromKubernetesRateLimiter: retries(), DeletePodsFromKubernetesRateLimiter: retries(), SyncPodStatusFromProviderRateLimiter: retries(),
		DeletePodsFromKubernetesShouldRetryFunc: again, SyncPodStatusFromProviderShouldRetryFunc: again,
		SkipDownwardAPIResolution: true, // mapping does it
	})
	if err != nil {
		return err
	}
	spec := node.NodeSpec(nodeConfig)
	nodeController, err := vknode.NewNodeController(status, &spec, cfg.Kube.CoreV1().Nodes(),
		vknode.WithNodeEnableLeaseV1(nodeutil.NodeLeaseV1Client(cfg.Kube), vknode.DefaultLeaseDuration))
	if err != nil {
		return err
	}

	usage := stats.New(stats.Config{
		Virtax: cfg.Virtax, Node: name, Architecture: cfg.Architecture, Pods: func() []stats.Pod { return running(p) }, Log: cfg.Log,
	})
	auth, err := node.Auth(ctx, cfg.Kube, name, cfg.ClientCAFile)
	if err != nil {
		return err
	}
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", cfg.Listen)
	if err != nil {
		return fmt.Errorf("the kubelet API: %w", err)
	}
	server := &http.Server{
		Handler:           nodeutil.WithAuth(auth, kubelet(p, usage, pods.Lister())),
		ReadHeaderTimeout: headerTime,
		BaseContext:       func(net.Listener) context.Context { return ctx },
		ErrorLog:          slog.NewLogLogger(cfg.Log.With("part", "kubelet API").Handler(), slog.LevelDebug),
	}

	var debug net.Listener
	if cfg.Debug != "" {
		if debug, err = (&net.ListenConfig{}).Listen(ctx, "tcp", cfg.Debug); err != nil {
			return errors.Join(fmt.Errorf("the timeline: %w", err), listener.Close())
		}
	}

	mine.Start(ctx.Done())
	all.Start(ctx.Done())
	defer mine.Shutdown()
	defer all.Shutdown()
	defer stop(nil) // before the two above, which wait
	for _, factory := range []informers.SharedInformerFactory{mine, all} {
		for what, synced := range factory.WaitForCacheSync(ctx.Done()) {
			if !synced {
				return errors.Join(fmt.Errorf("the %v could not be listed", what), listener.Close(), context.Cause(ctx))
			}
		}
	}

	var parts sync.WaitGroup
	start := func(what string, run func(context.Context) error) {
		parts.Go(func() {
			err := run(ctx)
			if ctx.Err() != nil {
				return
			}
			if err == nil {
				err = errors.New("it ended")
			}
			stop(fmt.Errorf("%s: %w", what, err)) // the others end with it, and the process starts anew
		})
	}
	start("the Services", services.Run)
	start("the pods", p.Run)
	start("the ready-points", forks.Run)
	start("the image disks", disks.Run)
	start("the pods that sleep", sleeper.Run)
	start("the public ports", public.Run)
	if sleeper.Listener != nil {
		start("the connections to pods that sleep", sleeper.Serve)
	}
	start("the status", report.NewWriter(cfg.Kube, name, tell(cfg, pods.Lister(), p, forks), cfg.Log.With("part", "status")).Run)
	if cfg.CSISocket != "" {
		driver := csi.New(csi.Config{Virtax: cfg.Virtax, Cluster: cfg.Cluster, Version: cfg.Version, Log: cfg.Log.With("part", "csi")})
		start("the CSI driver", func(ctx context.Context) error { return driver.Serve(ctx, cfg.CSISocket) })
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /debug/timeline", p.ServeStarts)
	mux.Handle("GET /metrics", cfg.Metrics.Handler())
	timeline := &http.Server{Handler: mux, ReadHeaderTimeout: headerTime}
	if debug != nil {
		start("the timeline", func(context.Context) error { return timeline.Serve(debug) })
	}
	start("the certificate", func(ctx context.Context) error { certificate.Run(ctx); return nil })
	start("the kubelet API", func(context.Context) error {
		return server.Serve(tls.NewListener(listener, node.TLSConfig(certificate)))
	})
	start("the pod controller", func(ctx context.Context) error { return podController.Run(ctx, podWorkers) })
	start("the node controller", func(ctx context.Context) error {
		select { // the node takes pods once somebody looks at them
		case <-podController.Ready():
		case <-ctx.Done():
			return ctx.Err()
		}
		cfg.Log.Info("the node is up", "node", name, "kubelet_api", listener.Addr())
		return nodeController.Run(ctx)
	})
	<-ctx.Done()
	_, _ = server.Close(), timeline.Close() // also the logs and sessions that are under way
	parts.Wait()
	if cause := context.Cause(ctx); !errors.Is(cause, context.Canceled) {
		return cause
	}
	return nil
}

// retries has virtual-kubelet wait longer after each failure of one pod. Its default also lets no more than
// ten changes through in a second once a hundred were made, and fifty pods that start change more often.
func retries() workqueue.TypedRateLimiter[any] {
	return workqueue.NewTypedItemExponentialFailureRateLimiter[any](5*time.Millisecond, time.Minute)
}

// again has virtual-kubelet try for as long as it takes. By default it gives up after twenty times, and a status
// or a deletion would be lost when the API server is away for some minutes.
func again(_ context.Context, _ string, _ int, _ time.Time, err error) (*time.Duration, error) {
	if errors.Is(err, errStillRuns) {
		soon := time.Second
		return &soon, nil
	}
	return nil, nil // by the rate limiter
}

// errStillRuns is why a deleted pod does not leave the Kubernetes API yet.
var errStillRuns = errors.New("the pod still runs")

// podClient is what virtual-kubelet works on pods with. It deletes a pod when its time to stop is over, whether
// or not it has stopped, and one that waits at once. The kubelet does so only once nothing of the pod runs.
type podClient struct {
	corev1client.PodsGetter
	provider *provider.Provider
}

func (c podClient) Pods(namespace string) corev1client.PodInterface {
	return podsOf{c.PodsGetter.Pods(namespace), c.provider}
}

type podsOf struct {
	corev1client.PodInterface
	provider *provider.Provider
}

func (c podsOf) Delete(ctx context.Context, name string, options metav1.DeleteOptions) error {
	if of := options.Preconditions; of != nil && of.UID != nil && !c.provider.MayGo(*of.UID) {
		return errStillRuns
	}
	return c.PodInterface.Delete(ctx, name, options)
}

// UpdateStatus writes the pod's status and nothing else. virtual-kubelet gives a pod whose version is the newest that
// it knows of, and whose labels and annotations can be older than that: an update with it takes away what somebody has
// just put there, such as the request for a move. When that version is not the newest any more it is refused, which is
// the rule when two statuses follow each other quickly. A patch of the status has neither trouble. Another pod that has
// the name by now gets none.
func (c podsOf) UpdateStatus(ctx context.Context, pod *corev1.Pod, _ metav1.UpdateOptions) (*corev1.Pod, error) {
	patch, err := json.Marshal([]map[string]any{
		{"op": "test", "path": "/metadata/uid", "value": pod.UID}, {"op": "add", "path": "/status", "value": pod.Status},
	})
	if err != nil {
		return nil, err
	}
	updated, err := c.Patch(ctx, pod.Name, types.JSONPatchType, patch, metav1.PatchOptions{}, "status")
	if err == nil || apierrors.IsNotFound(err) {
		return updated, err
	}
	if now, look := c.Get(ctx, pod.Name, metav1.GetOptions{}); look == nil && now.UID != pod.UID {
		return nil, apierrors.NewNotFound(corev1.Resource("pods"), pod.Name) // virtual-kubelet is content with that
	}
	return nil, err
}

// kubelet serves what kubectl and the API server ask of a kubelet.
func kubelet(p *provider.Provider, usage *stats.Source, pods corev1listers.PodLister) http.Handler {
	return inside.KeepTail(api.PodHandler(api.PodHandlerConfig{
		RunInContainer: p.RunInContainer, AttachToContainer: p.AttachToContainer, PortForward: p.PortForward,
		GetContainerLogs: p.GetContainerLogs,
		// /runningpods is for those of which something runs, as in the kubelet.
		GetPods: func(context.Context) (pods []*corev1.Pod, _ error) {
			for _, one := range p.Running() {
				pods = append(pods, one.Pod)
			}
			return pods, nil
		},
		GetPodsFromKubernetes: func(context.Context) ([]*corev1.Pod, error) { return pods.List(labels.Everything()) },
		GetStatsSummary:       usage.GetStatsSummary, GetMetricsResource: usage.GetMetricsResource,
		// virtual-kubelet v1.14.1 takes one for the other in a port-forward, so they are the same.
		StreamIdleTimeout: streamTime, StreamCreationTimeout: streamTime,
	}, true)) // with /runningpods
}

// running is the pods that have something to say of what they use.
func running(p *provider.Provider) []stats.Pod {
	var pods []stats.Pod
	for _, one := range p.Running() {
		status := one.Pod.Status
		pod := stats.Pod{Namespace: one.Pod.Namespace, Name: one.Pod.Name, UID: string(one.Pod.UID), Machine: one.Machine, Forked: one.Forked,
			Asleep: idle.Asleep(one.Pod), UsedBefore: idle.UsedBefore(one.Pod)}
		if status.StartTime != nil {
			pod.StartedAt = status.StartTime.Time
		}
		for i, container := range slices.Concat(status.ContainerStatuses, status.InitContainerStatuses) {
			switch running := container.State.Running; {
			case running == nil:
			case i == 0: // the main one
				pod.Container, pod.StartedAt = container.Name, running.StartedAt.Time
			default:
				pod.Others = append(pod.Others, stats.Container{Name: container.Name, StartedAt: running.StartedAt.Time})
			}
		}
		pods = append(pods, pod)
	}
	return pods
}

// image gives a pod's image from the cache, with the pod's own credentials.
func image(cache *images.Cache, secrets corev1listers.SecretLister, architecture modelpb.Architecture, log *slog.Logger) func(
	context.Context, *corev1.Pod, *corev1.Container) (*modelpb.Disk, error) {
	return func(ctx context.Context, pod *corev1.Pod, container *corev1.Container) (*modelpb.Disk, error) {
		var pull []*corev1.Secret
		for _, ref := range pod.Spec.ImagePullSecrets {
			secret, err := secrets.Secrets(pod.Namespace).Get(ref.Name)
			if apierrors.IsNotFound(err) { // the image may do without it, as in the kubelet
				log.Warn("a pull secret is not there", "secret", ref.Name, "pod", pod.Name, "namespace", pod.Namespace)
				continue
			}
			if err != nil {
				return nil, err
			}
			pull = append(pull, secret)
		}
		credentials, err := images.NewPullSecrets(pull...)
		if err != nil {
			return nil, &provider.Waiting{Reason: images.ReasonPull, Message: err.Error()}
		}
		disk, err := cache.Ensure(ctx, images.Request{
			Reference: container.Image, Policy: container.ImagePullPolicy, Credentials: credentials, Architecture: architecture,
		})
		if failure, ok := errors.AsType[*images.Error](err); ok {
			return nil, &provider.Waiting{Reason: failure.Reason, Message: failure.Message}
		}
		return disk, err
	}
}

// release tells the provider of what changes in the pods, and takes a deleted pod out of the Kubernetes API as soon as it has ended, as the kubelet does. By itself
// virtual-kubelet does so when the pod's time to stop is over, whenever the pod ended, and only then can a
// StatefulSet replace it.
func release(ctx context.Context, pods cache.SharedIndexInformer, kube kubernetes.Interface, p *provider.Provider, log *slog.Logger) error {
	_, err := pods.AddEventHandler(cache.ResourceEventHandlerFuncs{DeleteFunc: func(gone any) {
		if _, missed := gone.(cache.DeletedFinalStateUnknown); missed {
			p.Resync() // virtual-kubelet does nothing with this one
		}
	}, UpdateFunc: func(was, is any) {
		pod := is.(*corev1.Pod)
		p.Seen(pod)
		ended := pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed
		if pod.DeletionTimestamp == nil || !ended || was.(*corev1.Pod).Status.Phase == pod.Status.Phase {
			return
		}
		go func() {
			ctx, cancel := context.WithTimeout(ctx, changeTime)
			defer cancel()
			options := metav1.NewDeleteOptions(0)
			options.Preconditions = metav1.NewUIDPreconditions(string(pod.UID)) // not the next one of its name
			err := kube.CoreV1().Pods(pod.Namespace).Delete(ctx, pod.Name, *options)
			if err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) && ctx.Err() != context.Canceled {
				log.Warn("an ended pod stays until its time to stop is over", "pod", pod.Name, "namespace", pod.Namespace, "error", err)
			}
		}()
	}})
	return err
}

// follow brings changes of Secrets and ConfigMaps to the pods that have them as files.
func follow(ctx context.Context, secrets, configMaps cache.SharedIndexInformer, p *provider.Provider, log *slog.Logger) error {
	on := func(change func(context.Context, any) error, gone func(any)) cache.ResourceEventHandler {
		changed := func(now any) {
			ctx, cancel := context.WithTimeout(ctx, changeTime)
			defer cancel()
			if err := change(ctx, now); err != nil && ctx.Err() != context.Canceled {
				log.Warn("a change of a Secret or ConfigMap did not reach the pods, and will be tried again", "error", err)
				p.Resync()
			}
		}
		return cache.ResourceEventHandlerFuncs{
			AddFunc: changed, UpdateFunc: func(_, now any) { changed(now) },
			DeleteFunc: func(was any) {
				if unknown, ok := was.(cache.DeletedFinalStateUnknown); ok {
					was = unknown.Obj
				}
				gone(was)
			},
		}
	}
	_, err := secrets.AddEventHandler(on(func(ctx context.Context, now any) error {
		return p.SecretChanged(ctx, now.(*corev1.Secret))
	}, func(was any) {
		if secret, ok := was.(*corev1.Secret); ok {
			p.SecretGone(secret)
		}
	}))
	if err != nil {
		return err
	}
	_, err = configMaps.AddEventHandler(on(func(ctx context.Context, now any) error {
		return p.ConfigMapChanged(ctx, now.(*corev1.ConfigMap))
	}, func(was any) {
		if configMap, ok := was.(*corev1.ConfigMap); ok {
			p.ConfigMapGone(configMap)
		}
	}))
	return err
}
