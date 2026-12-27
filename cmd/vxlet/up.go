package main

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/netip"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"syscall"
	"time"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/klog/v2"

	"github.com/Manuel-dev01/vxlet/internal/chaos"
	"github.com/Manuel-dev01/vxlet/internal/controller"
	"github.com/Manuel-dev01/vxlet/internal/mapping"
	"github.com/Manuel-dev01/vxlet/internal/metrics"
	"github.com/Manuel-dev01/vxlet/internal/node"
	"github.com/Manuel-dev01/vxlet/internal/relay"
	"github.com/Manuel-dev01/vxlet/internal/report"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// kubernetesVersion is the version of the Kubernetes libraries that vxlet is built with. A node has to say one.
const kubernetesVersion = "v1.37.1"

// Fifty pods that start at once make some hundreds of calls, and the default of 5 in a second would be most of
// the time they take.
const kubeQPS, kubeBurst = 200, 400

// clusterName is what fits in the names and labels made from it.
var clusterName = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]{0,38}[a-z0-9])?$`)

var architectures = map[string]modelpb.Architecture{
	"amd64": modelpb.Architecture_ARCHITECTURE_X86_64, "arm64": modelpb.Architecture_ARCHITECTURE_ARM64,
}

// readUp makes the controller's configuration of the command line, without its two clients.
func readUp(args []string, stderr io.Writer) (cfg controller.Config, kubeconfig string, elect bool, err error) {
	flags := flag.NewFlagSet("up", flag.ContinueOnError)
	flags.StringVar(&cfg.Cluster, "cluster", "dev", "the vxlet cluster's `name`: all that vxlet makes in virtax is labelled with it. Give each Kubernetes cluster its own")
	flags.StringVar(&kubeconfig, "kubeconfig", "", "the `file` that opens the Kubernetes API ($KUBECONFIG, or ~/.kube/config)")
	arch := flags.String("arch", "amd64", "the processors of the node's machines: amd64 or arm64")
	address := flags.String("kubelet-address", "10.64.255.250", "the `address` of the relay vxlet-kubelet: \"at\" in cluster.toml")
	port := flags.Int("kubelet-port", kubeletPort, "the relay's `port`")
	flags.StringVar(&cfg.Listen, "listen", fmt.Sprint("127.0.0.1:", kubeletPort), "where to serve the kubelet API: the relay's target")
	flags.StringVar(&cfg.Domain, "cluster-domain", "cluster.local", "the Kubernetes cluster's DNS `domain`")
	dns := flags.String("cluster-dns", "10.43.0.10", "the `address` of the Kubernetes cluster's DNS Service")
	services := flags.String("service-cidr", "10.43.0.0/16", "the `range` of the Services' addresses")
	flags.StringVar(&cfg.ClientCAFile, "client-ca", "", "a `file` with the CA of the kubelet API's callers (read from the cluster when empty)")
	flags.StringVar(&cfg.Dir, "dir", "", "the `directory` for the node's certificate (~/.local/state/vxlet/<cluster>)")
	flags.StringVar(&cfg.CSISocket, "csi-socket", "", "the `file` where the CSI driver listens, for PersistentVolumeClaims (none when empty)")
	flags.StringVar(&cfg.Debug, "debug-listen", "127.0.0.1:9464", "where to serve /metrics for Prometheus and the timeline of the pods' starts, on this host alone (nowhere when empty)")
	flags.DurationVar(&cfg.UnusedImages, "unused-images", time.Hour, "how long to keep the disk of an image that no pod and no ready-point needs: a `time` such as 1h or 30m (for ever when 0)")
	flags.StringVar(&cfg.WakeListen, "wake-listen", "127.0.0.1:10251", "where to take connections to pods that sleep: the relay's wake_target (no pod sleeps when empty)")
	wake := flags.String("wake-ports", "20000-20511", "the `ports` that the relay takes them on: its wake_ports")
	flags.StringVar(&cfg.PublicRange, "public-range", "", "the `range` in virtax's configuration that gives out the public ports of Services of type NodePort and LoadBalancer (every range for ports when empty; \"none\": no Service is reached from outside)")
	public := flags.String("public-address", "", "the `address` that clients use for those ports, when it is not the one that virtax has: behind a cloud's translation of addresses (virtax's own when empty)")
	flags.BoolVar(&elect, "leader-elect", false, "run the node only while this process holds its Lease in Kubernetes, and stand by until then. Every vxlet of the node needs it")
	sysctls := flags.String("allowed-unsafe-sysctls", "", "the sysctls that pods may set besides those that Kubernetes calls safe: a `list` such as net.core.somaxconn,kernel.msg* (none when empty)")
	debug := flags.Bool("debug", false, "log every step")
	if err := parse(flags, args, stderr); err != nil {
		return cfg, "", false, err
	}
	bad := func(format string, args ...any) (controller.Config, string, bool, error) {
		fmt.Fprintf(stderr, "vxlet up: "+format+"\n", args...)
		return cfg, "", false, errUsage
	}

	var known bool
	if cfg.Architecture, known = architectures[*arch]; !known {
		return bad("--arch %s is neither amd64 nor arm64", *arch)
	}
	if !clusterName.MatchString(cfg.Cluster) {
		return bad("--cluster %q: a name has up to 40 small letters, digits and dashes", cfg.Cluster)
	}
	if cfg.Address, err = netip.ParseAddr(*address); err != nil {
		return bad("--kubelet-address: %v", err)
	}
	if *port < 1 || *port > 65535 {
		return bad("--kubelet-port %d is not a port", *port)
	}
	cfg.Port = int32(*port)
	if _, _, err := net.SplitHostPort(cfg.Listen); err != nil {
		return bad("--listen: %v", err)
	}
	if cfg.UnusedImages < 0 {
		return bad("--unused-images %s is less than nothing", cfg.UnusedImages)
	}
	if cfg.AllowedSysctls, err = mapping.ParseSysctls(*sysctls); err != nil {
		return bad("--allowed-unsafe-sysctls: %v", err)
	}
	if cfg.WakeListen != "" {
		// What comes there is believed when it says who it is.
		if at, err := netip.ParseAddrPort(cfg.WakeListen); err != nil || !at.Addr().IsLoopback() {
			return bad("--wake-listen %q has to be an address of this host alone, such as 127.0.0.1:10251", cfg.WakeListen)
		}
	}
	if cfg.WakePorts, err = relay.ParsePortRange(*wake); err != nil {
		return bad("--wake-ports: %v", err)
	}
	if cfg.WakeListen != "" && cfg.WakePorts.Has(uint16(*port)) {
		return bad("--wake-ports %s has the kubelet's port in it", cfg.WakePorts)
	}
	if *public != "" {
		if cfg.PublicAddress, err = netip.ParseAddr(*public); err != nil {
			return bad("--public-address: %v", err)
		}
	}
	if cfg.Debug != "" {
		at, err := netip.ParseAddrPort(cfg.Debug)
		if err != nil || !at.Addr().IsLoopback() {
			return bad("--debug-listen %q has to be an address of this host alone, such as 127.0.0.1:9464", cfg.Debug)
		}
	}
	if cfg.ServiceCIDR, err = netip.ParsePrefix(*services); err != nil {
		return bad("--service-cidr: %v", err)
	}
	if cfg.DNS, err = netip.ParseAddr(*dns); err != nil {
		return bad("--cluster-dns: %v", err)
	}
	if !cfg.ServiceCIDR.Contains(cfg.DNS) {
		return bad("--cluster-dns %s is not in --service-cidr %s", cfg.DNS, cfg.ServiceCIDR)
	}
	if cfg.Dir == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return bad("--dir is needed: %v", err)
		}
		cfg.Dir = filepath.Join(cmp.Or(os.Getenv("XDG_STATE_HOME"), filepath.Join(home, ".local", "state")), "vxlet", cfg.Cluster)
	}
	level := slog.LevelInfo
	if *debug {
		level = slog.LevelDebug
	}
	cfg.Log = slog.New(slog.NewTextHandler(stderr, &slog.HandlerOptions{Level: level}))
	cfg.Version = kubernetesVersion + "+vxlet." + version
	return cfg, kubeconfig, elect, nil
}

func runUp(args []string, _, stderr io.Writer) error {
	cfg, kubeconfig, elect, err := readUp(args, stderr)
	if err != nil {
		return err
	}
	if err := chaos.FromEnv(); err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cfg.Metrics = metrics.New(cfg.Version)
	kube, err := connect(&cfg, kubeconfig)
	if err != nil {
		return err
	}
	klog.SetSlogLogger(cfg.Log.With("part", "client-go"))

	cfg.Log.Info("starting", "version", version, "cluster", cfg.Cluster, "kubernetes", kube.Host, "relay", cfg.Address)
	if elect {
		err = lead(ctx, cfg, kube)
	} else {
		cfg.Metrics.Leads(time.Time{})
		err = controller.Run(ctx, cfg)
	}
	if err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	cfg.Log.Info("stopped; the pods go on")
	return nil
}

// lead runs the controller for as long as this process holds the node's Lease. Losing it ends the process there and
// then, with nothing put in order: another vxlet begins some seconds later, and does what it finds half done.
func lead(ctx context.Context, cfg controller.Config, kube *rest.Config) error {
	client, err := kubernetes.NewForConfig(rest.AddUserAgent(rest.CopyConfig(kube), "leader-election"))
	if err != nil {
		return err
	}
	return node.Lead(ctx, node.LeaderConfig{
		Client: client, NodeName: node.Name(cfg.Architecture), Namespace: report.Namespace, Identity: node.Identity(),
		Renewed: cfg.Metrics.Leads, Log: cfg.Log,
		Lost: func(why error) {
			cfg.Log.Error("this vxlet does not run the node any more, and ends at once", "why", why)
			os.Exit(1)
		},
	}, func(ctx context.Context) error { return controller.Run(ctx, cfg) })
}

// connect gives the configuration its two clients. It returns how the Kubernetes API is reached.
func connect(cfg *controller.Config, kubeconfig string) (kube *rest.Config, err error) {
	virtax := client.FromEnv()
	virtax.Observe = cfg.Metrics.Call
	if cfg.Virtax, err = client.Connect(virtax); err != nil {
		return nil, fmt.Errorf("virtax (VIRTAX_API, VIRTAX_API_KEY): %w", err)
	}
	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	rules.ExplicitPath = kubeconfig
	if kube, err = clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, nil).ClientConfig(); err != nil {
		return nil, fmt.Errorf("the kubeconfig: %w", err)
	}
	if err := rest.LoadTLSFiles(kube); err != nil {
		return nil, fmt.Errorf("the kubeconfig: %w", err)
	}
	kube.QPS, kube.Burst, kube.UserAgent = kubeQPS, kubeBurst, "vxlet/"+version
	cfg.KubeCA = kube.CAData
	cfg.Kube, err = kubernetes.NewForConfig(kube)
	return kube, err
}
