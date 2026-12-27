// Command bench measures what vxlet does on a real cluster, and prints the figures. It keeps every sample.
//
//	bench scale --deploy model-fork --to 10 --runs 3 --out bench/results/<run>
//	bench move --deploy echo --url http://echo/ --runs 100 --out bench/results/<run>
//	bench hpa --deploy model-fork --url http://model-fork/embed --body '{"input":"a"}' --out bench/results/<run>
//	bench snapshot --pod postgres-0 --check '…' --out bench/results/<run>
//	bench primitives --out bench/results/<run>
//	bench markercheck --deploy model-fork
//	bench figures bench/results/<run>
//
// It runs on the server: it reads the server's memory, and the time that a caller far away waits for the network
// is in no figure.
package main

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/Manuel-dev01/vxlet/virtax-go/client"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdout, os.Stderr); err != nil {
		if !errors.Is(err, flag.ErrHelp) {
			fmt.Fprintln(os.Stderr, "bench:", err)
		}
		os.Exit(1)
	}
}

const usage = "usage: bench scale|move|hpa|snapshot|primitives|markercheck|figures [flags]"

func run(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		return errors.New(usage)
	}
	flags := flag.NewFlagSet("bench "+args[0], flag.ContinueOnError)
	flags.SetOutput(stderr)
	if args[0] == "figures" {
		if err := flags.Parse(args[1:]); err != nil {
			return err
		}
		if flags.NArg() == 0 {
			return errors.New("bench figures: which directories?")
		}
		return printFigures(stdout, flags.Args())
	}

	b := &bench{log: slog.New(slog.NewTextHandler(stderr, nil)), hostMemory: memAvailable, quiet: 10 * time.Second, settle: 30 * time.Second}
	kubeconfig := flags.String("kubeconfig", "", "the `file` that opens the Kubernetes API ($KUBECONFIG, or ~/.kube/config)")
	flags.StringVar(&b.namespace, "namespace", "default", "the Deployment's `namespace`")
	flags.StringVar(&b.deployment, "deploy", "", "the `name` of the Deployment")
	flags.StringVar(&b.cluster, "cluster", cmp.Or(os.Getenv("CLUSTER"), "dev"), "the vxlet cluster's `name`, as given to vxlet up ($CLUSTER, or dev)")
	samples := func(runs int) {
		flags.IntVar(&b.runs, "runs", runs, "how `often`")
		flags.StringVar(&b.out, "out", "", "the `directory` for the samples; those of an earlier run in it stay")
		flags.DurationVar(&b.limit, "timeout", 20*time.Minute, "how long one step may take")
	}
	load := func() {
		flags.StringVar(&b.url, "url", "", "the `address` that requests are sent to from a pod: the Service's")
		flags.StringVar(&b.body, "body", "", "the `JSON` to post; without it the requests are GETs")
		flags.Float64Var(&b.rate, "rate", 200, "the `requests` a second")
		flags.StringVar(&b.toolbox, "toolbox", "busybox:1.37", "the `image` of the pod that sends them")
	}
	switch args[0] {
	case "move":
		samples(100)
		load()
		flags.DurationVar(&b.around, "around", 2*time.Second, "how long there are requests before a move and after it")
	case "hpa":
		samples(3)
		load()
		flags.IntVar(&b.to, "max", 30, "the most `replicas` that the autoscaler may ask for")
	case "snapshot":
		samples(5)
		flags.StringVar(&b.pod, "pod", "", "the `name` of the pod whose volume is copied")
		flags.StringVar(&b.check, "check", "", "a shell `command` that has to write the same in the pod and in one with the copy")
	case "primitives":
		samples(5)
		flags.StringVar(&b.image, "image", "docker.io/library/alpine", "the `image`, of which vxlet has a disk")
	case "scale":
		flags.IntVar(&b.from, "from", 1, "the `replicas` before")
		flags.IntVar(&b.to, "to", 10, "the `replicas` after")
		flags.IntVar(&b.runs, "runs", 3, "how `often`")
		flags.IntVar(&b.work, "work", 20, "the `requests` each replica answers before its memory is read again")
		flags.StringVar(&b.out, "out", "", "the `directory` for the samples; those of an earlier run in it stay")
		flags.StringVar(&b.timeline, "timeline", "http://127.0.0.1:9464/debug/timeline", "the `address` where vxlet says how its pods came to be ready; empty to leave that out")
		flags.DurationVar(&b.limit, "timeout", 20*time.Minute, "how long all replicas may take to be ready")
	case "markercheck":
	default:
		return errors.New(usage)
	}
	if err := flags.Parse(args[1:]); err != nil {
		return err
	}
	switch {
	case flags.NArg() > 0:
		return fmt.Errorf("unexpected: %q", flags.Args())
	case b.deployment == "" && args[0] != "snapshot" && args[0] != "primitives":
		return errors.New("--deploy is needed")
	case args[0] == "snapshot" && (b.pod == "" || b.check == ""):
		return errors.New("--pod and --check are needed")
	case (args[0] == "move" || args[0] == "hpa") && (b.url == "" || b.rate <= 0):
		return errors.New("--url is needed, and a --rate above 0")
	case args[0] == "hpa" && b.to < 2:
		return errors.New("--max is 2 or more")
	case args[0] != "markercheck" && b.runs < 1:
		return errors.New("--runs is 1 or more")
	case args[0] != "markercheck" && b.out == "":
		return errors.New("--out is needed")
	case args[0] == "scale" && (b.from < 1 || b.to <= b.from || b.runs < 1 || b.work < 0):
		return errors.New("--from is 1 or more, --to is more than --from, --runs is 1 or more, and --work is not less than 0")
	}

	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	rules.ExplicitPath = *kubeconfig
	config, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, nil).ClientConfig()
	if err != nil {
		return fmt.Errorf("the kubeconfig: %w", err)
	}
	config.QPS, config.Burst = 100, 200
	if b.kube, err = kubernetes.NewForConfig(config); err != nil {
		return err
	}
	if b.virtax, err = client.Connect(client.FromEnv()); err != nil {
		return fmt.Errorf("virtax (VIRTAX_API, VIRTAX_API_KEY): %w", err)
	}
	if b.objects, err = dynamic.NewForConfig(config); err != nil {
		return err
	}
	b.stream, b.loadgen = streamIn(config, b.kube), buildLoadgen
	b.exec = func(ctx context.Context, pod *corev1.Pod, command ...string) ([]byte, error) {
		var output bytes.Buffer
		err := b.stream(ctx, pod, nil, &output, command...)
		return output.Bytes(), err
	}
	switch args[0] {
	case "markercheck":
		return b.markerCheck(ctx, stdout)
	case "move":
		return b.moves(ctx)
	case "hpa":
		return b.hpa(ctx)
	case "snapshot":
		return b.snapshot(ctx)
	case "primitives":
		return b.primitives(ctx)
	}
	return b.scale(ctx)
}
