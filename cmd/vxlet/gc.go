package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/Manuel-dev01/vxlet/internal/controller"
	"github.com/Manuel-dev01/vxlet/internal/provider"
)

// gcTime is how long a listing may take.
const gcTime = 2 * time.Minute

// runGC lists the orphans. The controller that runs removes them, with the same code to decide, so there is no
// second one here to do it: that could take from it what it is just making.
func runGC(args []string, stdout, stderr io.Writer) error {
	var cfg controller.Config
	flags := flag.NewFlagSet("gc", flag.ContinueOnError)
	flags.StringVar(&cfg.Cluster, "cluster", "dev", "the vxlet cluster's `name`, as for vxlet up")
	kubeconfig := flags.String("kubeconfig", "", "the `file` that opens the Kubernetes API ($KUBECONFIG, or ~/.kube/config)")
	arch := flags.String("arch", "amd64", "the processors of the node's machines: amd64 or arm64")
	dry := flags.Bool("dry-run", false, "only list. It has to be given: vxlet up removes these by itself")
	if err := parse(flags, args, stderr); err != nil {
		return err
	}
	bad := func(format string, args ...any) error {
		fmt.Fprintf(stderr, "vxlet gc: "+format+"\n", args...)
		return errUsage
	}
	var known bool
	switch cfg.Architecture, known = architectures[*arch]; {
	case !known:
		return bad("--arch %s is neither amd64 nor arm64", *arch)
	case !clusterName.MatchString(cfg.Cluster):
		return bad("--cluster %q: a name has up to 40 small letters, digits and dashes", cfg.Cluster)
	case !*dry:
		return bad("give --dry-run to list what is left. vxlet up removes it by itself when it starts, and every few minutes")
	}
	cfg.Log = slog.New(slog.NewTextHandler(stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, gcTime)
	defer cancel()
	if _, err := connect(&cfg, *kubeconfig); err != nil {
		return err
	}
	orphans, err := controller.Orphans(ctx, cfg)
	if err != nil {
		return err
	}
	return list(stdout, orphans)
}

func list(to io.Writer, orphans []provider.Orphan) error {
	if len(orphans) == 0 {
		_, err := fmt.Fprintln(to, "nothing is left over")
		return err
	}
	table := tabwriter.NewWriter(to, 0, 0, 2, ' ', 0)
	fmt.Fprintln(table, "KIND\tNAME\tID\tWHY")
	for _, one := range orphans {
		fmt.Fprintf(table, "%s\t%s\t%s\t%s\n", one.Kind, one.Name, one.ID, one.Why)
	}
	return table.Flush()
}
