// Command kubectl-vxlet is the kubectl plugin of vxlet: kubectl finds it on the PATH and runs it as "kubectl vxlet".
// It talks to the Kubernetes API alone, with the rights of its user, and never to virtax.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"syscall"
	"time"

	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
)

// version is set when the binary is built: -ldflags '-X main.version=…'.
var version = "dev"

// errUsage is a mistake in the command line that has been explained already.
var errUsage = errors.New("usage")

type command struct {
	name, args, about string
	run               func(ctx context.Context, c *call, args []string) error
}

var commands = []command{
	{"fork", "pod/<name>", "start a copy of a running pod, with its memory, that no Service sends anything to", runFork},
	{"move", "pod/<name> --to <worker>", "move a running pod to another worker; it keeps its address and its connections", runMove},
	{"points", "", "list the ready-points: the memory that new replicas start from", runPoints},
	{"status", "", "list the pods with their machines and workers, and the last moves", runStatus},
	{"version", "", "print the version", runVersion},
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], connect, os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

// connector opens the Kubernetes API. The namespace it gives is that of the kubeconfig's context.
type connector func(kubeconfig, context string) (kube kubernetes.Interface, namespace string, err error)

func connect(kubeconfig, context string) (kubernetes.Interface, string, error) {
	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	rules.ExplicitPath = kubeconfig
	loader := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, &clientcmd.ConfigOverrides{CurrentContext: context})
	config, err := loader.ClientConfig()
	if err != nil {
		return nil, "", fmt.Errorf("the kubeconfig: %w", err)
	}
	namespace, _, err := loader.Namespace()
	if err != nil {
		return nil, "", fmt.Errorf("the kubeconfig: %w", err)
	}
	config.UserAgent = "kubectl-vxlet/" + version
	config.QPS, config.Burst = 50, 100 // the default of 5 in a second would be most of the time a fork takes here
	kube, err := kubernetes.NewForConfig(config)
	return kube, namespace, err
}

// run answers with the exit code: 0, 1 when the work failed, 2 when the command line is wrong.
func run(ctx context.Context, args []string, connect connector, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		usage(stderr)
		return 2
	}
	switch args[0] {
	case "help", "-h", "-help", "--help":
		if len(args) == 1 {
			usage(stdout)
			return 0
		}
		args = []string{args[1], "--help"}
	}
	for _, cmd := range commands {
		if cmd.name != args[0] {
			continue
		}
		err := cmd.run(ctx, newCall(cmd, connect, stdout, stderr), args[1:])
		switch {
		case err == nil, errors.Is(err, flag.ErrHelp):
			return 0
		case errors.Is(err, errUsage):
			return 2
		case errors.Is(err, context.Canceled):
			err = errors.New("interrupted")
		}
		fmt.Fprintf(stderr, "error: %v\n", err)
		return 1
	}
	if strings.HasPrefix(args[0], "-") {
		fmt.Fprintf(stderr, "error: the command comes before its flags, and %s is where it should be\n\n", args[0])
	} else {
		fmt.Fprintf(stderr, "error: there is no command %q\n\n", args[0])
	}
	usage(stderr)
	return 2
}

func usage(w io.Writer) {
	fmt.Fprintf(w, "Usage: kubectl vxlet <command> [flags]\n\nCommands:\n")
	for _, c := range commands {
		fmt.Fprintf(w, "  %-9s%s\n", c.name, c.about)
	}
	fmt.Fprintf(w, "\nkubectl vxlet <command> --help lists a command's flags.\n")
}

// call is one command under way.
type call struct {
	connect        connector
	stdout, stderr io.Writer

	flags               *flag.FlagSet
	kubeconfig, context string

	namespace string // that of the context after open, unless a flag names one

	kube kubernetes.Interface // after open
}

func newCall(cmd command, connect connector, stdout, stderr io.Writer) *call {
	c := &call{connect: connect, stdout: stdout, stderr: stderr, flags: flag.NewFlagSet(cmd.name, flag.ContinueOnError)}
	c.flags.SetOutput(stderr)
	c.flags.Usage = func() {
		fmt.Fprintf(stderr, "Usage: kubectl vxlet %s [flags]\n\n%s.\n\nFlags:\n",
			strings.TrimSpace(cmd.name+" "+cmd.args), strings.ToUpper(cmd.about[:1])+cmd.about[1:])
		c.flags.PrintDefaults()
	}
	return c
}

// access adds the flags that say which cluster and namespace, as kubectl has them.
func (c *call) access() {
	c.flags.StringVar(&c.kubeconfig, "kubeconfig", "", "the `file` that opens the Kubernetes API ($KUBECONFIG, or ~/.kube/config)")
	c.flags.StringVar(&c.context, "context", "", "the `name` of the kubeconfig's context to use")
	c.flags.StringVar(&c.namespace, "namespace", "", "the `namespace` (that of the context)")
	c.flags.StringVar(&c.namespace, "n", "", "short for --namespace")
}

// open opens the Kubernetes API that the flags name.
func (c *call) open() error {
	kube, namespace, err := c.connect(c.kubeconfig, c.context)
	if err != nil {
		return err
	}
	c.kube = kube
	if c.namespace == "" {
		c.namespace = namespace
	}
	return nil
}

// parse reads the command line and gives the arguments. The flags may stand before them, after them and between
// them; the flag package alone stops at the first argument.
func (c *call) parse(args []string) (rest []string, err error) {
	for {
		if err := c.flags.Parse(args); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return nil, err
			}
			return nil, errUsage
		}
		if c.flags.NArg() == 0 {
			return rest, nil
		}
		rest, args = append(rest, c.flags.Arg(0)), c.flags.Args()[1:]
	}
}

// parsePod is parse for a command whose one argument is a pod: pod/<name> or <name>.
func (c *call) parsePod(args []string) (name string, err error) {
	rest, err := c.parse(args)
	if err != nil {
		return "", err
	}
	if len(rest) != 1 {
		return "", c.bad("%s takes one pod, as in pod/web-0, and was given %d arguments", c.flags.Name(), len(rest))
	}
	kind, name, slash := strings.Cut(rest[0], "/")
	if !slash {
		kind, name = "pod", kind
	}
	if kind != "pod" && kind != "pods" && kind != "po" {
		return "", c.bad("%s is not a pod: %s takes pod/<name>", rest[0], c.flags.Name())
	}
	if name == "" || strings.Contains(name, "/") {
		return "", c.bad("%q names no pod", rest[0])
	}
	return name, nil
}

// parseNone is parse for a command that takes no arguments.
func (c *call) parseNone(args []string) error {
	rest, err := c.parse(args)
	if err == nil && len(rest) > 0 {
		return c.bad("%s takes no arguments, and was given %q", c.flags.Name(), rest)
	}
	return err
}

// bad explains a mistake in the command line.
func (c *call) bad(format string, args ...any) error {
	fmt.Fprintf(c.stderr, "error: "+format+"\n", args...)
	return errUsage
}

// note tells of something beside the answer. It goes to stderr, so that a script gets the answer alone.
func (c *call) note(format string, args ...any) {
	fmt.Fprintf(c.stderr, format+"\n", args...)
}

// pollEvery is how often a command that waits looks.
const pollEvery = 500 * time.Millisecond

// poll looks until look says that it is done, and says whether the time was over before. An answer that the API server
// did not give is for look to pass over: the next one may come.
func poll(ctx context.Context, limit time.Duration, look func(context.Context) (done bool, err error)) (late bool, err error) {
	err = wait.PollUntilContextTimeout(ctx, pollEvery, limit, true, look)
	if ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded) {
		return true, nil
	}
	return false, err
}

func runVersion(_ context.Context, c *call, args []string) error {
	if err := c.parseNone(args); err != nil {
		return err
	}
	_, err := fmt.Fprintf(c.stdout, "kubectl-vxlet %s (%s, %s/%s)\n", version, runtime.Version(), runtime.GOOS, runtime.GOARCH)
	return err
}
