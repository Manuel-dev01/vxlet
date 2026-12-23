// Command vxlet runs every Kubernetes pod as a virtax machine.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"runtime"
)

// version is set when the binary is built: -ldflags '-X main.version=…'.
var version = "dev"

// errUsage is a mistake in the command line that has been explained already.
var errUsage = errors.New("usage")

type command struct {
	name, about string
	run         func(args []string, stdout, stderr io.Writer) error
}

var commands = []command{
	{"up", "run the virtual node and its pods, until it is stopped", runUp},
	{"gc", "list what is left in virtax of pods and ReplicaSets that are gone (--dry-run)", runGC},
	{"relay", "carry kubelet connections from machines to vxlet (virtax runs this as a host service)", runRelay},
	{"version", "print the version", runVersion},
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

// run answers with the exit code: 0, 1 when the work failed, 2 when the command
// line is wrong.
func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		usage(stderr)
		return 2
	}
	switch args[0] {
	case "help", "-h", "-help", "--help":
		usage(stdout)
		return 0
	}
	for _, c := range commands {
		if c.name != args[0] {
			continue
		}
		err := c.run(args[1:], stdout, stderr)
		switch {
		case err == nil, errors.Is(err, flag.ErrHelp):
			return 0
		case errors.Is(err, errUsage):
			return 2
		}
		fmt.Fprintf(stderr, "vxlet %s: %v\n", c.name, err)
		return 1
	}
	fmt.Fprintf(stderr, "vxlet: there is no command %q\n\n", args[0])
	usage(stderr)
	return 2
}

func usage(w io.Writer) {
	fmt.Fprintf(w, "Usage: vxlet <command> [flags]\n\nCommands:\n")
	for _, c := range commands {
		fmt.Fprintf(w, "  %-9s %s\n", c.name, c.about)
	}
	fmt.Fprintf(w, "\nvxlet <command> --help lists a command's flags.\n")
}

// parse reads a command's flags. The flag package explains a bad flag itself, so
// that comes back as errUsage.
func parse(flags *flag.FlagSet, args []string, stderr io.Writer) error {
	flags.SetOutput(stderr)
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return err
		}
		return errUsage
	}
	if flags.NArg() > 0 {
		fmt.Fprintf(stderr, "vxlet %s takes no arguments, and was given %q\n", flags.Name(), flags.Args())
		return errUsage
	}
	return nil
}

func runVersion(args []string, stdout, stderr io.Writer) error {
	if err := parse(flag.NewFlagSet("version", flag.ContinueOnError), args, stderr); err != nil {
		return err
	}
	_, err := fmt.Fprintf(stdout, "vxlet %s (%s, %s/%s)\n", version, runtime.Version(), runtime.GOOS, runtime.GOARCH)
	return err
}
