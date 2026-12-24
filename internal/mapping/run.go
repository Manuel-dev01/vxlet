package mapping

import (
	"cmp"
	"path"
	"slices"
	"strconv"
	"strings"

	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"

	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// ResolveCommand is what a container runs, by Kubernetes' rules: a command of its own does away
// with the image's arguments as well, and arguments of its own keep the image's command. The $(VAR)
// references are expanded only in what the container gives, as the kubelet does.
func ResolveCommand(container *corev1.Container, image *modelpb.ImageSays, vars func(string) (string, bool)) (command, args []string) {
	command, args = image.GetCommand(), image.GetArgs()
	if len(container.Command) > 0 {
		command, args = expandAll(container.Command, vars), nil
	}
	if len(container.Args) > 0 {
		args = expandAll(container.Args, vars)
	}
	return command, args
}

// agentPath is where the worker puts the agent in a pod's machine.
const agentPath = "/virtax/services/vxlet-agent/agent"

const cwdFlag = "--cwd="

// Workdir is the directory that a machine's command runs in, by what throughShim gave it.
func Workdir(run *modelpb.Run) string {
	if len(run.GetCommand()) == 1 && run.GetCommand()[0] == agentPath {
		for _, arg := range run.GetArgs() {
			if arg == "--" {
				break
			}
			if dir, is := strings.CutPrefix(arg, cwdFlag); is {
				return dir
			}
		}
	}
	return run.GetWorkdir()
}

// workdir is the container's working directory: its own, the image's or else the root.
func (b *builder) workdir() string {
	return path.Join("/", cmp.Or(b.container.WorkingDir, b.in.Image.GetWorkdir()))
}

// throughShim has the agent run the command. The agent waits for the pod's DNS and Services first, and keeps how
// the command ended, which virtax does not say. When the command is not started again, the agent holds the machine
// until the controller knows of it.
//
// It also has virtax not add the image's arguments, as it does to a command without any of its own. Kubernetes
// drops them when a pod has a command.
//
// The agent goes into the working directory too. Init cannot do it: it comes before the pod's volumes are there, and
// an image can name a directory that it does not have, which a container runtime makes.
func throughShim(command, args []string, policy corev1.RestartPolicy, messages, workdir string) (_, _ []string) {
	shim := []string{"exec", cwdFlag + workdir}
	switch policy {
	case corev1.RestartPolicyNever:
		shim = append(shim, "--hold=ended")
	case corev1.RestartPolicyOnFailure:
		shim = append(shim, "--hold=succeeded")
	}
	if messages != "" {
		shim = append(shim, "--message="+messages)
	}
	return []string{agentPath}, slices.Concat(shim, []string{"--"}, command, args)
}

func expandAll(texts []string, vars func(string) (string, bool)) []string {
	expanded := make([]string, len(texts))
	for i, text := range texts {
		expanded[i] = Expand(text, vars)
	}
	return expanded
}

// Expand replaces each $(VAR) by the variable's value. A variable that is not there stays as it is
// written, and $$ is a $ that starts no reference: $$(VAR) gives $(VAR).
func Expand(text string, vars func(string) (string, bool)) string {
	var b strings.Builder
	for i := 0; i < len(text); i++ {
		if text[i] != '$' || i+1 == len(text) {
			b.WriteByte(text[i])
			continue
		}
		switch text[i+1] {
		case '$':
			b.WriteByte('$')
			i++
		case '(':
			end := strings.IndexByte(text[i+2:], ')')
			if end < 0 {
				b.WriteString("$(")
				i++
				continue
			}
			name := text[i+2 : i+2+end]
			if value, there := vars(name); there {
				b.WriteString(value)
			} else {
				b.WriteString("$(" + name + ")")
			}
			i += 2 + end
		default:
			b.WriteByte('$')
			b.WriteByte(text[i+1])
			i++
		}
	}
	return b.String()
}

// WhenItEnds maps the pod's restartPolicy.
func WhenItEnds(policy corev1.RestartPolicy) modelpb.WhenItEnds {
	switch policy {
	case corev1.RestartPolicyNever:
		return modelpb.WhenItEnds_WHEN_IT_ENDS_STOP
	case corev1.RestartPolicyOnFailure:
		return modelpb.WhenItEnds_WHEN_IT_ENDS_RESTART_ON_FAILURE
	default: // Always, which is also what an empty policy means
		return modelpb.WhenItEnds_WHEN_IT_ENDS_RESTART
	}
}

func (b *builder) run() (*modelpb.Run, error) {
	var leaked []string
	command, args := ResolveCommand(b.container, b.in.Image, func(name string) (string, bool) {
		v, there := b.vars[name]
		if there && v.secret() {
			leaked = appendNew(leaked, name)
		}
		return v.text, there
	})
	if len(command) == 0 && len(args) == 0 {
		return nil, badConfig("no command was given, and the image says none")
	}
	for _, name := range leaked {
		b.plan.Warnings = append(b.plan.Warnings, "the command names the secret variable "+name+
			", so its value is part of the machine's command, which virtax shows")
	}
	command, args = throughShim(command, args, b.pod.Spec.RestartPolicy, b.container.TerminationMessagePath, b.workdir())
	run := &modelpb.Run{
		Command:    command,
		Args:       args,
		WhenItEnds: WhenItEnds(b.pod.Spec.RestartPolicy).Enum(),
		Workdir:    proto.String("/"), // without it, virtax takes the image's
	}
	user, err := User(b.pod, b.in.Image)
	if err != nil {
		return nil, err
	}
	if user != "" {
		run.User = proto.String(user)
	}
	if lifecycle := b.container.Lifecycle; lifecycle != nil && lifecycle.StopSignal != nil {
		run.StopSignal = proto.String(string(*lifecycle.StopSignal))
	} else if b.in.Image.GetStopSignal() != "" {
		run.StopSignal = proto.String(b.in.Image.GetStopSignal())
	}
	return run, nil
}

// User is who the container runs as, "uid", "uid:gid" or as the image says it; empty means root.
func User(pod *corev1.Pod, image *modelpb.ImageSays) (string, error) {
	var uid, gid *int64
	var nonRoot *bool
	if s := pod.Spec.SecurityContext; s != nil {
		uid, gid, nonRoot = s.RunAsUser, s.RunAsGroup, s.RunAsNonRoot
	}
	if s := pod.Spec.Containers[0].SecurityContext; s != nil {
		if s.RunAsUser != nil {
			uid = s.RunAsUser
		}
		if s.RunAsGroup != nil {
			gid = s.RunAsGroup
		}
		if s.RunAsNonRoot != nil {
			nonRoot = s.RunAsNonRoot
		}
	}
	user := image.GetUser()
	if uid != nil {
		user = strconv.FormatInt(*uid, 10)
	}
	if gid != nil {
		name, _, _ := strings.Cut(user, ":")
		if name == "" {
			name = "0"
		}
		user = name + ":" + strconv.FormatInt(*gid, 10)
	}
	if nonRoot != nil && *nonRoot {
		name, _, _ := strings.Cut(user, ":")
		number, err := strconv.ParseInt(name, 10, 64)
		switch {
		case name == "" || err == nil && number == 0:
			return "", badConfig("container has runAsNonRoot and would run as root")
		case err != nil:
			return "", badConfig("container has runAsNonRoot and image has non-numeric user (%s), cannot verify user is non-root", name)
		}
	}
	return user, nil
}
