package mapping

import (
	"cmp"
	"path"
	"slices"
	"strconv"
	"strings"

	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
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

// AgentPath is where the worker puts the agent in a pod's machine.
const AgentPath = "/virtax/services/vxlet-agent/agent"

const cwdFlag = "--cwd="

// Workdir is the directory that a machine's command runs in, by what throughShim gave it.
func Workdir(run *modelpb.Run) string {
	if len(run.GetCommand()) == 1 && run.GetCommand()[0] == AgentPath {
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
	return path.Join("/", cmp.Or(b.container.WorkingDir, b.image.GetWorkdir()))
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
func throughShim(command, args []string, policy corev1.RestartPolicy, messages, workdir string, managed bool) (_, _ []string) {
	shim := []string{"exec", cwdFlag + workdir}
	switch policy {
	case corev1.RestartPolicyNever:
		shim = append(shim, "--hold=ended")
	case corev1.RestartPolicyOnFailure:
		shim = append(shim, "--hold=succeeded")
	}
	if managed {
		shim = append(shim, "--managed")
	}
	if messages != "" {
		shim = append(shim, "--message="+messages)
	}
	return []string{AgentPath}, slices.Concat(shim, []string{"--"}, command, args)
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

// command is what the container runs, with its variables put in.
func (b *builder) command() (command, args []string, err error) {
	var leaked []string
	command, args = ResolveCommand(b.container, b.image, func(name string) (string, bool) {
		v, there := b.vars[name]
		if there && v.secret() {
			leaked = appendNew(leaked, name)
		}
		return v.text, there
	})
	if len(command) == 0 && len(args) == 0 {
		return nil, nil, badConfig("no command was given, and the image says none")
	}
	for _, name := range leaked {
		b.plan.Warnings = append(b.plan.Warnings, "the command names the secret variable "+name+
			", so its value is part of the machine's command, which virtax shows")
	}
	return command, args, nil
}

// stopSignal is the container's own, the image's, or empty.
func (b *builder) stopSignal() string {
	if lifecycle := b.container.Lifecycle; lifecycle != nil && lifecycle.StopSignal != nil {
		return string(*lifecycle.StopSignal)
	}
	return b.image.GetStopSignal()
}

func (b *builder) run() (*modelpb.Run, error) {
	command, args, err := b.command()
	if err != nil {
		return nil, err
	}
	user, err := User(b.pod, b.container, b.image)
	if err != nil {
		return nil, err
	}
	b.plan.Agent.Main = b.managed(user)
	policy := restartPolicy(b.pod, b.container)
	command, args = throughShim(command, args, policy, b.container.TerminationMessagePath, b.workdir(), b.plan.Agent.Main != nil)
	run := &modelpb.Run{
		Command:    command,
		Args:       args,
		WhenItEnds: WhenItEnds(policy).Enum(),
		Workdir:    proto.String("/"), // without it, virtax takes the image's
	}
	if b.plan.Agent.Main != nil {
		user = "0:0" // the shim changes to the container's
	}
	if user != "" {
		run.User = proto.String(user)
	}
	if signal := b.stopSignal(); signal != "" {
		run.StopSignal = proto.String(signal)
	}
	return run, nil
}

// managed is what the agent's shim does for the main container, and nil when virtax's init does all that it needs.
func (b *builder) managed(user string) *agentv1.ConfigContainer {
	config := &agentv1.ConfigContainer{Name: b.container.Name}
	b.secure(config)
	config.Stdin, config.StdinOnce, config.TTY = b.container.Stdin, b.container.StdinOnce, b.container.TTY
	// Init gives a command neither an input nor a terminal. With settings of the kernel the command must not start before the agent has made them, which only a managed one waits
	// for without end.
	if !config.ReadOnlyRoot && !config.NoNewPrivileges && len(config.Groups) == 0 && len(config.DropCapabilities) == 0 &&
		len(sysctls(b.pod)) == 0 && !config.Stdin && !config.TTY {
		return nil
	}
	config.User, config.StopSignal = user, b.stopSignal()
	config.TerminationLog, config.Workdir = b.container.TerminationMessagePath, b.workdir()
	return config
}

// secure takes over the container's security context, but for its user.
func (b *builder) secure(config *agentv1.ConfigContainer) {
	if s := b.pod.Spec.SecurityContext; s != nil {
		config.Groups = slices.Clone(s.SupplementalGroups)
		if s.FSGroup != nil {
			config.Groups = append(config.Groups, *s.FSGroup)
		}
	}
	s := b.container.SecurityContext
	if s == nil {
		return
	}
	config.ReadOnlyRoot = isTrue(s.ReadOnlyRootFilesystem)
	config.NoNewPrivileges = s.AllowPrivilegeEscalation != nil && !*s.AllowPrivilegeEscalation
	if s.Capabilities != nil && !isTrue(s.Privileged) {
		for _, one := range s.Capabilities.Drop {
			config.DropCapabilities = append(config.DropCapabilities, string(one))
		}
		if len(config.DropCapabilities) > 0 {
			for _, one := range s.Capabilities.Add {
				config.KeepCapabilities = append(config.KeepCapabilities, string(one))
			}
		}
	}
}

// restartPolicy is the container's own, or else the pod's.
func restartPolicy(pod *corev1.Pod, container *corev1.Container) corev1.RestartPolicy {
	if container.RestartPolicy != nil {
		return corev1.RestartPolicy(*container.RestartPolicy)
	}
	return pod.Spec.RestartPolicy
}

// User is who the container runs as, "uid", "uid:gid" or as the image says it; empty means root.
func User(pod *corev1.Pod, container *corev1.Container, image *modelpb.ImageSays) (string, error) {
	var uid, gid *int64
	var nonRoot *bool
	if s := pod.Spec.SecurityContext; s != nil {
		uid, gid, nonRoot = s.RunAsUser, s.RunAsGroup, s.RunAsNonRoot
	}
	if s := container.SecurityContext; s != nil {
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
