package agentv1

// ServiceName is the guest service's name in cluster.toml and in a machine's UsesService.
const ServiceName = "vxlet-agent"

// ConfigVersion is the version of Config that this code writes and reads. A pod that needs what an agent of before
// does not know has a later one, so that such an agent refuses it and does not leave it out.
const (
	ConfigVersion           = 1
	ConfigVersionBinds      = 2
	ConfigVersionContainers = 3 // Containers or Main
	ConfigVersionSysctls    = 4 // Sysctls
	ConfigVersionImages     = 5 // ConfigBind.Image
)

// VolumesDir has the volumes that a pod does not simply have whole and at one place. They are at their places by
// Binds.
const VolumesDir = "/var/lib/vxlet/volumes"

// FilesDir has the files of Secrets, ConfigMaps and the like, which are at their places by Binds as well. It is in memory,
// so that no secret gets on a disk.
const FilesDir = "/run/vxlet/volumes"

// Config is the JSON the controller puts in a machine's UsesService.config. Init hands it to the
// agent when the agent starts, and again whenever it changes.
type Config struct {
	Version int           `json:"v"`
	Token   string        `json:"token"`
	Pod     ConfigPod     `json:"pod"`
	Cluster ConfigCluster `json:"cluster"`
	DNS     ConfigDNS     `json:"dns"`
	// HostAliases are the pod's extra lines for /etc/hosts.
	HostAliases []ConfigHostAlias `json:"hostAliases,omitempty"`
	// OwnFiles are those of /etc/hosts, /etc/hostname and /etc/resolv.conf at which the main container has a volume of
	// the pod. The agent leaves them alone, as a container runtime does.
	OwnFiles []string `json:"ownFiles,omitempty"`
	// EmptyDirs are the directories the agent makes before the main command starts.
	EmptyDirs []ConfigEmptyDir `json:"emptyDirs,omitempty"`
	// Binds are the places where volumes in VolumesDir and FilesDir are mounted. They are made after the volumes.
	Binds []ConfigBind `json:"binds,omitempty"`
	// FSGroup is the group that emptyDirs and disks are given to, as the kubelet does it for fsGroup. With
	// FSGroupOnRootMismatch, a volume whose top directory is right already is left as it is.
	FSGroup               *int64 `json:"fsGroup,omitempty"`
	FSGroupOnRootMismatch bool   `json:"fsGroupOnRootMismatch,omitempty"`
	// TerminationLog is the file that the main command may leave a last word in. The agent makes it.
	TerminationLog string `json:"terminationLog,omitempty"`
	// Workdir is the main command's working directory. The agent makes it when neither the image nor a volume has
	// it. When it is given, the command runs through the agent, which then knows whether it has started.
	Workdir string `json:"workdir,omitempty"`
	// Sysctls are settings of the kernel, which the agent makes in this order before any container starts.
	Sysctls []ConfigSysctl `json:"sysctls,omitempty"`
	// OnFork is the vxlet.dev/on-fork command.
	OnFork string `json:"onFork,omitempty"`
	// Containers are the pod's containers besides the main one, which is the machine's command. Those of kind init and
	// sidecar come first, in the pod's order. The agent runs them.
	Containers []ConfigContainer `json:"containers,omitempty"`
	// Ephemeral are the containers that were added to the running pod, for kubectl debug. Each starts as soon as it is
	// here, whatever the others do, runs once and never again, and the pod's end does not wait for it. An agent from
	// before it (PodStatus.ephemeral) leaves them out without a word, so the version does not say whether there are any.
	Ephemeral []ConfigContainer `json:"ephemeral,omitempty"`
	// Main has the agent's shim run the main command with what virtax's init cannot do. Its Command, Env, Binds,
	// Restart and Root stay empty: they come from the machine, which then runs "agent exec --managed" as root. Without
	// it, init has set the user already.
	Main *ConfigContainer `json:"main,omitempty"`
	// StopSignal is the main container's when there is no Main, for an end that the agent sees to, and not init.
	StopSignal string `json:"stopSignal,omitempty"`
	// Loose are the places in or around /tmp and /run where init writes files of a volume among others, without a mount.
	// They stay when the main container is started again.
	Loose []string `json:"loose,omitempty"`
	// Generation counts the identities a machine's memory has had: 1 for a pod started cold, and
	// one more for each fork.
	Generation uint64 `json:"generation"`
	// Debug is for the spikes and tests. The controller never sets it.
	Debug *ConfigDebug `json:"debug,omitempty"`
}

// PodIPHere stands for the pod's address in the variables and arguments of its command. The machine is asked for
// before it has an address, so the agent puts the address there when it starts the command.
const PodIPHere = "{vxlet.dev/pod-ip}"

// OwnHostname is a variable of the machine with the value of the pod's own variable HOSTNAME, where it has one. Virtax's
// init gives the main command the machine's name in HOSTNAME, whatever the pod says, and the agent's shim puts that right.
const OwnHostname = "VXLET_HOSTNAME"

// ConfigPod is who the pod is.
type ConfigPod struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
	UID       string `json:"uid"`
	Hostname  string `json:"hostname"`
	Subdomain string `json:"subdomain,omitempty"`
}

// ConfigCluster is what the agent has to know of the Kubernetes cluster.
type ConfigCluster struct {
	Domain      string `json:"domain"`
	DNS         string `json:"dns"`
	ServiceCIDR string `json:"serviceCIDR"`
}

// ConfigDNS is what goes into /etc/resolv.conf. With UseMachine set the agent leaves the machine's
// own file as it is, and only adds what else is given.
type ConfigDNS struct {
	UseMachine  bool     `json:"useMachine,omitempty"`
	Nameservers []string `json:"nameservers,omitempty"`
	Search      []string `json:"search,omitempty"`
	Options     []string `json:"options,omitempty"`
}

// ConfigHostAlias is one address and its names.
type ConfigHostAlias struct {
	IP        string   `json:"ip"`
	Hostnames []string `json:"hostnames"`
}

// ConfigSysctl is one setting of the kernel. Name has dots between its parts, as in net.ipv4.tcp_fin_timeout. A slash
// stands for a dot that belongs to a part.
type ConfigSysctl struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

// ConfigEmptyDir is an emptyDir volume of the pod.
type ConfigEmptyDir struct {
	Path string `json:"path"`
	// Memory asks for a tmpfs, of at most SizeBytes when that is not 0.
	Memory    bool  `json:"memory,omitempty"`
	SizeBytes int64 `json:"sizeBytes,omitempty"`
}

// ConfigBind puts a volume, or a part of it, at a place where the pod has it.
type ConfigBind struct {
	Path string `json:"path"`
	// From is the volume's directory, and SubPath what of it is mounted. A SubPath that is not there is made, as a
	// directory.
	From    string `json:"from"`
	SubPath string `json:"subPath,omitempty"`
	// Disk says that From is a disk's mount, which there is nothing to bind without.
	Disk bool `json:"disk,omitempty"`
	// Image says besides that the disk was made from the image of an image volume. A SubPath has to be in it then, and
	// its files do not get the pod's group.
	Image    bool `json:"image,omitempty"`
	ReadOnly bool `json:"readOnly,omitempty"`
}

// ContainersDir has a directory for each container besides the main one, by its name. Its root file system is at
// ContainerRoot: a disk made from its image, which init mounts there.
const ContainersDir = "/var/lib/vxlet/containers"

// ContainerRoot is where a container's root file system is mounted in the machine.
func ContainerRoot(name string) string { return ContainersDir + "/" + name + "/root" }

// The kinds of ConfigContainer. As in Kubernetes, each init container has to end well before the next one starts, a
// sidecar only has to have started, and the main container and the others of kind app start together after them. Those
// of Config.Ephemeral are ephemeral.
const (
	KindInit      = "init"
	KindSidecar   = "sidecar"
	KindApp       = "app"
	KindEphemeral = "ephemeral"
)

// When a container is started again. A sidecar always is, and an init container that failed is unless it says never.
const (
	RestartAlways    = "always"
	RestartOnFailure = "onFailure"
	RestartNever     = "never"
)

// ConfigContainer is a container that the agent runs, or how it runs the main one.
type ConfigContainer struct {
	Name string `json:"name"`
	Kind string `json:"kind,omitempty"`
	// Command is the command with its arguments, whole. PodIPHere in it, and in Env, is the pod's address.
	Command []string          `json:"command,omitempty"`
	Env     map[string]string `json:"env,omitempty"`
	// SecretEnv are the variables whose values are secret, each with the file in the machine that has the value.
	// The container starts only once they are there.
	SecretEnv map[string]string `json:"secretEnv,omitempty"`
	// Workdir is made when it is missing.
	Workdir string `json:"workdir,omitempty"`
	// User is "uid", "uid:gid" or names of the image's /etc/passwd and /etc/group; empty is root. Groups are what it
	// has besides, and besides those that /etc/group gives it.
	User   string  `json:"user,omitempty"`
	Groups []int64 `json:"groups,omitempty"`
	// StopSignal is a name such as SIGQUIT; empty is SIGTERM.
	StopSignal string `json:"stopSignal,omitempty"`
	// TerminationLog is the file, in the container, for its last word.
	TerminationLog string `json:"terminationLog,omitempty"`
	Restart        string `json:"restart,omitempty"`
	// AwaitsStart has what comes after a sidecar wait for the controller's Started.
	AwaitsStart bool `json:"awaitsStart,omitempty"`
	// Binds are the volumes it has. Path is in the container, and From in the machine.
	Binds []ConfigBind `json:"binds,omitempty"`
	// ReadOnlyRoot leaves only the volumes, /dev, /proc and the termination log to write to.
	ReadOnlyRoot bool `json:"readOnlyRoot,omitempty"`
	// DropCapabilities are taken from it, such as NET_RAW; ALL is every one. A container has all to begin with, since
	// the machine is its boundary, and KeepCapabilities are those that it keeps of the ones dropped.
	DropCapabilities []string `json:"dropCapabilities,omitempty"`
	KeepCapabilities []string `json:"keepCapabilities,omitempty"`
	NoNewPrivileges  bool     `json:"noNewPrivileges,omitempty"`
	// Stdin keeps an input open for who attaches (CommandAttach), and StdinOnce closes it when the first one who had it
	// goes. TTY gives the command a terminal. An older agent does not know them, and the input is empty.
	Stdin     bool `json:"stdin,omitempty"`
	StdinOnce bool `json:"stdinOnce,omitempty"`
	TTY       bool `json:"tty,omitempty"`
	// MemoryBytes and CPUMillis are its limits; 0 is none of its own.
	MemoryBytes int64 `json:"memoryBytes,omitempty"`
	CPUMillis   int64 `json:"cpuMillis,omitempty"`
}

// The agent's program also does what the controller asks for with virtax's Exec, as root:
//
//	agent enter --container=NAME [--cwd=DIR] -- COMMAND ARGS...
//
// runs a command in a container, as its user, in its directory unless another one is given, with its variables and
// those that Exec gives. It exits with the command's code, or like a shell with 126 or 127. For the main container it
// is needed only with Config.Main.
//
//	agent logs --container=NAME [--run=N] [--tail=N] [--follow]
//
// writes the log of a container that is not the main one, each line as "TIME STREAM TAG TEXT": the time in RFC 3339
// with nanoseconds, stdout or stderr, and F, or P for a line that goes on in the next one. This is the kubelet's own
// format. N is 0 for the newest run and -1 for the one before. With --follow it goes on until the container has
// ended for good.
//
//	agent attach --container=NAME [--stdin]
//
// connects its outputs, and with --stdin its input, with the run that goes on of a container with Stdin or TTY, the main
// one too. It ends when the run does, with 0.
const (
	CommandEnter  = "enter"
	CommandLogs   = "logs"
	CommandAttach = "attach"
)

// ConfigDebug makes the agent slow on purpose, to see what waits for it.
type ConfigDebug struct {
	// HookDelayMS is added to every hook.
	HookDelayMS int `json:"hookDelayMs,omitempty"`
}
