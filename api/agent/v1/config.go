package agentv1

// ServiceName is the guest service's name in cluster.toml and in a machine's UsesService.
const ServiceName = "vxlet-agent"

// ConfigVersion is the version of Config that this code writes and reads.
const ConfigVersion = 1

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
	// EmptyDirs are the directories the agent makes before the main command starts.
	EmptyDirs []ConfigEmptyDir `json:"emptyDirs,omitempty"`
	// TerminationLog is the file that the main command may leave a last word in. The agent makes it.
	TerminationLog string `json:"terminationLog,omitempty"`
	// Workdir is the main command's working directory. The agent makes it when neither the image nor a volume has
	// it. When it is given, the command runs through the agent, which then knows whether it has started.
	Workdir string `json:"workdir,omitempty"`
	// OnFork is the vxlet.dev/on-fork command.
	OnFork string `json:"onFork,omitempty"`
	// Generation counts the identities a machine's memory has had: 1 for a pod started cold, and
	// one more for each fork.
	Generation uint64 `json:"generation"`
	// Debug is for the spikes and tests. The controller never sets it.
	Debug *ConfigDebug `json:"debug,omitempty"`
}

// PodIPHere stands for the pod's address in the variables and arguments of its command. The machine is asked for
// before it has an address, so the agent puts the address there when it starts the command.
const PodIPHere = "{vxlet.dev/pod-ip}"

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

// ConfigEmptyDir is an emptyDir volume of the pod.
type ConfigEmptyDir struct {
	Path string `json:"path"`
	// Memory asks for a tmpfs, of at most SizeBytes when that is not 0.
	Memory    bool  `json:"memory,omitempty"`
	SizeBytes int64 `json:"sizeBytes,omitempty"`
}

// ConfigDebug makes the agent slow on purpose, to see what waits for it.
type ConfigDebug struct {
	// HookDelayMS is added to every hook.
	HookDelayMS int `json:"hookDelayMs,omitempty"`
}
