// Package mapping turns a pod into the virtax request that makes its machine.
//
// Everything here is a pure function: the caller gives the Kubernetes objects the pod names, and
// gets back a Plan. A plan refers to secret stores by name, because virtax gives a store its id
// only once it is made. The caller makes the stores the plan lists and then binds their ids:
//
//	plan, err := mapping.New(input)          // pure
//	ids := ensureStores(plan.Stores)         // the caller's work
//	request, err := plan.Request(ids)        // pure
//
// What Kubernetes allows and vxlet cannot do is an *Error with a reason, never a silent
// difference. What works but not quite as on a node is in Plan.Warnings.
package mapping

import (
	"encoding/json"
	"fmt"
	"maps"
	"path"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	certificatesv1 "k8s.io/api/certificates/v1"
	corev1 "k8s.io/api/core/v1"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/internal/state"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// NetName is the pod's one net device.
const NetName = "eth0"

// The reasons an Error may have. The first is the kubelet's own word for it.
const (
	ReasonConfig      = "CreateContainerConfigError"
	ReasonHostPath    = "HostPathUnsupported"
	ReasonUnsupported = "UnsupportedPodSpec"
)

// The ends of the reasons of the events about an object that a pod names and that is not there, or lacks a key. They
// are virtual-kubelet's words: Mandatory or Optional goes before them.
const (
	mandatory, optional = "Mandatory", "Optional"
	eventNoConfigMap    = "ConfigMapNotFound"
	eventNoConfigMapKey = "ConfigMapKeyNotFound"
	eventNoSecret       = "SecretNotFound"
	eventNoSecretKey    = "SecretKeyNotFound"
)

// Error says why a pod cannot be mapped. Reason and Message go into the pod's status as they are.
type Error struct {
	Reason  string
	Message string
	// Event is the reason of the event that tells of it, and empty when none needs to.
	Event string
	// Waiting is true when the pod may map later without a change to its spec, because it waits
	// for an object that is not there yet.
	Waiting bool
}

func (e *Error) Error() string { return e.Reason + ": " + e.Message }

func unsupported(format string, args ...any) *Error {
	return &Error{Reason: ReasonUnsupported, Event: ReasonUnsupported, Message: fmt.Sprintf(format, args...)}
}

func badConfig(format string, args ...any) *Error {
	return &Error{Reason: ReasonConfig, Event: ReasonConfig, Message: fmt.Sprintf(format, args...)}
}

func missing(event, format string, args ...any) *Error {
	return &Error{Reason: ReasonConfig, Event: event, Message: fmt.Sprintf(format, args...), Waiting: true}
}

// Objects are the Kubernetes objects of the pod's namespace that a pod can name, by name. One that
// is not in the map does not exist.
type Objects struct {
	ConfigMaps map[string]*corev1.ConfigMap
	Secrets    map[string]*corev1.Secret
	// Services are those of the pod's namespace, and default/kubernetes.
	Services []*corev1.Service
	// TrustBundles are those of the whole cluster. None when it does not serve them.
	TrustBundles []*certificatesv1.ClusterTrustBundle
}

// Cluster is what is the same for every pod.
type Cluster struct {
	// Name is the vxlet cluster's name.
	Name string
	// NetworkID is the virtax id of the pod network.
	NetworkID string
	NodeName  string
	// HostIP is what status.hostIP says: the kubelet relay's address.
	HostIP string
	// Domain, DNS and ServiceCIDR are the Kubernetes cluster's.
	Domain, DNS, ServiceCIDR string
}

// Input is all a plan is made from.
type Input struct {
	Pod     *corev1.Pod
	Objects Objects
	Cluster Cluster
	// Image is what the image declares; nil when it declares nothing.
	Image *modelpb.ImageSays
	// RootDisk is the id of the pod's own boot disk.
	RootDisk string
	// Beside has the image and the disk of each container besides the main one, by its name, and those of ImageVolumes.
	Beside map[string]Beside
	// ClaimDisks are the ids of the disks of the pod's PersistentVolumeClaims, by claim name.
	ClaimDisks map[string]string
	// PodIP is set only when the address was chosen before the machine is made, which a pod that
	// reads status.podIP needs. Otherwise the cluster picks one.
	PodIP string
	// AgentToken guards the agent's calls that change something.
	AgentToken string
	// InputsHash is the hash of what the pod gets from outside its template, for a pod that scales by
	// fork, and empty for any other. The machine is labelled with it, since a point of the machine is
	// good for as long as new pods have the same.
	InputsHash string
	// Loose is for the Files of a machine that a vxlet of before has made: see Loose.
	Loose bool
	// Largest is the largest worker.
	Largest Worker
}

// Beside is what a container besides the main one starts from.
type Beside struct {
	Image *modelpb.ImageSays
	// Disk is the id of a disk of its own, made from its image.
	Disk string
}

// Store is a secret store a plan needs. The caller makes it, or brings it up to date.
type Store struct {
	Name   string
	Labels state.Labels
	Data   map[string][]byte
}

// Token is a service-account token a pod's own store needs. The caller asks the API server for it,
// puts it in the entry before it makes the store, and renews it.
type Token struct {
	Entry             string
	Audience          string
	ExpirationSeconds int64
	// Expires is for the caller to note when the token that it was given ends, which can be sooner or later than it
	// asked for. All copies of a Token share it.
	Expires *time.Time `json:"-"`
}

// Skipped tells of something that is left out, such as a variable. Event is the reason of the event about it.
type Skipped struct{ Event, Message string }

// Plan is what a pod needs of virtax.
type Plan struct {
	// Stores are the stores the request refers to, by name. The pod's own, when it has one, is the
	// one named PodStore.
	Stores   []Store
	PodStore string
	// Tokens are entries of the pod's own store whose values only the API server can give.
	Tokens   []Token
	Agent    agentv1.Config
	Warnings []string
	// Skipped are the optional variables that are left out, since what they name is not there.
	Skipped []Skipped

	request *machinepb.CreateRequest
}

// builder gathers a plan.
type builder struct {
	in        Input
	pod       *corev1.Pod
	container *corev1.Container
	image     *modelpb.ImageSays // the container's
	size      *modelpb.Size
	vars      map[string]variable
	stores    map[string]*Store
	plan      *Plan
}

// New makes the plan for a pod started cold.
func New(in Input) (*Plan, error) {
	if err := Supported(in.Pod); err != nil {
		return nil, err
	}
	b := &builder{
		in:        in,
		pod:       in.Pod,
		container: &in.Pod.Spec.Containers[0],
		image:     in.Image,
		size:      Resources(in.Pod, in.Largest),
		stores:    map[string]*Store{},
		plan:      &Plan{PodStore: state.StoreName(string(in.Pod.UID))},
	}
	b.warnings()

	env, err := b.environment()
	if err != nil {
		return nil, err
	}
	if own := env["HOSTNAME"]; own != nil {
		env[agentv1.OwnHostname] = proto.CloneOf(own)
	}
	run, err := b.run()
	if err != nil {
		return nil, err
	}
	beside, err := b.beside()
	if err != nil {
		return nil, err
	}
	volumes, err := b.volumes(beside)
	if err != nil {
		return nil, err
	}
	for _, one := range beside {
		volumes.files = append(volumes.files, one.files...)
		volumes.devices = append(volumes.devices, one.device)
		b.plan.Agent.Containers = append(b.plan.Agent.Containers, one.config)
	}

	b.agentConfig(volumes)
	config, err := json.Marshal(b.plan.Agent)
	if err != nil {
		return nil, fmt.Errorf("the agent's config: %w", err)
	}

	pod := state.Pod{
		UID: string(b.pod.UID), Namespace: b.pod.Namespace, Name: b.pod.Name,
		Run: b.pod.Labels[state.LabelRun],
	}
	labels := state.ForPod(in.Cluster.Name, state.RolePod, pod)
	if in.InputsHash != "" {
		labels = labels.With(state.LabelInputsHash, in.InputsHash)
	}
	if err := labels.Validate(); err != nil {
		return nil, badConfig("the machine's labels: %v", err)
	}
	net := &modelpb.NetDevice{Name: NetName, Network: in.Cluster.NetworkID}
	if in.PodIP != "" {
		net.Address = proto.String(in.PodIP)
	}
	b.plan.request = &machinepb.CreateRequest{
		Start: &modelpb.Start{From: &modelpb.Start_Oci{Oci: &modelpb.FromOci{
			Disk: in.RootDisk,
			Size: b.size,
			Inside: &modelpb.Inside{
				Run:         run,
				Environment: &modelpb.Environment{Env: env, Files: volumes.files},
				Services: []*modelpb.UsesService{{
					Service: agentv1.ServiceName,
					Config:  proto.String(string(config)),
				}},
			},
		}}},
		Described: &modelpb.Described{
			Name:   proto.String(state.PodName(string(b.pod.UID))),
			Labels: &modelpb.Labels{Labels: labels},
		},
		Devices: append([]*modelpb.Device{{Kind: &modelpb.Device_Net{Net: net}}}, volumes.devices...),
	}
	for _, name := range slices.Sorted(maps.Keys(b.stores)) {
		b.plan.Stores = append(b.plan.Stores, *b.stores[name])
	}
	return b.plan, nil
}

// Request is the request that makes the machine, with each store's name replaced by its id.
func (p *Plan) Request(storeIDs map[string]string) (*machinepb.CreateRequest, error) {
	environment, err := p.Environment(storeIDs)
	if err != nil {
		return nil, err
	}
	request := proto.CloneOf(p.request)
	request.GetStart().GetOci().GetInside().Environment = environment
	return request, nil
}

// Environment is the pod's variables and files, with each store's name replaced by its id. Request has it
// already. A fork starts with its source's, so it is given its own afterwards, with Inside.Environment.
func (p *Plan) Environment(storeIDs map[string]string) (*modelpb.Environment, error) {
	environment := proto.CloneOf(p.request.GetStart().GetOci().GetInside().GetEnvironment())
	bind := func(ref *modelpb.SecretRef) error {
		id := storeIDs[ref.GetStore()]
		if id == "" {
			return fmt.Errorf("secret store %s has no id: it was not made", ref.GetStore())
		}
		ref.Store = id
		return nil
	}
	for _, value := range environment.GetEnv() {
		if ref := value.GetSecret(); ref != nil {
			if err := bind(ref); err != nil {
				return nil, err
			}
		}
	}
	for _, file := range environment.GetFiles() {
		if err := bind(file.GetSecret()); err != nil {
			return nil, err
		}
	}
	return environment, nil
}

// Supported refuses what vxlet cannot run, so that it fails with a reason and not by behaving
// differently.
func Supported(pod *corev1.Pod) error {
	spec := &pod.Spec
	switch {
	case len(spec.Containers) == 0:
		return unsupported("the pod has no containers")
	case spec.HostNetwork:
		return unsupported("hostNetwork is not supported: a pod is a machine of its own")
	case spec.HostPID, spec.HostIPC:
		return unsupported("hostPID and hostIPC are not supported: a pod is a machine of its own")
	case spec.OS != nil && spec.OS.Name != corev1.Linux:
		return unsupported("the pod's operating system %q is not linux", spec.OS.Name)
	}
	for _, container := range slices.Concat(spec.InitContainers, spec.Containers) {
		if len(container.VolumeDevices) > 0 {
			return unsupported("raw block volumes (volumeDevices) are not supported")
		}
		if len(container.RestartPolicyRules) > 0 {
			return unsupported("the restartPolicyRules of the container %s are not supported", container.Name)
		}
		for _, port := range container.Ports {
			if port.HostPort != 0 {
				return unsupported("hostPort %d is not supported", port.HostPort)
			}
		}
	}
	return nil
}

// warnings notes what a pod asks for that vxlet runs without.
func (b *builder) warnings() {
	warn := func(format string, args ...any) {
		b.plan.Warnings = append(b.plan.Warnings, fmt.Sprintf(format, args...))
	}
	if limit := amount(b.pod, corev1.ResourceMemory); limit != nil && uint64(limit.Value()) > b.size.GetMemory() {
		b.plan.Skipped = append(b.plan.Skipped, Skipped{"MemoryLimitCapped",
			fmt.Sprintf("The memory limit %s is more than any worker has, so the machine gets %d MiB", limit, b.size.GetMemory()/mib)})
	}
	if left := leftOut(b.pod); len(left) > 0 {
		warn("not applied: %s", strings.Join(left, ", "))
	}
}

// leftOut lists the fields that a pod sets and vxlet does nothing about, and that nothing else tells of. privileged
// and added capabilities are not among them: a process has every capability of its machine unless they are dropped.
func leftOut(pod *corev1.Pod) (fields []string) {
	note := func(is bool, format string, args ...any) {
		if is {
			fields = append(fields, fmt.Sprintf(format, args...))
		}
	}
	spec := &pod.Spec
	if s := spec.SecurityContext; s != nil {
		note(s.SELinuxOptions != nil, "securityContext.seLinuxOptions")
		note(s.SeccompProfile != nil, "securityContext.seccompProfile")
		note(s.AppArmorProfile != nil, "securityContext.appArmorProfile")
	}
	note(spec.HostUsers != nil && !*spec.HostUsers, "hostUsers")
	note(spec.ShareProcessNamespace != nil && *spec.ShareProcessNamespace, "shareProcessNamespace")
	note(spec.SetHostnameAsFQDN != nil && *spec.SetHostnameAsFQDN, "setHostnameAsFQDN")
	note(spec.RuntimeClassName != nil, "runtimeClassName")
	for _, container := range slices.Concat(spec.InitContainers, spec.Containers) {
		if s := container.SecurityContext; s != nil {
			note(s.SELinuxOptions != nil, "%s: securityContext.seLinuxOptions", container.Name)
			note(s.SeccompProfile != nil, "%s: securityContext.seccompProfile", container.Name)
			note(s.AppArmorProfile != nil, "%s: securityContext.appArmorProfile", container.Name)
			note(s.ProcMount != nil && *s.ProcMount != corev1.DefaultProcMount, "%s: securityContext.procMount", container.Name)
		}
		for _, mount := range container.VolumeMounts {
			note(mount.MountPropagation != nil && *mount.MountPropagation != corev1.MountPropagationNone, "%s: mountPropagation of %s", container.Name, mount.Name)
		}
		for name := range container.Resources.Limits {
			note(name != corev1.ResourceCPU && name != corev1.ResourceMemory, "%s: the limit of %s", container.Name, name)
		}
	}
	return fields
}

func (b *builder) agentConfig(volumes *mounts) {
	hostname := b.pod.Spec.Hostname
	if hostname == "" {
		hostname = b.pod.Name
	}
	// The kernel takes at most 63 characters of a hostname that DNS takes too; the kubelet cuts a
	// longer pod name the same way.
	hostname = cutHostname(hostname)
	was := b.plan.Agent
	config := agentv1.Config{
		Version: agentv1.ConfigVersion,
		Token:   b.in.AgentToken,
		Pod: agentv1.ConfigPod{
			Namespace: b.pod.Namespace, Name: b.pod.Name, UID: string(b.pod.UID),
			Hostname: hostname, Subdomain: b.pod.Spec.Subdomain,
		},
		Cluster: agentv1.ConfigCluster{
			Domain: b.in.Cluster.Domain, DNS: b.in.Cluster.DNS, ServiceCIDR: b.in.Cluster.ServiceCIDR,
		},
		DNS:       DNS(b.pod, b.in.Cluster),
		EmptyDirs: volumes.dirs,
		Binds:     volumes.bound,
		Loose:     volumes.inMemory,
		OnFork:    b.pod.Annotations[AnnotationOnFork],

		Containers: was.Containers,
		Main:       was.Main,

		TerminationLog: b.container.TerminationMessagePath,
		Workdir:        b.workdir(),
		Generation:     1,
	}
	if s := b.pod.Spec.SecurityContext; s != nil && s.FSGroup != nil {
		config.FSGroup = s.FSGroup
		config.FSGroupOnRootMismatch = s.FSGroupChangePolicy != nil && *s.FSGroupChangePolicy == corev1.FSGroupChangeOnRootMismatch
	}
	for _, mount := range b.container.VolumeMounts {
		switch at := path.Clean(mount.MountPath); at {
		case "/etc/hosts", "/etc/hostname", "/etc/resolv.conf":
			config.OwnFiles = append(config.OwnFiles, at)
		}
	}
	if config.Main == nil {
		config.StopSignal = b.stopSignal() // the agent ends the container's run when a probe fails
	}
	config.Sysctls = sysctls(b.pod)
	switch {
	case len(ImageVolumes(b.pod)) > 0:
		config.Version = agentv1.ConfigVersionImages
	case len(config.Sysctls) > 0:
		config.Version = agentv1.ConfigVersionSysctls
	case len(config.Containers) > 0 || config.Main != nil || config.FSGroup != nil:
		config.Version = agentv1.ConfigVersionContainers
	case len(config.Binds) > 0:
		config.Version = agentv1.ConfigVersionBinds
	}
	for _, alias := range b.pod.Spec.HostAliases {
		config.HostAliases = append(config.HostAliases, agentv1.ConfigHostAlias{IP: alias.IP, Hostnames: alias.Hostnames})
	}
	b.plan.Agent = config
}

// AnnotationOnFork is the command the agent runs in a fork once it has its new identity.
const AnnotationOnFork = "vxlet.dev/on-fork"

func cutHostname(hostname string) string {
	const most = 63
	if len(hostname) <= most {
		return hostname
	}
	hostname = hostname[:most]
	for len(hostname) > 0 && (hostname[len(hostname)-1] == '-' || hostname[len(hostname)-1] == '.') {
		hostname = hostname[:len(hostname)-1]
	}
	return hostname
}

// DNS is what goes into the pod's /etc/resolv.conf, by its dnsPolicy and dnsConfig.
func DNS(pod *corev1.Pod, cluster Cluster) agentv1.ConfigDNS {
	var dns agentv1.ConfigDNS
	switch pod.Spec.DNSPolicy {
	case corev1.DNSDefault:
		dns.UseMachine = true
	case corev1.DNSNone:
	default: // ClusterFirst, and ClusterFirstWithHostNet, which is the same without a host network.
		dns.Nameservers = []string{cluster.DNS}
		dns.Search = []string{pod.Namespace + ".svc." + cluster.Domain, "svc." + cluster.Domain, cluster.Domain}
		dns.Options = []string{"ndots:5"}
	}
	more := pod.Spec.DNSConfig
	if more == nil {
		return dns
	}
	dns.Nameservers = appendNew(dns.Nameservers, more.Nameservers...)
	dns.Search = appendNew(dns.Search, more.Searches...)
	for _, option := range more.Options {
		text := option.Name
		if option.Value != nil {
			text += ":" + *option.Value
		}
		// An option given again replaces the one of its name.
		dns.Options = slices.DeleteFunc(dns.Options, func(old string) bool { return optionName(old) == option.Name })
		dns.Options = append(dns.Options, text)
	}
	return dns
}

func optionName(option string) string {
	for i := range len(option) {
		if option[i] == ':' {
			return option[:i]
		}
	}
	return option
}

func appendNew(list []string, more ...string) []string {
	for _, one := range more {
		if !slices.Contains(list, one) {
			list = append(list, one)
		}
	}
	return list
}

// SecretStore is the store of a Secret, which every pod that names it shares.
func SecretStore(cluster string, secret *corev1.Secret) Store {
	return Store{
		Name:   state.StoreName(string(secret.UID)),
		Labels: state.ForObject(cluster, secret.Namespace, "Secret", secret.Name),
		Data:   secret.Data,
	}
}

// ConfigMapStore is the store of a ConfigMap.
func ConfigMapStore(cluster string, configMap *corev1.ConfigMap) Store {
	return Store{
		Name:   state.StoreName(string(configMap.UID)),
		Labels: state.ForObject(cluster, configMap.Namespace, "ConfigMap", configMap.Name),
		Data:   configMapData(configMap),
	}
}

// add lists a store in the plan, and gives its name.
func (b *builder) add(store Store) string {
	if b.stores[store.Name] == nil {
		b.stores[store.Name] = &store
	}
	return store.Name
}

func (b *builder) secretStore(secret *corev1.Secret) string {
	return b.add(SecretStore(b.in.Cluster.Name, secret))
}

func (b *builder) configMapStore(configMap *corev1.ConfigMap) string {
	return b.add(ConfigMapStore(b.in.Cluster.Name, configMap))
}

func configMapData(configMap *corev1.ConfigMap) map[string][]byte {
	data := make(map[string][]byte, len(configMap.Data)+len(configMap.BinaryData))
	for key, value := range configMap.Data {
		data[key] = []byte(value)
	}
	maps.Copy(data, configMap.BinaryData)
	return data
}

// podEntry puts a value made for this pod alone in the pod's own store.
func (b *builder) podEntry(entry string, value []byte) *modelpb.SecretRef {
	name := b.plan.PodStore
	store := b.stores[name]
	if store == nil {
		store = &Store{
			Name: name,
			Labels: state.ForPod(b.in.Cluster.Name, state.RoleSecret, state.Pod{
				UID: string(b.pod.UID), Namespace: b.pod.Namespace, Name: b.pod.Name,
				Run: b.pod.Labels[state.LabelRun],
			}),
			Data: map[string][]byte{},
		}
		b.stores[name] = store
	}
	store.Data[entry] = value
	return &modelpb.SecretRef{Store: name, Name: entry}
}
