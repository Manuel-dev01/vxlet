package mapping

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	certificatesv1 "k8s.io/api/certificates/v1"
	corev1 "k8s.io/api/core/v1"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/internal/state"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// defaultTokenSeconds is how long a projected token lives unless the pod says so.
const defaultTokenSeconds = 3600

// content is one file of a Secret, ConfigMap, downward API or projected volume, at a path inside
// the volume.
type content struct {
	path string
	ref  *modelpb.SecretRef
	mode int32
}

// mounts is what a pod's volumes come to: the files init writes, the disks it mounts, the directories the agent
// makes, and what the agent mounts from one place at another.
type mounts struct {
	// loose has the files of the main container right where it has their volumes: see Loose.
	loose   bool
	files   []*modelpb.SecretFile
	devices []*modelpb.Device
	dirs    []agentv1.ConfigEmptyDir
	bound   []agentv1.ConfigBind
	// inMemory is where the files of volumes are in directories that are the main container's own otherwise.
	inMemory []string
}

// placed is a mount of a container with its subPath worked out.
type placed struct {
	corev1.VolumeMount
	sub string
	// in is the container that has it, and nil for the main one.
	in *beside
}

// mountsOf are the container's mounts, by volume.
func (b *builder) mountsOf(volumes map[string]*corev1.Volume, in *beside) ([]placed, error) {
	var all []placed
	for _, mount := range b.container.VolumeMounts {
		if volumes[mount.Name] == nil {
			return nil, badConfig("volume mount %q names no volume of the pod", mount.Name)
		}
		if !path.IsAbs(mount.MountPath) {
			return nil, unsupported("the mount path %q is not absolute", mount.MountPath)
		}
		sub, err := b.subPath(mount)
		if err != nil {
			return nil, err
		}
		if sub == "." {
			sub = ""
		}
		mount.MountPath = path.Clean(mount.MountPath)
		all = append(all, placed{mount, sub, in})
	}
	return all, nil
}

// volumes works out the pod's mounts. An emptyDir or a disk that only the main container has, whole, once and to
// write, is mounted right there. Any other is in agentv1.VolumesDir, and the agent binds it to its places.
func (b *builder) volumes(others []*beside) (*mounts, error) {
	volumes := map[string]*corev1.Volume{}
	contents := map[string][]content{}
	for i := range b.pod.Spec.Volumes {
		volume := &b.pod.Spec.Volumes[i]
		volumes[volume.Name] = volume
		files, err := b.contents(volume)
		if err != nil {
			return nil, err
		}
		contents[volume.Name] = files
	}

	all, err := b.mountsOf(volumes, nil)
	if err != nil {
		return nil, err
	}
	for _, one := range others {
		more, err := one.mountsOf(volumes, one)
		if err != nil {
			return nil, err
		}
		all = append(all, more...)
	}
	of := map[string][]placed{}
	var names []string    // of the volumes, in the order in which the containers have them
	var overlaid []string // where the agent mounts something in the machine, which hides what init wrote there
	var files []string    // those of them that can only be read
	m := &mounts{loose: b.in.Loose}
	for _, mount := range all {
		if of[mount.Name] == nil {
			names = append(names, mount.Name)
		}
		of[mount.Name] = append(of[mount.Name], mount)
		if mount.in != nil {
			continue
		}
		if volumes[mount.Name].EmptyDir != nil || ClaimName(b.pod, volumes[mount.Name]) != "" {
			overlaid = append(overlaid, mount.MountPath)
		} else if volumes[mount.Name].Image != nil {
			if mount.MountPath != "/etc/hosts" && m.hides(mount.MountPath) {
				return nil, unsupported("the image volume %q at %s would hide what the pod's machine needs itself", mount.Name, mount.MountPath)
			}
			overlaid, files = append(overlaid, mount.MountPath), append(files, mount.MountPath)
		} else if m.binds(mount) {
			overlaid, files = append(overlaid, mount.MountPath), append(files, mount.MountPath)
		}
	}

	for _, name := range names {
		volume, at := volumes[name], of[name]
		claim, image := ClaimName(b.pod, volume), volume.Image != nil
		if volume.EmptyDir == nil && claim == "" && !image {
			if err := m.placeAll(name, contents[name], at, overlaid); err != nil {
				return nil, err
			}
			continue
		}

		readOnly := image || volume.PersistentVolumeClaim != nil && volume.PersistentVolumeClaim.ReadOnly
		where := at[0].MountPath
		grouped := claim != "" && b.pod.Spec.SecurityContext != nil && b.pod.Spec.SecurityContext.FSGroup != nil // by the agent, who knows binds alone
		if len(at) > 1 || at[0].in != nil || at[0].sub != "" || at[0].ReadOnly || readOnly || grouped || m.within(files, where) {
			where = agentv1.VolumesDir + "/" + name
			for _, mount := range at {
				if err := m.bind(mount.in, agentv1.ConfigBind{
					Path: mount.MountPath, From: where, SubPath: mount.sub, Disk: claim != "" || image, Image: image, ReadOnly: readOnly || mount.ReadOnly,
				}); err != nil {
					return nil, err
				}
			}
		}
		if claim != "" {
			disk := b.in.ClaimDisks[claim]
			if disk == "" {
				return nil, missing("", "persistentvolumeclaim %q has no disk yet", claim)
			}
			m.devices = append(m.devices, &modelpb.Device{Kind: &modelpb.Device_Block{Block: &modelpb.BlockDevice{
				Name: "vol-" + name, Disk: disk, MountAt: proto.String(where),
			}}})
			continue
		}
		if image {
			disk := b.in.Beside[imageVolume+name].Disk
			if disk == "" {
				return nil, fmt.Errorf("the image volume %s has no disk", name)
			}
			nth := slices.IndexFunc(ImageVolumes(b.pod), func(one *corev1.Container) bool { return one.Name == imageVolume+name })
			m.devices = append(m.devices, &modelpb.Device{Kind: &modelpb.Device_Block{Block: &modelpb.BlockDevice{
				Name: fmt.Sprint(ImageBlock, nth), Disk: disk, MountAt: proto.String(where),
			}}})
			continue
		}
		dir := agentv1.ConfigEmptyDir{Path: where, Memory: volume.EmptyDir.Medium == corev1.StorageMediumMemory}
		if limit := volume.EmptyDir.SizeLimit; limit != nil {
			dir.SizeBytes = limit.Value()
			if !dir.Memory && dir.SizeBytes > 0 {
				b.plan.Warnings = append(b.plan.Warnings, "the sizeLimit of the emptyDir volume "+name+" is not applied: it is on the pod's root disk")
			}
		}
		m.dirs = append(m.dirs, dir)
	}
	if s := b.pod.Spec.SecurityContext; s != nil && s.FSGroup != nil {
		// As the kubelet does it: the files are the group's too, whatever the mode that was asked for.
		for _, file := range m.files {
			file.User = proto.String("0:" + strconv.FormatInt(*s.FSGroup, 10))
			file.Mode = proto.Uint32(file.GetMode() | 0o440)
		}
	}
	return m, nil
}

func (m *mounts) bind(in *beside, bind agentv1.ConfigBind) error {
	if in != nil {
		in.config.Binds = append(in.config.Binds, bind)
		return nil
	}
	switch bind.Path {
	case "/", "/run", "/var/run":
		// Init and the agent have their own files at /run.
		return unsupported("a volume at %s of the pod's first container can only be mounted whole, once and to write", bind.Path)
	}
	m.bound = append(m.bound, bind)
	return nil
}

// Loose says whether the files of a machine's volumes are where the main container has the volumes, and not mounted
// there. A vxlet of before made machines so. It is their Input.Loose for as long as they are there.
func Loose(machine *clusterpb.Placed) bool {
	config, _ := AgentConfig(machine)
	binds := slices.Clone(config.Binds)
	for _, one := range config.Containers {
		binds = append(binds, one.Binds...)
	}
	return !slices.ContainsFunc(binds, func(bind agentv1.ConfigBind) bool { return strings.HasPrefix(bind.From, agentv1.FilesDir+"/") })
}

// binds says whether the main container has a volume of files as a mount, as it does in Kubernetes. A part of one
// (subPath) is written right there, and so is a volume over what init and the agent need themselves.
func (m *mounts) binds(mount placed) bool {
	return !m.loose && mount.sub == "" && !m.hides(mount.MountPath)
}

// hides says whether a mount of the main container would be over what init and the agent need themselves.
func (m *mounts) hides(at string) bool {
	return slices.ContainsFunc([]string{"/etc/hosts", "/run/vxlet", agentv1.VolumesDir, AgentPath, "/dev/null", "/proc/self", "/sys/fs"}, func(needed string) bool {
		return at == needed || m.within([]string{at}, needed)
	})
}

// within says whether a path is inside one of some directories. In most images /var/run is a link to /run.
func (m *mounts) within(dirs []string, at string) bool {
	real := func(path string) string {
		if rest, is := strings.CutPrefix(path+"/", "/var/run/"); is && !m.loose {
			return "/run/" + rest
		}
		return strings.TrimSuffix(path, "/") + "/"
	}
	return slices.ContainsFunc(dirs, func(dir string) bool { return real(at) != real(dir) && strings.HasPrefix(real(at), real(dir)) })
}

// isIn says whether a path is one of some directories or in it.
func isIn(dirs []string, at string) bool {
	return slices.ContainsFunc(dirs, func(dir string) bool { return at == dir || strings.HasPrefix(at, dir+"/") })
}

// filesOf is the directory in FilesDir of what the main container has at a path. It does not go by the volume's name:
// the API server gives the volume of the token another one in each pod, and a fork has its source's mounts.
func filesOf(at string) string {
	sum := sha256.Sum256([]byte(at))
	return agentv1.FilesDir + "/main/" + hex.EncodeToString(sum[:])[:20]
}

// placeAll puts the files of a volume where the containers have them. The main container has a copy for each of its
// mounts. The others share one.
func (m *mounts) placeAll(name string, contents []content, at []placed, overlaid []string) error {
	shared := agentv1.FilesDir + "/beside/" + name
	if m.loose {
		shared = agentv1.VolumesDir + "/" + name + "/all"
	}
	made := false
	for i, mount := range at {
		if mount.in == nil && m.binds(mount) {
			from := filesOf(mount.MountPath)
			files, err := place(contents, corev1.VolumeMount{Name: name, MountPath: from}, "")
			if err != nil {
				return err
			}
			m.files = append(m.files, files...)
			if err := m.bind(nil, agentv1.ConfigBind{Path: mount.MountPath, From: from, ReadOnly: true}); err != nil {
				return err
			}
			continue
		}
		if mount.in == nil {
			if err := m.place(contents, mount, i, overlaid); err != nil {
				return err
			}
			continue
		}
		if mount.sub != "" && !slices.ContainsFunc(contents, func(one content) bool {
			return one.path == mount.sub || strings.HasPrefix(one.path, mount.sub+"/")
		}) {
			return badConfig("the subPath %q is not in volume %q", mount.sub, name)
		}
		if !made {
			made = true
			files, err := place(contents, corev1.VolumeMount{Name: name, MountPath: shared}, "")
			if err != nil {
				return err
			}
			m.files = append(m.files, files...)
		}
		if err := m.bind(mount.in, agentv1.ConfigBind{Path: mount.MountPath, From: shared, SubPath: mount.sub, ReadOnly: true}); err != nil {
			return err
		}
	}
	return nil
}

// place puts the files of a volume where a mount has them. Inside a volume that the agent mounts they would be hidden,
// so there the agent mounts them too.
func (m *mounts) place(contents []content, mount placed, nth int, overlaid []string) error {
	if m.within(overlaid, mount.MountPath) && (len(contents) > 0 || mount.sub == "") { // it may get files later
		bind := agentv1.ConfigBind{Path: mount.MountPath, From: filesOf(mount.MountPath), ReadOnly: true}
		if m.loose {
			bind.From = agentv1.VolumesDir + "/" + mount.Name + "/" + strconv.Itoa(nth)
		}
		if slices.ContainsFunc(contents, func(one content) bool { return one.path == mount.sub }) {
			// One file, which is bound as a file.
			bind.SubPath = "file"
			mount.MountPath = bind.From + "/file"
		} else {
			mount.MountPath = bind.From
		}
		if err := m.bind(nil, bind); err != nil {
			return err
		}
	} else if at := path.Clean(mount.MountPath); isIn([]string{"/tmp", "/run", "/var/run"}, at) && !slices.Contains(m.inMemory, at) {
		m.inMemory = append(m.inMemory, at)
	}
	files, err := place(contents, mount.VolumeMount, mount.sub)
	m.files = append(m.files, files...)
	return err
}

// ClaimName is the PersistentVolumeClaim behind a volume of a pod; empty when there is none.
func ClaimName(pod *corev1.Pod, volume *corev1.Volume) string {
	switch {
	case volume.PersistentVolumeClaim != nil:
		return volume.PersistentVolumeClaim.ClaimName
	case volume.Ephemeral != nil:
		return pod.Name + "-" + volume.Name
	}
	return ""
}

func (b *builder) subPath(mount corev1.VolumeMount) (string, error) {
	sub := mount.SubPath
	if mount.SubPathExpr != "" {
		unknown := ""
		sub = Expand(mount.SubPathExpr, func(name string) (string, bool) {
			v, there := b.vars[name]
			if !there {
				unknown = name
			}
			return v.text, there
		})
		if unknown != "" {
			return "", badConfig("subPathExpr of volume mount %q names the variable %s, which is not set", mount.Name, unknown)
		}
	}
	if sub == "" {
		return "", nil
	}
	if path.IsAbs(sub) || slices.Contains(strings.Split(sub, "/"), "..") {
		return "", badConfig("the subPath %q of volume mount %q leaves the volume", sub, mount.Name)
	}
	return path.Clean(sub), nil
}

// place puts a volume's files where the mount has them. With a subPath only the file of that name
// is there, at the mount path itself, or the files below it when it is a directory.
func place(contents []content, mount corev1.VolumeMount, subPath string) ([]*modelpb.SecretFile, error) {
	var files []*modelpb.SecretFile
	for _, one := range contents {
		at := path.Join(mount.MountPath, one.path)
		if subPath != "" && subPath != "." {
			rest, below := strings.CutPrefix(one.path, subPath+"/")
			switch {
			case one.path == subPath:
				at = path.Clean(mount.MountPath)
			case below:
				at = path.Join(mount.MountPath, rest)
			default:
				continue
			}
		}
		files = append(files, &modelpb.SecretFile{Path: at, Secret: proto.CloneOf(one.ref), Mode: proto.Uint32(uint32(one.mode))})
	}
	if subPath != "" && len(files) == 0 {
		return nil, badConfig("the subPath %q is not in volume %q", subPath, mount.Name)
	}
	return files, nil
}

// contents are the files of a volume; none for a volume that is a disk or a directory.
func (b *builder) contents(volume *corev1.Volume) ([]content, error) {
	switch {
	case volume.EmptyDir != nil, volume.PersistentVolumeClaim != nil, volume.Ephemeral != nil, volume.Image != nil:
		return nil, nil
	case volume.HostPath != nil:
		return nil, &Error{Reason: ReasonHostPath, Event: ReasonHostPath, Message: "volume " + volume.Name + " is a hostPath, and a pod is a machine of its own with no host to share"}
	case volume.Secret != nil:
		return b.secretFiles(volume.Secret.SecretName, volume.Secret.Optional, volume.Secret.Items, mode(volume.Secret.DefaultMode))
	case volume.ConfigMap != nil:
		return b.configMapFiles(volume.ConfigMap.Name, volume.ConfigMap.Optional, volume.ConfigMap.Items, mode(volume.ConfigMap.DefaultMode))
	case volume.DownwardAPI != nil:
		return b.downwardFiles(volume.Name, volume.DownwardAPI.Items, mode(volume.DownwardAPI.DefaultMode))
	case volume.Projected != nil:
		return b.projectedFiles(volume)
	}
	return nil, unsupported("volume %q is of a kind that is not supported", volume.Name)
}

func mode(given *int32) int32 {
	if given == nil {
		return 0o644
	}
	return *given
}

func (b *builder) secretFiles(name string, optional *bool, items []corev1.KeyToPath, mode int32) ([]content, error) {
	secret, err := b.secret(name, optional)
	if err != nil || secret == nil {
		return nil, err
	}
	return keyFiles("Secret", name, b.secretStore(secret), secret.Data, items, isTrue(optional), mode)
}

func (b *builder) configMapFiles(name string, optional *bool, items []corev1.KeyToPath, mode int32) ([]content, error) {
	configMap, err := b.configMap(name, optional)
	if err != nil || configMap == nil {
		return nil, err
	}
	return keyFiles("ConfigMap", name, b.configMapStore(configMap), configMapData(configMap), items, isTrue(optional), mode)
}

// keyFiles are the files of an object's keys: all of them, or those the items name.
func keyFiles(kind, name, store string, data map[string][]byte, items []corev1.KeyToPath, optional bool, mode int32) ([]content, error) {
	if len(items) == 0 {
		for _, key := range slices.Sorted(maps.Keys(data)) {
			items = append(items, corev1.KeyToPath{Key: key, Path: key})
		}
	}
	var files []content
	for _, item := range items {
		if _, there := data[item.Key]; !there {
			if optional {
				continue
			}
			return nil, missing(mandatory+kind+"KeyNotFound", "references non-existent key %s in %s %s", item.Key, kind, name)
		}
		one := content{path.Clean(item.Path), &modelpb.SecretRef{Store: store, Name: item.Key}, mode}
		if item.Mode != nil {
			one.mode = *item.Mode
		}
		files = append(files, one)
	}
	return files, nil
}

func (b *builder) downwardFiles(volume string, items []corev1.DownwardAPIVolumeFile, mode int32) ([]content, error) {
	var files []content
	for _, item := range items {
		var value string
		var err error
		switch {
		case item.FieldRef != nil:
			value, err = b.field(item.FieldRef.FieldPath)
		case item.ResourceFieldRef != nil:
			value, err = b.resourceField(item.ResourceFieldRef)
		default:
			err = badConfig("the downward API file %q of volume %q names no field", item.Path, volume)
		}
		if err != nil {
			return nil, err
		}
		clean := path.Clean(item.Path)
		one := content{clean, b.podEntry(entryName("file."+volume, clean), []byte(value)), mode}
		if item.Mode != nil {
			one.mode = *item.Mode
		}
		files = append(files, one)
	}
	return files, nil
}

// projectedFiles are the files of a projected volume, such as the kube-api-access volume every pod
// is given. When two sources have a file at one path, the later one is kept.
func (b *builder) projectedFiles(volume *corev1.Volume) ([]content, error) {
	mode := mode(volume.Projected.DefaultMode)
	var files []content
	for _, source := range volume.Projected.Sources {
		var more []content
		var err error
		switch {
		case source.Secret != nil:
			more, err = b.secretFiles(source.Secret.Name, source.Secret.Optional, source.Secret.Items, mode)
		case source.ConfigMap != nil:
			more, err = b.configMapFiles(source.ConfigMap.Name, source.ConfigMap.Optional, source.ConfigMap.Items, mode)
		case source.DownwardAPI != nil:
			more, err = b.downwardFiles(volume.Name, source.DownwardAPI.Items, mode)
		case source.ServiceAccountToken != nil:
			more = b.tokenFile(volume.Name, source.ServiceAccountToken, mode)
		case source.ClusterTrustBundle != nil:
			more, err = b.bundleFile(volume.Name, source.ClusterTrustBundle, mode)
		default:
			err = unsupported("volume %q projects a source that is not supported", volume.Name)
		}
		if err != nil {
			return nil, err
		}
		for _, one := range more {
			files = slices.DeleteFunc(files, func(old content) bool { return old.path == one.path })
			files = append(files, one)
		}
	}
	return files, nil
}

// Changing are the entries of a pod's own store that change while it runs: the files of its volumes that
// have its labels or annotations, or the certificates of ClusterTrustBundles. A variable keeps the value that its
// container started with, and a file whose bundles are gone what it has.
func Changing(pod *corev1.Pod, bundles []*certificatesv1.ClusterTrustBundle) map[string][]byte {
	plan := &Plan{PodStore: state.StoreName(string(pod.UID))}
	b := &builder{pod: pod, stores: map[string]*Store{}, plan: plan}
	add := func(volume string, items []corev1.DownwardAPIVolumeFile) {
		for _, item := range items {
			if item.FieldRef == nil {
				continue
			}
			if of := item.FieldRef.FieldPath; strings.HasPrefix(of, "metadata.labels") || strings.HasPrefix(of, "metadata.annotations") {
				_, _ = b.downwardFiles(volume, []corev1.DownwardAPIVolumeFile{item}, 0) // one that is wrong has kept the pod from being made
			}
		}
	}
	for _, volume := range pod.Spec.Volumes {
		if volume.DownwardAPI != nil {
			add(volume.Name, volume.DownwardAPI.Items)
		}
		if volume.Projected != nil {
			for _, source := range volume.Projected.Sources {
				if source.DownwardAPI != nil {
					add(volume.Name, source.DownwardAPI.Items)
				}
			}
		}
	}
	b.in.Objects.TrustBundles = bundles
	for _, source := range bundleSources(pod) {
		_, _ = b.bundleFile(source.volume, source.ClusterTrustBundleProjection, 0)
	}
	if own := b.stores[plan.PodStore]; own != nil {
		return own.Data
	}
	return nil
}

// Tokens are the service-account tokens a pod's own store needs, as in its Plan. Renewing them takes
// nothing else of the plan.
func Tokens(pod *corev1.Pod) []Token {
	b := &builder{pod: pod, stores: map[string]*Store{}, plan: &Plan{PodStore: state.StoreName(string(pod.UID))}}
	for _, volume := range pod.Spec.Volumes {
		if volume.Projected == nil {
			continue
		}
		for _, source := range volume.Projected.Sources {
			if source.ServiceAccountToken != nil {
				b.tokenFile(volume.Name, source.ServiceAccountToken, 0)
			}
		}
	}
	return b.plan.Tokens
}

// tokenFile asks for a service-account token. Only the API server can give it, so its entry stays
// empty here and is listed in Plan.Tokens.
func (b *builder) tokenFile(volume string, source *corev1.ServiceAccountTokenProjection, mode int32) []content {
	seconds := int64(defaultTokenSeconds)
	if source.ExpirationSeconds != nil {
		seconds = *source.ExpirationSeconds
	}
	clean := path.Clean(source.Path)
	entry := entryName("token."+volume, clean)
	b.plan.Tokens = append(b.plan.Tokens, Token{Entry: entry, Audience: source.Audience, ExpirationSeconds: seconds, Expires: new(time.Time)})
	return []content{{clean, b.podEntry(entry, nil), mode}}
}
