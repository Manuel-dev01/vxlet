package mapping

import (
	"maps"
	"path"
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/internal/state"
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

// volumes works out the files init writes, the disks it mounts and the directories the agent makes.
func (b *builder) volumes() ([]*modelpb.SecretFile, []*modelpb.Device, []agentv1.ConfigEmptyDir, error) {
	volumes := map[string]*corev1.Volume{}
	contents := map[string][]content{}
	for i := range b.pod.Spec.Volumes {
		volume := &b.pod.Spec.Volumes[i]
		volumes[volume.Name] = volume
		files, err := b.contents(volume)
		if err != nil {
			return nil, nil, nil, err
		}
		contents[volume.Name] = files
	}

	var files []*modelpb.SecretFile
	var devices []*modelpb.Device
	var dirs []agentv1.ConfigEmptyDir
	mounted := map[string]bool{}
	for _, mount := range b.container.VolumeMounts {
		volume := volumes[mount.Name]
		if volume == nil {
			return nil, nil, nil, badConfig("volume mount %q names no volume of the pod", mount.Name)
		}
		if !path.IsAbs(mount.MountPath) {
			return nil, nil, nil, unsupported("the mount path %q is not absolute", mount.MountPath)
		}
		subPath, err := b.subPath(mount)
		if err != nil {
			return nil, nil, nil, err
		}
		again := mounted[mount.Name]
		mounted[mount.Name] = true

		claim := ClaimName(b.pod, volume)
		switch {
		case volume.EmptyDir != nil:
			if again {
				return nil, nil, nil, unsupported("the emptyDir volume %q is mounted at two paths", mount.Name)
			}
			dir := agentv1.ConfigEmptyDir{
				Path:   path.Clean(mount.MountPath),
				Memory: volume.EmptyDir.Medium == corev1.StorageMediumMemory,
			}
			if limit := volume.EmptyDir.SizeLimit; limit != nil {
				dir.SizeBytes = limit.Value()
				if !dir.Memory && dir.SizeBytes > 0 {
					b.plan.Warnings = append(b.plan.Warnings, "the sizeLimit of the emptyDir volume "+mount.Name+" is not applied: it is on the pod's root disk")
				}
			}
			dirs = append(dirs, dir)
		case claim != "":
			if again {
				return nil, nil, nil, unsupported("the volume %q is mounted at two paths", mount.Name)
			}
			if subPath != "" {
				return nil, nil, nil, unsupported("subPath on the persistent volume %q is not supported", mount.Name)
			}
			disk := b.in.ClaimDisks[claim]
			if disk == "" {
				return nil, nil, nil, missing("", "persistentvolumeclaim %q has no disk yet", claim)
			}
			if mount.ReadOnly || volume.PersistentVolumeClaim != nil && volume.PersistentVolumeClaim.ReadOnly {
				b.plan.Warnings = append(b.plan.Warnings, "the volume "+mount.Name+" can be written: readOnly is not applied to disks")
			}
			devices = append(devices, &modelpb.Device{Kind: &modelpb.Device_Block{Block: &modelpb.BlockDevice{
				Name: "vol-" + mount.Name, Disk: disk, MountAt: proto.String(path.Clean(mount.MountPath)),
			}}})
		default:
			placed, err := place(contents[mount.Name], mount, subPath)
			if err != nil {
				return nil, nil, nil, err
			}
			files = append(files, placed...)
		}
	}
	return files, devices, dirs, nil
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
	case volume.EmptyDir != nil, volume.PersistentVolumeClaim != nil, volume.Ephemeral != nil:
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
// have its labels or annotations. A variable keeps the value that its container started with.
func Changing(pod *corev1.Pod) map[string][]byte {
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
	b.plan.Tokens = append(b.plan.Tokens, Token{Entry: entry, Audience: source.Audience, ExpirationSeconds: seconds})
	return []content{{clean, b.podEntry(entry, nil), mode}}
}
