// Package state holds the names and labels of every virtax object vxlet makes.
//
// Labels are the source of truth: after a crash the controller finds its objects by label and
// carries on from what it finds. Names are for people and are not unique in virtax, so a name is
// never trusted without its labels.
package state

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"strings"
)

// The label keys. See the conventions for which object carries which.
const (
	LabelCluster      = "vxlet.dev/cluster"
	LabelRole         = "vxlet.dev/role"
	LabelPodUID       = "vxlet.dev/pod-uid"
	LabelNamespace    = "vxlet.dev/namespace"
	LabelPod          = "vxlet.dev/pod"
	LabelRSUID        = "vxlet.dev/rs-uid"
	LabelTemplateHash = "vxlet.dev/template-hash"
	LabelInputsHash   = "vxlet.dev/inputs-hash"
	LabelForkedFrom   = "vxlet.dev/forked-from"
	LabelCSIName      = "vxlet.dev/csi-name"
	LabelCSISource    = "vxlet.dev/csi-source" // what a volume or snapshot is a copy of: "volume:<disk>" or "snapshot:<disk>"
	LabelCSISize      = "vxlet.dev/csi-size"   // the bytes a volume was asked for with
	LabelObject       = "vxlet.dev/object"
	LabelRun          = "vxlet.dev/run"
	LabelNode         = "vxlet.dev/node" // of a ready-point: the Kubernetes node whose pods it is for. Of a public port: the one whose vxlet has it
	LabelImage        = "vxlet.dev/image"
	LabelImageDigest  = "vxlet.dev/image-digest"
	// LabelPoint is on a fork's root disk and machine: the id of the point they were made from. A root
	// disk without it is a copy of the image, and must not be given to a fork, whose memory expects the
	// files of its point.
	LabelPoint = "vxlet.dev/point"
	// LabelPodFork is on a point that one pod starts from and no ReplicaSet: that pod's name. Its LabelPodUID is that
	// pod's too, and its LabelPod is the name of the pod it was captured from.
	LabelPodFork = "vxlet.dev/pod-fork"
	// LabelSourceUID is on such a point too: the UID of the pod it was captured from, whose own secret store it refers
	// to.
	LabelSourceUID = "vxlet.dev/source-uid"
	// LabelService and LabelServiceUID are on a public port: the name and the UID of the Service that it is for.
	LabelService    = "vxlet.dev/service"
	LabelServiceUID = "vxlet.dev/service-uid"
	// LabelDepth is on such a point and on the machine made from it: how many forks lie between that and a machine
	// that started cold.
	LabelDepth = "vxlet.dev/depth"
)

// Role says what an object is for: the value of LabelRole.
type Role string

// The roles.
const (
	RolePod        Role = "pod"
	RoleReadyPoint Role = "ready-point"
	RoleImage      Role = "image"
	RoleVolume     Role = "volume"
	RoleSnapshot   Role = "snapshot"
	RoleK3s        Role = "k3s"
	RoleGateway    Role = "gateway"
	RoleSecret     Role = "secret"
	RolePublicPort Role = "public-port"
)

// The name prefixes.
const (
	prefixPod        = "p-"
	prefixRoot       = "root-"
	prefixImage      = "img-"
	prefixReadyPoint = "rp-"
	prefixPodPoint   = "fp-"
	prefixVolume     = "pvc-"
	prefixSnapshot   = "snap-"
	prefixStore      = "sec-"
	prefixPublicPort = "svc-"
)

const shortLen = 12

// UID12 is the short form of a Kubernetes UID used in names: its first 12 hex characters, with the
// dashes left out. A UID that is not hexadecimal, which the API server never makes, is hashed, so
// that every UID has a short form and the same one each time.
func UID12(uid string) string {
	short := strings.ToLower(strings.ReplaceAll(uid, "-", ""))
	if len(short) < shortLen || !isHex(short[:shortLen]) {
		sum := sha256.Sum256([]byte(uid))
		short = hex.EncodeToString(sum[:])
	}
	return short[:shortLen]
}

func isHex(s string) bool {
	for _, c := range s {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// NetworkName is the pod network of a vxlet cluster.
func NetworkName(cluster string) string { return "vxlet-" + cluster }

// K3sName is the machine the k3s server runs in, and K3sDataName its data disk.
func K3sName(cluster string) string { return "k3s-" + cluster }

// K3sDataName is the data disk of the k3s server.
func K3sDataName(cluster string) string { return "k3s-data-" + cluster }

// GatewayName is the scale-to-zero activator's machine.
func GatewayName(cluster string) string { return "gw-" + cluster }

// PodName is the machine of a pod.
func PodName(podUID string) string { return prefixPod + UID12(podUID) }

// RootName is the boot disk of a pod.
func RootName(podUID string) string { return prefixRoot + UID12(podUID) }

// ReadyPointName is the ready-point of a ReplicaSet at one template hash.
func ReadyPointName(rsUID, templateHash string) string {
	return prefixReadyPoint + UID12(rsUID) + "-" + templateHash
}

// PodPointName is the point that a single pod starts from, by that pod's UID.
func PodPointName(podUID string) string { return prefixPodPoint + UID12(podUID) }

// VolumeName is the disk of a PersistentVolumeClaim, by the claim's UID.
func VolumeName(claimUID string) string { return prefixVolume + UID12(claimUID) }

// SnapshotName is the disk of a volume snapshot.
func SnapshotName(uid string) string { return prefixSnapshot + UID12(uid) }

// StoreName is the secret store of a Kubernetes Secret or ConfigMap, or of a pod's own generated
// files, by the UID of that object.
func StoreName(uid string) string { return prefixStore + UID12(uid) }

// PublicPortName is a public port of a Service, by the Service's UID, "tcp" or "udp" and the port's number.
func PublicPortName(serviceUID, protocol string, number uint32) string {
	return fmt.Sprintf("%s%s-%s-%d", prefixPublicPort, UID12(serviceUID), protocol, number)
}

// ImageName is the cached disk of an image, by its platform manifest digest ("sha256:…").
func ImageName(digest string) (string, error) {
	algorithm, sum, ok := strings.Cut(digest, ":")
	if !ok || algorithm != "sha256" || len(sum) != 64 || !isHex(sum) {
		return "", fmt.Errorf("%q is not a sha256 image digest", digest)
	}
	return prefixImage + sum[:shortLen], nil
}

// Kind is what a name says its object is.
type Kind string

// The kinds of name.
const (
	KindPodMachine Kind = "pod-machine"
	KindRootDisk   Kind = "root-disk"
	KindImageDisk  Kind = "image-disk"
	KindReadyPoint Kind = "ready-point"
	KindPodPoint   Kind = "pod-point"
	KindVolume     Kind = "volume"
	KindSnapshot   Kind = "snapshot"
	KindStore      Kind = "store"
)

// Name is a parsed object name.
type Name struct {
	Kind Kind
	// ID is the 12 hex characters of the UID or the image digest.
	ID string
	// TemplateHash is set for a ready-point.
	TemplateHash string
}

// ErrNotOurs says that a name has none of the forms vxlet gives.
var ErrNotOurs = errors.New("not a vxlet name")

// ParseName reads a name one of the functions above made. It says what the name claims; the
// object's labels say what is true.
func ParseName(name string) (Name, error) {
	for _, form := range []struct {
		prefix string
		kind   Kind
	}{
		{prefixPod, KindPodMachine},
		{prefixRoot, KindRootDisk},
		{prefixImage, KindImageDisk},
		{prefixReadyPoint, KindReadyPoint},
		{prefixPodPoint, KindPodPoint},
		{prefixVolume, KindVolume},
		{prefixSnapshot, KindSnapshot},
		{prefixStore, KindStore},
	} {
		rest, ok := strings.CutPrefix(name, form.prefix)
		if !ok {
			continue
		}
		parsed := Name{Kind: form.kind, ID: rest}
		if form.kind == KindReadyPoint {
			parsed.ID, parsed.TemplateHash, ok = strings.Cut(rest, "-")
			if !ok || parsed.TemplateHash == "" {
				break
			}
		}
		if len(parsed.ID) != shortLen || !isHex(parsed.ID) {
			break
		}
		return parsed, nil
	}
	return Name{}, fmt.Errorf("%w: %q", ErrNotOurs, name)
}

// Labels is a set of virtax labels.
type Labels map[string]string

// Pod is what the labels of a pod's objects are made from.
type Pod struct {
	UID, Namespace, Name string
	// Run is the pod's own vxlet.dev/run label, copied to every object made for it, so that a test
	// run can be cleaned up by label.
	Run string
}

// ForCluster is the smallest set that marks an object as vxlet's.
func ForCluster(cluster string, role Role) Labels {
	return Labels{LabelCluster: cluster, LabelRole: string(role)}
}

// ForPod labels an object that belongs to one pod: its machine (RolePod), its root disk (RolePod)
// or its own secret store (RoleSecret).
func ForPod(cluster string, role Role, pod Pod) Labels {
	labels := ForCluster(cluster, role)
	labels[LabelPodUID] = pod.UID
	labels[LabelNamespace] = pod.Namespace
	labels[LabelPod] = pod.Name
	if pod.Run != "" {
		labels[LabelRun] = pod.Run
	}
	return labels
}

// ForReadyPoint labels a ReplicaSet's ready-point.
func ForReadyPoint(cluster, namespace, rsUID, templateHash, inputsHash string) Labels {
	labels := ForCluster(cluster, RoleReadyPoint)
	labels[LabelNamespace] = namespace
	labels[LabelRSUID] = rsUID
	labels[LabelTemplateHash] = templateHash
	labels[LabelInputsHash] = inputsHash
	return labels
}

// ForPublicPort labels a public port of a Service that the vxlet of a node holds.
func ForPublicPort(cluster, node, namespace, service, serviceUID string) Labels {
	labels := ForCluster(cluster, RolePublicPort)
	labels[LabelNode] = node
	labels[LabelNamespace] = namespace
	labels[LabelService] = service
	labels[LabelServiceUID] = serviceUID
	return labels
}

// ForObject labels the secret store of a Kubernetes object. The kind is written in lower case.
func ForObject(cluster, namespace, kind, name string) Labels {
	labels := ForCluster(cluster, RoleSecret)
	labels[LabelNamespace] = namespace
	labels[LabelObject] = strings.ToLower(kind) + "." + name
	return labels
}

// With is the set with one more label. The set itself stays as it is.
func (l Labels) With(key, value string) Labels {
	more := maps.Clone(l)
	if more == nil {
		more = Labels{}
	}
	more[key] = value
	return more
}

// The limits virtax puts on labels.
const (
	maxLabels     = 64
	maxLabelKey   = 63
	maxLabelValue = 255
)

// Validate finds the labels virtax would refuse with OverLimit, and names the one at fault, which
// virtax's answer does not.
func (l Labels) Validate() error {
	if len(l) > maxLabels {
		return fmt.Errorf("%d labels, and virtax takes at most %d", len(l), maxLabels)
	}
	var errs []error
	for key, value := range l {
		if key == "" || len(key) > maxLabelKey {
			errs = append(errs, fmt.Errorf("label key %q is empty or longer than %d bytes", key, maxLabelKey))
		}
		if len(value) > maxLabelValue {
			errs = append(errs, fmt.Errorf("the value of label %q is longer than %d bytes", key, maxLabelValue))
		}
	}
	return errors.Join(errs...)
}
