package forkscale

import (
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"maps"
	"slices"
	"strconv"
	"strings"
)

// ObjectRef names a Secret or ConfigMap of the pod's namespace, or a file of ClusterTrustBundles, whose version is its sum.
type ObjectRef struct{ Kind, Name string }

// Inputs are what a pod gets from outside its template when it starts. A fork carries the values
// its source started with, so a point is good only while these are the same.
type Inputs struct {
	// ImageDigest is the digest of the image for the machine's platform.
	ImageDigest string
	// Env holds the variables whose values are known in the clear: those given outright, from
	// ConfigMaps and from Services. Leave out those from Secrets, which Objects covers: the hash
	// goes into a label that anyone who can list points can read, and a short secret could be
	// guessed from it.
	Env map[string]string
	// Objects gives the resourceVersion of each Secret and ConfigMap that the pod uses, as variables or
	// as files. An optional one that does not exist has an empty version, so that its creation counts
	// as a change. Files are replaced in a running machine, but an application may have read them once,
	// at its start: a fork would go on with the password from before.
	Objects map[ObjectRef]string
	// AgentVersion is that of vxlet-agent, which a fork keeps running from the point's memory.
	AgentVersion string
}

// InputsHash is the first part of the vxlet.dev/inputs-hash label: the first 16 hex characters of the
// SHA-256 of the inputs. Every string is written after its length and every map after its size, so
// two different inputs are never written the same. JSON would not do: it writes all bytes that are
// not UTF-8 as one and the same character.
func InputsHash(in Inputs) string {
	// The first string is the version of this format. A change to it makes every point invalid.
	b := appendString(nil, "vxlet-inputs-2")
	b = appendString(b, in.ImageDigest)
	b = appendCount(b, len(in.Env))
	for _, name := range slices.Sorted(maps.Keys(in.Env)) {
		b = appendString(b, name)
		b = appendString(b, in.Env[name])
	}
	b = appendCount(b, len(in.Objects))
	for _, ref := range sortedRefs(in.Objects) {
		b = appendString(b, ref.Kind)
		b = appendString(b, ref.Name)
		b = appendString(b, in.Objects[ref])
	}
	b = appendString(b, in.AgentVersion)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])[:16]
}

// Now is what a pod of a ReplicaSet would get from outside its template if it started now. The zero value is
// for when that is not known: nothing is the same as that.
type Now struct {
	// Label is the value of the vxlet.dev/inputs-hash label for a machine that is made with it: the hash,
	// and when the newest of the Services was made that the pod gets variables of, in seconds.
	Label  string
	inputs Inputs
	// before gives the inputs as they would be without the Services made after a moment.
	before func(second int64) (Inputs, error)
}

// Same says whether whoever started with the inputs of a label has all that a pod would get now, but for the
// variables of Services that were made since. No running pod has those either, and in most namespaces a new
// Service has nothing to do with most pods. One that was changed or removed does count.
func (n Now) Same(label string) bool {
	if label == "" || label == n.Label {
		return label != ""
	}
	then, second, ok := n.when(label)
	return ok && labelOf(then, second) == label
}

// when gives the inputs without the Services that were made since those of a label, and when the newest of these was.
func (n Now) when(label string) (Inputs, int64, bool) {
	_, made, dated := strings.Cut(label, "-")
	second, err := strconv.ParseInt(made, 10, 64)
	if !dated || err != nil || n.before == nil {
		return Inputs{}, 0, false
	}
	then, err := n.before(second)
	return then, second, err == nil
}

// labelOf writes the hash of inputs with the time of their newest Service. The clock is the API server's alone. A
// Service that it made in the same second, but after the inputs were read, makes them other inputs, which is safe.
func labelOf(in Inputs, second int64) string {
	return InputsHash(in) + "-" + strconv.FormatInt(second, 10)
}

// changedSince names what is another than it was, for a person, and nothing when that is not known. It gives no
// values.
func (n Now) changedSince(before Now) []string {
	was := before.inputs
	is, _, ok := n.when(before.Label)
	if !ok || before.before == nil { // of which only the label was known
		return nil
	}
	var found []string
	if was.ImageDigest != is.ImageDigest {
		found = append(found, "the image")
	}
	if was.AgentVersion != is.AgentVersion {
		found = append(found, "vxlet's agent")
	}
	for _, ref := range sortedRefs(was.Objects) {
		if was.Objects[ref] != is.Objects[ref] {
			found = append(found, "the "+ref.Kind+" "+ref.Name)
		}
	}
	if len(found) > 0 {
		return found // a variable that is another as well comes from one of these
	}
	for _, name := range slices.Sorted(maps.Keys(was.Env)) {
		if value, there := is.Env[name]; !there || value != was.Env[name] {
			return []string{"the variable " + name} // those of one Service are many
		}
	}
	return nil
}

func sortedRefs(objects map[ObjectRef]string) []ObjectRef {
	return slices.SortedFunc(maps.Keys(objects), func(a, b ObjectRef) int {
		return cmp.Or(cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.Name, b.Name))
	})
}

func appendCount(b []byte, n int) []byte { return binary.BigEndian.AppendUint64(b, uint64(n)) }

func appendString(b []byte, s string) []byte { return append(appendCount(b, len(s)), s...) }
