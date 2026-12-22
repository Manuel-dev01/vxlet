package forkscale

import (
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"maps"
	"slices"
)

// ObjectRef names a Secret or ConfigMap of the pod's namespace.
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
	// Objects gives the resourceVersion of each Secret and ConfigMap that env or envFrom uses. Give
	// an optional one that does not exist with an empty version, so that its creation counts as a
	// change. Leave out those used only as files: files are replaced in a running machine.
	Objects map[ObjectRef]string
	// AgentVersion is that of vxlet-agent, which a fork keeps running from the point's memory.
	AgentVersion string
}

// InputsHash is the value of the vxlet.dev/inputs-hash label: the first 16 hex characters of the
// SHA-256 of the inputs. Every string is written after its length and every map after its size, so
// two different inputs are never written the same. JSON would not do: it writes all bytes that are
// not UTF-8 as one and the same character.
func InputsHash(in Inputs) string {
	// The first string is the version of this format. A change to it makes every point invalid.
	b := appendString(nil, "vxlet-inputs-1")
	b = appendString(b, in.ImageDigest)
	b = appendCount(b, len(in.Env))
	for _, name := range slices.Sorted(maps.Keys(in.Env)) {
		b = appendString(b, name)
		b = appendString(b, in.Env[name])
	}
	b = appendCount(b, len(in.Objects))
	refs := slices.SortedFunc(maps.Keys(in.Objects), func(a, b ObjectRef) int {
		return cmp.Or(cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.Name, b.Name))
	})
	for _, ref := range refs {
		b = appendString(b, ref.Kind)
		b = appendString(b, ref.Name)
		b = appendString(b, in.Objects[ref])
	}
	b = appendString(b, in.AgentVersion)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])[:16]
}

func appendCount(b []byte, n int) []byte { return binary.BigEndian.AppendUint64(b, uint64(n)) }

func appendString(b []byte, s string) []byte { return append(appendCount(b, len(s)), s...) }
