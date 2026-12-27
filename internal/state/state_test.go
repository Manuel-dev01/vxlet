package state

import (
	"errors"
	"fmt"
	"maps"
	"strings"
	"testing"
)

const uid = "6F1c2d3e-4a5b-4c6d-8e7f-0123456789ab"

func TestUID12(t *testing.T) {
	for _, c := range []struct{ name, uid, want string }{
		{"dashes and case removed", uid, "6f1c2d3e4a5b"},
		{"no dashes", "6f1c2d3e4a5b4c6d8e7f0123456789ab", "6f1c2d3e4a5b"},
		{"exactly 12", "6f1c2d3e4a5b", "6f1c2d3e4a5b"},
		{"too short is hashed", "abc", "ba7816bf8f01"},
		{"not hex is hashed", "static-pod-uid-of-some-kind", UID12("static-pod-uid-of-some-kind")},
	} {
		t.Run(c.name, func(t *testing.T) {
			got := UID12(c.uid)
			if got != c.want {
				t.Errorf("UID12(%q) = %q, want %q", c.uid, got, c.want)
			}
			if len(got) != 12 || !isHex(got) {
				t.Errorf("UID12(%q) = %q, not 12 hex characters", c.uid, got)
			}
		})
	}
	if UID12("static-a") == UID12("static-b") {
		t.Error("two different UIDs have the same short form")
	}
}

func TestNamesRoundTrip(t *testing.T) {
	image, err := ImageName("sha256:" + strings.Repeat("0123456789abcdef", 4))
	if err != nil {
		t.Fatal(err)
	}
	const id = "6f1c2d3e4a5b"
	for _, c := range []struct {
		got, want string
		parsed    Name
	}{
		{PodName(uid), "p-" + id, Name{Kind: KindPodMachine, ID: id}},
		{RootName(uid), "root-" + id, Name{Kind: KindRootDisk, ID: id}},
		{ReadyPointName(uid, "5d9c7f8b6"), "rp-" + id + "-5d9c7f8b6", Name{Kind: KindReadyPoint, ID: id, TemplateHash: "5d9c7f8b6"}},
		{VolumeName(uid), "pvc-" + id, Name{Kind: KindVolume, ID: id}},
		{SnapshotName(uid), "snap-" + id, Name{Kind: KindSnapshot, ID: id}},
		{StoreName(uid), "sec-" + id, Name{Kind: KindStore, ID: id}},
		{image, "img-0123456789ab", Name{Kind: KindImageDisk, ID: "0123456789ab"}},
	} {
		t.Run(c.want, func(t *testing.T) {
			if c.got != c.want {
				t.Fatalf("name = %q, want %q", c.got, c.want)
			}
			parsed, err := ParseName(c.got)
			if err != nil || parsed != c.parsed {
				t.Errorf("ParseName(%q) = %+v, %v; want %+v", c.got, parsed, err, c.parsed)
			}
		})
	}
}

func TestPublicPortName(t *testing.T) {
	if got := PublicPortName(uid, "tcp", 30080); got != "svc-6f1c2d3e4a5b-tcp-30080" {
		t.Errorf("the name is %q", got)
	}
}

func TestParseNameRefuses(t *testing.T) {
	for _, name := range []string{
		"", "p-", "p-short", "p-6f1c2d3e4a5bff", "p-6f1c2d3e4a5z", "web-6f1c2d3e4a5b",
		"rp-6f1c2d3e4a5b", "rp-6f1c2d3e4a5b-", "k3s-dev", "vxlet-dev", "P-6f1c2d3e4a5b",
	} {
		if parsed, err := ParseName(name); !errors.Is(err, ErrNotOurs) {
			t.Errorf("ParseName(%q) = %+v, %v; want ErrNotOurs", name, parsed, err)
		}
	}
}

func TestImageNameRefuses(t *testing.T) {
	for _, digest := range []string{"", "nginx:1.27", "sha256:abc", "sha512:" + strings.Repeat("a", 64), "sha256:" + strings.Repeat("G", 64)} {
		if name, err := ImageName(digest); err == nil {
			t.Errorf("ImageName(%q) = %q, want an error", digest, name)
		}
	}
}

func TestLabelSets(t *testing.T) {
	pod := Pod{UID: uid, Namespace: "default", Name: "web-1"}
	for _, c := range []struct {
		name string
		got  Labels
		want Labels
	}{
		{"pod", ForPod("dev", RolePod, pod), Labels{
			"vxlet.dev/cluster": "dev", "vxlet.dev/role": "pod", "vxlet.dev/pod-uid": uid,
			"vxlet.dev/namespace": "default", "vxlet.dev/pod": "web-1",
		}},
		{"pod store of a run", ForPod("dev", RoleSecret, Pod{UID: uid, Namespace: "default", Name: "web-1", Run: "r7"}), Labels{
			"vxlet.dev/cluster": "dev", "vxlet.dev/role": "secret", "vxlet.dev/pod-uid": uid,
			"vxlet.dev/namespace": "default", "vxlet.dev/pod": "web-1", "vxlet.dev/run": "r7",
		}},
		{"ready-point", ForReadyPoint("dev", "default", uid, "5d9c7", "aa11"), Labels{
			"vxlet.dev/cluster": "dev", "vxlet.dev/role": "ready-point", "vxlet.dev/namespace": "default",
			"vxlet.dev/rs-uid": uid, "vxlet.dev/template-hash": "5d9c7", "vxlet.dev/inputs-hash": "aa11",
		}},
		{"public port", ForPublicPort("dev", "vxlet", "default", "web", uid), Labels{
			"vxlet.dev/cluster": "dev", "vxlet.dev/role": "public-port", "vxlet.dev/node": "vxlet",
			"vxlet.dev/namespace": "default", "vxlet.dev/service": "web", "vxlet.dev/service-uid": uid,
		}},
		{"object", ForObject("dev", "default", "ConfigMap", "app"), Labels{
			"vxlet.dev/cluster": "dev", "vxlet.dev/role": "secret", "vxlet.dev/namespace": "default",
			"vxlet.dev/object": "configmap.app",
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			if !maps.Equal(c.got, c.want) {
				t.Errorf("got %v, want %v", c.got, c.want)
			}
			if err := c.got.Validate(); err != nil {
				t.Errorf("the set is over a limit: %v", err)
			}
		})
	}
}

func TestWithLeavesTheSetAlone(t *testing.T) {
	base := ForCluster("dev", RolePod)
	more := base.With(LabelForkedFrom, "web-0")
	if _, there := base[LabelForkedFrom]; there || more[LabelForkedFrom] != "web-0" || len(more) != 3 {
		t.Errorf("base %v, more %v", base, more)
	}
}

func TestValidate(t *testing.T) {
	many := func(n int) Labels {
		labels := Labels{}
		for i := range n {
			labels[fmt.Sprint("k", i)] = "v"
		}
		return labels
	}
	for _, c := range []struct {
		name   string
		labels Labels
		ok     bool
	}{
		{"none", nil, true},
		{"64 labels", many(64), true},
		{"65 labels", many(65), false},
		{"key of 63", Labels{strings.Repeat("k", 63): ""}, true},
		{"key of 64", Labels{strings.Repeat("k", 64): ""}, false},
		{"empty key", Labels{"": "v"}, false},
		{"value of 255", Labels{"k": strings.Repeat("v", 255)}, true},
		{"value of 256", Labels{"k": strings.Repeat("v", 256)}, false},
		// A pod's name may be as long as 253, which still fits.
		{"longest pod name", ForPod("dev", RolePod, Pod{UID: uid, Namespace: strings.Repeat("n", 63), Name: strings.Repeat("p", 253)}), true},
	} {
		t.Run(c.name, func(t *testing.T) {
			if err := c.labels.Validate(); (err == nil) != c.ok {
				t.Errorf("Validate() = %v, want ok=%v", err, c.ok)
			}
		})
	}
}
