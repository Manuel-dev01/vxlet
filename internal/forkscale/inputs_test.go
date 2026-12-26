package forkscale

import (
	"fmt"
	"testing"
)

func inputs(change func(*Inputs)) Inputs {
	in := Inputs{
		ImageDigest:  "sha256:aa",
		Env:          map[string]string{"A": "1", "B": "2"},
		Objects:      map[ObjectRef]string{{"ConfigMap", "web"}: "10", {"Secret", "web"}: "11"},
		AgentVersion: "v1",
	}
	if change != nil {
		change(&in)
	}
	return in
}

func TestInputsHash(t *testing.T) {
	// Worked out apart from this code, from the format its comment describes. If this has to change,
	// so does the format's version, and every point in every cluster is captured again.
	const want = "8df7d9c055cd34a9"
	if got := InputsHash(inputs(nil)); got != want {
		t.Errorf("InputsHash = %q, want %q", got, want)
	}

	// Each of these differs from all the others.
	seen := map[string]string{}
	for _, c := range []struct {
		name   string
		change func(*Inputs)
	}{
		{"as it is", nil},
		{"digest", func(in *Inputs) { in.ImageDigest = "sha256:ab" }},
		{"agent version", func(in *Inputs) { in.AgentVersion = "v2" }},
		{"env value", func(in *Inputs) { in.Env["A"] = "3" }},
		{"env name", func(in *Inputs) { delete(in.Env, "A"); in.Env["C"] = "1" }},
		{"env values swapped", func(in *Inputs) { in.Env["A"], in.Env["B"] = "2", "1" }},
		{"one variable more", func(in *Inputs) { in.Env["C"] = "" }},
		{"ConfigMap version", func(in *Inputs) { in.Objects[ObjectRef{"ConfigMap", "web"}] = "12" }},
		{"Secret version", func(in *Inputs) { in.Objects[ObjectRef{"Secret", "web"}] = "12" }},
		{"versions swapped", func(in *Inputs) {
			in.Objects[ObjectRef{"ConfigMap", "web"}], in.Objects[ObjectRef{"Secret", "web"}] = "11", "10"
		}},
		{"an optional object that is not there", func(in *Inputs) { in.Objects[ObjectRef{"Secret", "more"}] = "" }},
		{"one value that looks like two variables", func(in *Inputs) { in.Env = map[string]string{"A": "1\x00B\x002"} }},
		{"one name that looks like two variables", func(in *Inputs) { in.Env = map[string]string{"A=1,B": "2"} }},
		{"a byte that is not UTF-8", func(in *Inputs) { in.Env["A"] = "\xff" }},
		{"another byte that is not UTF-8", func(in *Inputs) { in.Env["A"] = "\xfe" }},
		{"text moved from the digest to a variable", func(in *Inputs) { in.ImageDigest = ""; in.Env["A"] = "sha256:aa1" }},
		{"nothing", func(in *Inputs) { *in = Inputs{} }},
	} {
		hash := InputsHash(inputs(c.change))
		if len(hash) != 16 {
			t.Errorf("%s: %q is not 16 characters", c.name, hash)
		}
		if other, there := seen[hash]; there {
			t.Errorf("%q and %q have one hash", c.name, other)
		}
		seen[hash] = c.name
	}
	if InputsHash(Inputs{}) != InputsHash(Inputs{Env: map[string]string{}, Objects: map[ObjectRef]string{}}) {
		t.Error("an empty map and none differ")
	}
}

func TestInputsHashIsStableUnderMapOrder(t *testing.T) {
	build := func(from, step int) string {
		in := Inputs{Env: map[string]string{}, Objects: map[ObjectRef]string{}}
		for i := range 50 {
			n := fmt.Sprint((from + i*step) % 50)
			in.Env["V"+n] = n
			in.Objects[ObjectRef{"Secret", n}] = n
		}
		return InputsHash(in)
	}
	want := build(0, 1)
	for i := range 50 {
		if got := build(i, 7); got != want {
			t.Fatalf("filled in another order the hash is %s, and was %s", got, want)
		}
	}
}
