// The limits are ported from virtax v0.1.18, sdk/typescript/src/testing/control.ts.
// Copyright the virtax authors, licensed under the Apache License, Version 2.0; see
// ../../proto/LICENSE-Apache-2.0.txt. Changed: rewritten in Go.

package fakecontrol

import (
	"fmt"
	"maps"
	"net/netip"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

const (
	mostName       = 128
	mostLabels     = 64
	mostLabelKey   = 63
	mostLabelValue = 255
	mostTags       = 64
	mostTag        = 63
	mostRules      = 32
	mostNames      = 16
)

// described is what machines, disks, points, networks and stores have in common.
type described interface {
	GetName() string
	GetLabels() map[string]string
	GetTags() []string
}

type description struct {
	name   string
	labels map[string]string
	tags   []string
}

// within refuses a description over the limits. Lengths are counted in characters, as control does.
func within(d *modelpb.Described) error {
	long := func(text string, most int) bool { return utf8.RuneCountInString(text) > most }
	labels := d.GetLabels().GetLabels()
	keys, values := slices.Collect(maps.Keys(labels)), slices.Collect(maps.Values(labels))
	tags := slices.Clone(d.GetTags().GetTags())
	slices.Sort(tags)
	switch {
	case long(d.GetName(), mostName):
		return overLimit(modelpb.OverLimit_WHAT_NAME)
	case len(labels) > mostLabels:
		return overLimit(modelpb.OverLimit_WHAT_LABELS)
	case slices.ContainsFunc(keys, func(key string) bool { return long(key, mostLabelKey) }):
		return overLimit(modelpb.OverLimit_WHAT_KEY)
	case slices.ContainsFunc(values, func(value string) bool { return long(value, mostLabelValue) }):
		return overLimit(modelpb.OverLimit_WHAT_VALUE)
	case len(slices.Compact(tags)) > mostTags:
		return overLimit(modelpb.OverLimit_WHAT_TAGS)
	case slices.ContainsFunc(tags, func(tag string) bool { return long(tag, mostTag) }):
		return overLimit(modelpb.OverLimit_WHAT_TAG)
	}
	return nil
}

func describe(d *modelpb.Described) (description, error) {
	return description{name: d.GetName(), labels: d.GetLabels().GetLabels(), tags: d.GetTags().GetTags()}, within(d)
}

// inherit describes something made from another. It takes the labels and the tags of that one unless
// others are given, and never its name. An empty set counts as none given, as in the TypeScript fake;
// unverified until S3.
func inherit(d *modelpb.Described, from described) (description, error) {
	made, err := describe(d)
	if len(made.labels) == 0 {
		made.labels = maps.Clone(from.GetLabels())
	}
	if len(made.tags) == 0 {
		made.tags = slices.Clone(from.GetTags())
	}
	return made, err
}

// redescribe changes what is given and leaves the rest.
func redescribe(d *modelpb.Described, name *string, labels *map[string]string, tags *[]string) error {
	if err := within(d); err != nil {
		return err
	}
	if d != nil && d.Name != nil {
		*name = d.GetName()
	}
	if d.GetLabels() != nil {
		*labels = d.GetLabels().GetLabels()
	}
	if d.GetTags() != nil {
		*tags = d.GetTags().GetTags()
	}
	return nil
}

func matches(thing described, by *modelpb.Matching) bool {
	if by == nil {
		return true
	}
	if by.Name != nil && thing.GetName() != by.GetName() {
		return false
	}
	for key, value := range by.GetLabels() {
		if has, ok := thing.GetLabels()[key]; !ok || has != value {
			return false
		}
	}
	for _, tag := range by.GetTags() {
		if !slices.Contains(thing.GetTags(), tag) {
			return false
		}
	}
	return true
}

// netWithin refuses what control refuses of a net before it looks at the cluster: its rules, then its
// names. It puts the names in the form control keeps.
func netWithin(net *modelpb.NetDevice, at string) error {
	for i, name := range net.GetNames() {
		if name == "" {
			return notGiven(fmt.Sprintf("%s.names[%d]", at, i))
		}
	}
	if err := egressWithin(net.GetEgress()); err != nil {
		return err
	}
	names, err := namesWithin(net.GetNames())
	if err == nil && net != nil {
		net.Names = names
	}
	return err
}

func namesWithin(names []string) ([]string, error) {
	if len(names) > mostNames {
		return nil, overLimit(modelpb.OverLimit_WHAT_NAMES)
	}
	var kept []string
	for _, name := range names {
		plain := strings.ToLower(strings.TrimSuffix(name, "."))
		if !dnsName(plain) {
			return nil, failure(client.Invalid, "a name of a net is not one DNS allows: letters, digits, hyphens and dots, labels of at most 63 and 253 in all",
				&modelpb.NotAName{Name: name})
		}
		kept = append(kept, plain)
	}
	return kept, nil
}

func dnsName(name string) bool {
	if name == "" || len(name) > 253 {
		return false
	}
	for label := range strings.SplitSeq(name, ".") {
		if label == "" || len(label) > 63 {
			return false
		}
		for _, r := range label {
			if r != '-' && (r < 'a' || r > 'z') && (r < '0' || r > '9') {
				return false
			}
		}
	}
	return true
}

func egressWithin(egress *modelpb.Egress) error {
	count := 0
	for i, rule := range egress.GetRules().GetRules() {
		if what, ok := unread(rule); ok {
			return failure(client.Invalid, "a part of a rule cannot be read", &modelpb.RuleNotRead{Rule: uint32(i), What: what})
		}
		count += max(1, len(rule.GetPorts()))
	}
	if count > mostRules {
		return overLimit(modelpb.OverLimit_WHAT_RULES)
	}
	return nil
}

// unread is the first part of a rule that cannot be read.
func unread(rule *modelpb.Rule) (modelpb.RuleNotRead_What, bool) {
	if _, ok := modelpb.Rule_Action_name[int32(rule.GetAction())]; !ok {
		return modelpb.RuleNotRead_WHAT_ACTION, true
	}
	if _, err := netip.ParsePrefix(rule.GetTo()); err != nil {
		if to, err := netip.ParseAddr(rule.GetTo()); err != nil || to.Zone() != "" {
			return modelpb.RuleNotRead_WHAT_TO, true
		}
	}
	if _, ok := modelpb.Rule_Protocol_name[int32(rule.GetProtocol())]; !ok {
		return modelpb.RuleNotRead_WHAT_PROTOCOL, true
	}
	port := func(n uint32) bool { return n >= 1 && n <= 65535 }
	for _, one := range rule.GetPorts() {
		span := one.GetPorts()
		if !port(one.GetPort()) && (!port(span.GetFrom()) || !port(span.GetTo()) || span.GetFrom() > span.GetTo()) {
			return modelpb.RuleNotRead_WHAT_PORTS, true
		}
	}
	return 0, false
}
