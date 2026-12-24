// Ported in part from virtax v0.1.18, sdk/typescript/src/testing/control.ts.
// Copyright the virtax authors, licensed under the Apache License, Version 2.0; see
// ../../proto/LICENSE-Apache-2.0.txt. Changed: rewritten in Go. Beyond the original, a machine that
// refers to a secret or a store keeps it from being removed, as the docs say.

package fakecontrol

import (
	"context"
	"maps"
	"slices"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	secretpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/secret"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

type secretServer struct {
	secretpb.UnimplementedSecretServer
	*Control
}

type store struct {
	*modelpb.SecretStore
	values map[string][]byte
	set    map[string]*timestamppb.Timestamp
}

func (s *store) put(name string, value []byte) {
	if _, ok := s.values[name]; !ok {
		s.Secrets = append(s.Secrets, name)
		slices.Sort(s.Secrets) // control's order is unverified until S3
	}
	s.values[name], s.set[name] = value, now()
}

func (s *store) drop(name string) {
	delete(s.values, name)
	delete(s.set, name)
	s.Secrets = slices.DeleteFunc(s.Secrets, func(one string) bool { return one == name })
}

func (c *Control) store(id string) (*store, error) {
	if s, ok := c.stores.get(id); ok {
		return s, nil
	}
	return nil, noSuchStore(id)
}

func (c *Control) secretThere(ref *modelpb.SecretRef) error {
	s, err := c.store(ref.GetStore())
	if err != nil {
		return err
	}
	if _, ok := s.values[ref.GetName()]; !ok {
		return noSuchSecret(ref)
	}
	return nil
}

func refsOf(environment *modelpb.Environment) []*modelpb.SecretRef {
	var refs []*modelpb.SecretRef
	for _, name := range slices.Sorted(maps.Keys(environment.GetEnv())) {
		if ref := environment.GetEnv()[name].GetSecret(); ref != nil {
			refs = append(refs, ref)
		}
	}
	for _, file := range environment.GetFiles() {
		refs = append(refs, file.GetSecret())
	}
	return refs
}

// environmentThere refuses an environment that names a store or a secret that does not exist. The
// TypeScript fake looks at the stores of env_from alone. Unverified for single secrets until S3.
func (c *Control) environmentThere(environment *modelpb.Environment) error {
	for _, id := range environment.GetEnvFrom() {
		if _, err := c.store(id); err != nil {
			return err
		}
	}
	for _, ref := range refsOf(environment) {
		if err := c.secretThere(ref); err != nil {
			return err
		}
	}
	return nil
}

// usedBy is the machines that refer to a secret. One that takes the whole store does not name the
// secret, so it holds the store and not each secret. Points hold neither: the proto does not count them
// among what refers to a secret. Both unverified until S3.
func (c *Control) usedBy(store, name string) []string {
	var used []string
	for _, m := range c.machines.all() {
		if slices.ContainsFunc(refsOf(m.Inside.GetEnvironment()), func(ref *modelpb.SecretRef) bool {
			return ref.GetStore() == store && ref.GetName() == name
		}) {
			used = append(used, m.Id)
		}
	}
	return used
}

func (s secretServer) CreateStore(_ context.Context, r *secretpb.CreateStoreRequest) (*modelpb.SecretStore, error) {
	from, err := describe(r.GetDescribed())
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	made := &store{
		SecretStore: &modelpb.SecretStore{Id: s.id("sto"), Name: from.name, Labels: from.labels, Tags: from.tags, Made: now()},
		values:      map[string][]byte{},
		set:         map[string]*timestamppb.Timestamp{},
	}
	for name, value := range r.GetSecrets() {
		made.put(name, value)
	}
	s.stores.put(made.Id, made)
	return proto.CloneOf(made.SecretStore), nil
}

// on makes a change to a store, and answers the store after it.
func (s secretServer) on(id string, do func(*store) error) (*modelpb.SecretStore, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	one, err := s.store(id)
	if err != nil {
		return nil, err
	}
	if err := do(one); err != nil {
		return nil, err
	}
	return proto.CloneOf(one.SecretStore), nil
}

func (s secretServer) GetStore(_ context.Context, r *secretpb.GetStoreRequest) (*modelpb.SecretStore, error) {
	return s.on(r.GetStore(), func(*store) error { return nil })
}

func (s secretServer) ListStores(_ context.Context, r *secretpb.ListStoresRequest) (*secretpb.ListStoresAnswer, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	answer := &secretpb.ListStoresAnswer{}
	for _, one := range s.stores.all() {
		if matches(one, r.GetMatching()) {
			answer.Stores = append(answer.Stores, proto.CloneOf(one.SecretStore))
		}
	}
	return answer, nil
}

func (s secretServer) UpdateStore(_ context.Context, r *secretpb.UpdateStoreRequest) (*modelpb.SecretStore, error) {
	return s.on(r.GetStore(), func(one *store) error {
		return redescribe(r.GetDescribed(), &one.Name, &one.Labels, &one.Tags)
	})
}

func (s secretServer) Set(_ context.Context, r *secretpb.SetRequest) (*modelpb.SecretStore, error) {
	return s.on(r.GetSecret().GetStore(), func(one *store) error {
		one.put(r.GetSecret().GetName(), r.GetValue())
		return nil
	})
}

// SetAll refuses to drop a secret that a machine refers to. The docs say that such a secret cannot be
// removed, and not that this counts as removing it. Unverified until S3.
func (s secretServer) SetAll(_ context.Context, r *secretpb.SetAllRequest) (*modelpb.SecretStore, error) {
	if len(r.GetSecrets()) == 0 { // as a real cluster showed
		return nil, notGiven("secrets")
	}
	return s.on(r.GetStore(), func(one *store) error {
		var gone []string
		for _, name := range one.Secrets {
			if _, stays := r.GetSecrets()[name]; stays {
				continue
			}
			if len(s.usedBy(one.Id, name)) > 0 {
				return secretInUse(&modelpb.SecretRef{Store: one.Id, Name: name})
			}
			gone = append(gone, name)
		}
		for _, name := range gone {
			one.drop(name)
		}
		for name, value := range r.GetSecrets() {
			one.put(name, value)
		}
		return nil
	})
}

func (s secretServer) Remove(_ context.Context, r *secretpb.RemoveRequest) (*modelpb.SecretStore, error) {
	return s.on(r.GetSecret().GetStore(), func(one *store) error {
		if err := s.secretThere(r.GetSecret()); err != nil {
			return err
		}
		if len(s.usedBy(one.Id, r.GetSecret().GetName())) > 0 {
			return secretInUse(r.GetSecret())
		}
		one.drop(r.GetSecret().GetName())
		return nil
	})
}

func (s secretServer) RemoveStore(_ context.Context, r *secretpb.RemoveStoreRequest) (*secretpb.RemoveStoreAnswer, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	one, err := s.store(r.GetStore())
	if err != nil {
		return nil, err
	}
	inUse := slices.ContainsFunc(one.Secrets, func(name string) bool { return len(s.usedBy(one.Id, name)) > 0 }) ||
		slices.ContainsFunc(s.machines.all(), func(m *machine) bool {
			return slices.Contains(m.Inside.GetEnvironment().GetEnvFrom(), one.Id)
		})
	if inUse {
		return nil, failure(client.Conflict, "something still refers to a secret in the store", &modelpb.StoreInUse{Store: one.Id})
	}
	s.stores.remove(one.Id)
	return &secretpb.RemoveStoreAnswer{Removed: one.Id}, nil
}

func (s secretServer) seen(one *store, name string) *secretpb.SecretSeen {
	return &secretpb.SecretSeen{Store: one.Id, Name: name, Set: one.set[name], UsedBy: s.usedBy(one.Id, name)}
}

func (s secretServer) Get(_ context.Context, r *secretpb.GetRequest) (*secretpb.SecretSeen, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.secretThere(r.GetSecret()); err != nil {
		return nil, err
	}
	one, err := s.store(r.GetSecret().GetStore())
	if err != nil {
		return nil, err
	}
	return s.seen(one, r.GetSecret().GetName()), nil
}

func (s secretServer) List(_ context.Context, r *secretpb.ListRequest) (*secretpb.ListAnswer, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	one, err := s.store(r.GetStore())
	if err != nil {
		return nil, err
	}
	answer := &secretpb.ListAnswer{}
	for _, name := range one.Secrets {
		answer.Secrets = append(answer.Secrets, s.seen(one, name))
	}
	return answer, nil
}
