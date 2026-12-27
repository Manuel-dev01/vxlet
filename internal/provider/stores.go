package provider

import (
	"context"
	"crypto/sha256"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"
	authv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/Manuel-dev01/vxlet/internal/mapping"
	"github.com/Manuel-dev01/vxlet/internal/metrics"
	"github.com/Manuel-dev01/vxlet/internal/state"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	secretpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/secret"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// stores remembers the secret stores of Secrets and ConfigMaps, which pods share, by name.
type stores struct {
	mu    sync.Mutex
	known map[string]*store
}

type store struct {
	mu  sync.Mutex // held while the cluster is asked, so that a store is made once
	id  string
	sum [sha256.Size]byte // of what is in it, when this controller put it there
}

// get gives the entry of a store. Without make it gives nil for one that is not known.
func (s *stores) get(name string, make bool) *store {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.known == nil {
		s.known = map[string]*store{}
	}
	if s.known[name] == nil && make {
		s.known[name] = &store{}
	}
	return s.known[name]
}

// forget is for a store that is not there after all.
func (s *stores) forget(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.known, name)
}

func sum(data map[string][]byte) [sha256.Size]byte {
	h := sha256.New()
	for _, key := range slices.Sorted(maps.Keys(data)) {
		fmt.Fprintf(h, "%d %s %d ", len(key), key, len(data[key]))
		h.Write(data[key])
	}
	return [sha256.Size]byte(h.Sum(nil))
}

// sharedStore makes the store of a Secret or ConfigMap, or brings it up to date, and gives its id.
func (p *Provider) sharedStore(ctx context.Context, want mapping.Store) (string, error) {
	entry := p.stores.get(want.Name, true)
	entry.mu.Lock()
	defer entry.mu.Unlock()
	// The object may have changed since it was read, and somebody else have put the newer one in the store meanwhile.
	latest, _, err := p.content(&modelpb.SecretStore{Name: want.Name, Labels: want.Labels})
	if err != nil {
		return "", err
	}
	if latest != nil {
		want = *latest
	}
	now := sum(want.Data)
	if entry.id != "" && entry.sum == now {
		return entry.id, nil
	}
	id, err := p.fill(ctx, want)
	if err != nil {
		return "", err
	}
	entry.id, entry.sum = id, now
	return id, nil
}

// fill puts data in a store, which it makes when there is none.
func (p *Provider) fill(ctx context.Context, want mapping.Store) (string, error) {
	list, err := p.Virtax.Secret.ListStores(ctx, &secretpb.ListStoresRequest{
		Matching: &modelpb.Matching{Name: &want.Name, Labels: want.Labels},
	})
	if err != nil {
		return "", err
	}
	var id string
	if there := list.GetStores(); len(there) > 0 {
		id = there[0].GetId()
		if len(want.Data) == 0 {
			return id, p.empty(ctx, there[0])
		}
	} else {
		made, err := p.Virtax.Secret.CreateStore(ctx, &secretpb.CreateStoreRequest{
			Described: &modelpb.Described{Name: &want.Name, Labels: &modelpb.Labels{Labels: want.Labels}}, Secrets: want.Data,
		})
		return made.GetId(), err
	}
	_, err = p.Virtax.Secret.SetAll(ctx, &secretpb.SetAllRequest{Store: id, Secrets: want.Data})
	if !client.Is(err, "secret-in-use") {
		return id, err
	}
	// A key is gone that a pod still has as a variable or a file. It stays for that pod, as a variable does in
	// Kubernetes, and must not keep the others from changing.
	for name, value := range want.Data {
		ref := &modelpb.SecretRef{Store: id, Name: name}
		if _, err := p.Virtax.Secret.Set(ctx, &secretpb.SetRequest{Secret: ref, Value: value}); err != nil {
			return "", err
		}
	}
	return id, nil
}

// empty removes all that is in a store. virtax sets a store to anything but nothing.
func (p *Provider) empty(ctx context.Context, store *modelpb.SecretStore) error {
	for _, name := range store.GetSecrets() {
		ref := &modelpb.SecretRef{Store: store.GetId(), Name: name}
		_, err := p.Virtax.Secret.Remove(ctx, &secretpb.RemoveRequest{Secret: ref})
		if err != nil && !client.Is(err, "secret-in-use") && !client.Is(err, "no-such-secret") { // a pod may still have it
			return err
		}
	}
	return nil
}

// SecretChanged brings the files that pods have of a Secret up to date, also of a new one. A Secret that no pod uses has no
// store, and is left alone.
func (p *Provider) SecretChanged(ctx context.Context, secret *corev1.Secret) error {
	defer p.lookFor(secret.Namespace, secret.Name, "")
	return p.changed(ctx, mapping.SecretStore(p.Cluster.Name, secret))
}

// ConfigMapChanged is SecretChanged for a ConfigMap.
func (p *Provider) ConfigMapChanged(ctx context.Context, configMap *corev1.ConfigMap) error {
	defer p.lookFor(configMap.Namespace, "", configMap.Name)
	return p.changed(ctx, mapping.ConfigMapStore(p.Cluster.Name, configMap))
}

func (p *Provider) changed(ctx context.Context, want mapping.Store) error {
	if p.stores.get(want.Name, false) == nil {
		return nil
	}
	_, err := p.sharedStore(ctx, want)
	return err
}

// token asks the API server for a service-account token that is good for as long as its pod is there.
func (p *Provider) token(ctx context.Context, pod *corev1.Pod, token mapping.Token) ([]byte, error) {
	account := pod.Spec.ServiceAccountName
	if account == "" {
		account = "default"
	}
	request := &authv1.TokenRequest{Spec: authv1.TokenRequestSpec{
		ExpirationSeconds: &token.ExpirationSeconds,
		BoundObjectRef:    &authv1.BoundObjectReference{Kind: "Pod", APIVersion: "v1", Name: pod.Name, UID: pod.UID},
	}}
	if token.Audience != "" {
		request.Spec.Audiences = []string{token.Audience}
	}
	answer, err := p.Kube.CoreV1().ServiceAccounts(pod.Namespace).CreateToken(ctx, account, request, metav1.CreateOptions{})
	if err != nil {
		return nil, fmt.Errorf("the token of the service account %s: %w", account, err)
	}
	*token.Expires = answer.Status.ExpirationTimestamp.Time
	return []byte(answer.Status.Token), nil
}

// renewal is when tokens made now are made anew: when a fifth of their life is left, as the kubelet does. Their life is
// what the API server gave them, which has limits of its own. When it does not say, or its clock is so far off that
// they would have ended already, it is what was asked for.
func renewal(tokens []mapping.Token, now time.Time) time.Time {
	next := now.Add(24 * time.Hour)
	for _, token := range tokens {
		life := time.Duration(token.ExpirationSeconds) * time.Second
		if token.Expires.After(now) {
			life = token.Expires.Sub(now)
		}
		if at := now.Add(life * 4 / 5); at.Before(next) {
			next = at
		}
	}
	return next
}

// renewTokens puts new tokens in the pod's own store.
func (p *Provider) renewTokens(ctx context.Context, pod *corev1.Pod, tokens []mapping.Token) error {
	values := map[string][]byte{}
	for _, token := range tokens {
		var err error
		if values[token.Entry], err = p.token(ctx, pod, token); err != nil {
			return err
		}
	}
	return p.setOwn(ctx, pod, values)
}

// setOwn changes entries of the pod's own store. The machine's files follow.
func (p *Provider) setOwn(ctx context.Context, pod *corev1.Pod, values map[string][]byte) error {
	stores, err := p.findOwn(ctx, pod)
	if err != nil {
		return err
	}
	for _, own := range stores {
		for _, entry := range slices.Sorted(maps.Keys(values)) {
			ref := &modelpb.SecretRef{Store: own.GetId(), Name: entry}
			if _, err := p.Virtax.Secret.Set(ctx, &secretpb.SetRequest{Secret: ref, Value: values[entry]}); err != nil {
				return err
			}
		}
	}
	return nil
}

// findOwn is the pod's own store; none for a pod that has none.
func (p *Provider) findOwn(ctx context.Context, pod *corev1.Pod) ([]*modelpb.SecretStore, error) {
	name := mapping.OwnStore(pod)
	list, err := p.Virtax.Secret.ListStores(ctx, &secretpb.ListStoresRequest{
		Matching: &modelpb.Matching{Name: &name, Labels: p.labels(pod.UID)},
	})
	return list.GetStores(), err
}

// takeUp brings the store of a Secret or ConfigMap up to date: one of an earlier controller, whose object may
// have changed while none ran, or one for which that failed. A store whose object is gone is removed, once
// nothing uses it.
func (p *Provider) takeUp(ctx context.Context, there *modelpb.SecretStore) error {
	want, gone, err := p.content(there)
	switch {
	case err != nil:
		return err
	case want != nil:
		_, err = p.sharedStore(ctx, *want)
		return err
	case !gone:
		return nil
	}
	_, err = p.Virtax.Secret.RemoveStore(ctx, &secretpb.RemoveStoreRequest{Store: there.GetId()})
	switch {
	case client.Is(err, "store-in-use"), client.Is(err, "secret-in-use"):
		return nil
	case err != nil && !client.Is(err, "no-such-store"):
		return err
	case err == nil:
		p.Metrics.Removed(metrics.KindStore)
	}
	p.stores.forget(there.GetName())
	return nil
}

// content is what the store of a Secret or ConfigMap is to have. The object can be gone, and it is as well when
// another one has its name now. A store that says it is of something else has no content here, and is let be.
func (p *Provider) content(there *modelpb.SecretStore) (want *mapping.Store, gone bool, err error) {
	namespace := there.GetLabels()[state.LabelNamespace]
	kind, name, _ := strings.Cut(there.GetLabels()[state.LabelObject], ".")
	var now mapping.Store
	switch kind {
	case "secret":
		var secret *corev1.Secret
		if secret, err = p.Secrets.Secrets(namespace).Get(name); err == nil {
			now = mapping.SecretStore(p.Cluster.Name, secret)
		}
	case "configmap":
		var configMap *corev1.ConfigMap
		if configMap, err = p.ConfigMaps.ConfigMaps(namespace).Get(name); err == nil {
			now = mapping.ConfigMapStore(p.Cluster.Name, configMap)
		}
	default:
		return nil, false, nil
	}
	switch {
	case err == nil && now.Name == there.GetName():
		return &now, false, nil
	case err != nil && !apierrors.IsNotFound(err):
		return nil, false, err
	}
	return nil, true, nil
}

// owners are the pods that something in the cluster belongs to. shared are the stores that are not one pod's.
func (p *Provider) owners(ctx context.Context) (owners map[types.UID]types.NamespacedName, shared []*modelpb.SecretStore, err error) {
	owners = map[types.UID]types.NamespacedName{}
	note := func(labels map[string]string) {
		if uid := labels[state.LabelPodUID]; uid != "" && labels[state.LabelCluster] == p.Cluster.Name {
			owners[types.UID(uid)] = types.NamespacedName{Namespace: labels[state.LabelNamespace], Name: labels[state.LabelPod]}
		}
	}
	matching := func(role state.Role) *modelpb.Matching {
		return &modelpb.Matching{Labels: state.ForCluster(p.Cluster.Name, role)}
	}
	machines, err := p.Virtax.Machine.List(ctx, &machinepb.ListRequest{Matching: matching(state.RolePod)})
	if err != nil {
		return nil, nil, err
	}
	for _, machine := range machines.GetMachines() {
		note(machine.GetLabels())
	}
	disks, err := p.Virtax.Disk.List(ctx, &diskpb.ListRequest{Matching: matching(state.RolePod), Frozen: proto.Bool(false)})
	if err != nil {
		return nil, nil, err
	}
	for _, disk := range disks.GetDisks() {
		note(disk.GetLabels())
	}
	points, err := p.podPoints(ctx, state.ForCluster(p.Cluster.Name, state.RoleReadyPoint))
	if err != nil {
		return nil, nil, err
	}
	for _, point := range points {
		has := point.GetLabels()
		note(state.Labels(has).With(state.LabelPod, has[state.LabelPodFork]))
	}
	list, err := p.Virtax.Secret.ListStores(ctx, &secretpb.ListStoresRequest{Matching: matching(state.RoleSecret)})
	if err != nil {
		return nil, nil, err
	}
	for _, one := range list.GetStores() {
		held, err := p.holds(ctx, types.UID(one.GetLabels()[state.LabelPodUID]))
		if err != nil {
			return nil, nil, err
		}
		if !held {
			note(one.GetLabels())
		}
		if one.GetLabels()[state.LabelObject] != "" {
			shared = append(shared, one)
		}
	}
	return owners, shared, nil
}

// holds says whether a point refers to the pod's own store.
func (p *Provider) holds(ctx context.Context, uid types.UID) (bool, error) {
	if p.Forks == nil || uid == "" {
		return false, nil
	}
	return p.Forks.Holds(ctx, uid)
}

// leftovers removes what a pod had besides its machine: its root disk and its own store.
func (p *Provider) leftovers(ctx context.Context, uid types.UID) error {
	disks, err := p.rootDisks(ctx, uid)
	if err != nil {
		return err
	}
	for _, disk := range disks {
		_, err := p.Virtax.Disk.Remove(ctx, &diskpb.RemoveRequest{Disk: disk.GetId()})
		if err != nil && !client.Is(err, "no-such-disk") {
			return fmt.Errorf("remove the disk %s: %w", disk.GetName(), err)
		}
	}
	stores, err := p.ownStores(ctx, uid)
	if err != nil {
		return err
	}
	for _, own := range stores {
		_, err := p.Virtax.Secret.RemoveStore(ctx, &secretpb.RemoveStoreRequest{Store: own.GetId()})
		if err != nil && !client.Is(err, "no-such-store") {
			return fmt.Errorf("remove the store %s: %w", own.GetName(), err)
		}
	}
	return nil
}

// rootDisks are the disks that a pod's machine has started from.
func (p *Provider) rootDisks(ctx context.Context, uid types.UID) ([]*modelpb.Disk, error) {
	labels := p.labels(uid)
	labels[state.LabelRole] = string(state.RolePod) // never a volume
	list, err := p.Virtax.Disk.List(ctx, &diskpb.ListRequest{Matching: &modelpb.Matching{Labels: labels}, Frozen: proto.Bool(false)})
	return list.GetDisks(), err
}

// ownStores are a pod's own stores that can go with it. One that a point refers to is not among them: it goes at a
// later look, once the point is gone.
func (p *Provider) ownStores(ctx context.Context, uid types.UID) ([]*modelpb.SecretStore, error) {
	if held, err := p.holds(ctx, uid); held || err != nil {
		return nil, err
	}
	labels := p.labels(uid)
	labels[state.LabelRole] = string(state.RoleSecret)
	list, err := p.Virtax.Secret.ListStores(ctx, &secretpb.ListStoresRequest{Matching: &modelpb.Matching{Labels: labels}})
	return list.GetStores(), err
}
