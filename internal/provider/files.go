package provider

import (
	"cmp"
	"context"
	"crypto/sha256"
	"fmt"
	"slices"

	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"

	"github.com/Manuel-dev01/vxlet/internal/chaos"
	"github.com/Manuel-dev01/vxlet/internal/mapping"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	fspb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/fs"
	insidepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/inside"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// A new value of a Secret or ConfigMap reaches the files of a machine through its store. But which files there are was
// said when the machine was made. This is for when that changes: a key is new or gone, or a whole object is.

// SecretGone has the pods looked at that have files of a Secret that was deleted.
func (p *Provider) SecretGone(secret *corev1.Secret) { p.lookFor(secret.Namespace, secret.Name, "") }

// ConfigMapGone is SecretGone for a ConfigMap.
func (p *Provider) ConfigMapGone(configMap *corev1.ConfigMap) {
	p.lookFor(configMap.Namespace, "", configMap.Name)
}

// TrustBundlesChanged has the pods looked at that have a file of ClusterTrustBundles, or wait for one.
func (p *Provider) TrustBundlesChanged() { p.lookAt(mapping.HasTrustBundles) }

// lookFor has the pods looked at whose volumes have files of an object.
func (p *Provider) lookFor(namespace, secret, configMap string) {
	p.lookAt(func(pod *corev1.Pod) bool { return pod.Namespace == namespace && mapping.Shows(pod, secret, configMap) })
}

func (p *Provider) lookAt(those func(*corev1.Pod) bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, w := range p.pods {
		w.mu.Lock()
		has := those(w.latest)
		w.mu.Unlock()
		if has {
			w.nudge()
		}
	}
}

// refile gives the machine the files that the pod's volumes have now, when they are others than those it has. An
// object that the pod cannot do without and that is gone changes nothing, as with the kubelet.
func (w *worker) refile(ctx context.Context, pod *corev1.Pod, machine *clusterpb.Placed) error {
	objects, err := w.p.objects(pod.Namespace)
	if err != nil {
		return err
	}
	files, stores, err := mapping.Files(mapping.Input{Pod: pod, Objects: objects, Cluster: w.p.Cluster, Loose: mapping.Loose(machine)})
	if err != nil {
		w.log.Debug("the files of the volumes stay as they are", "why", err)
		return nil
	}
	now, err := sumOf(files)
	if err != nil || now == w.files && len(w.gone) == 0 {
		return err
	}
	ids := map[string]string{}
	for _, store := range stores {
		if store.Name != mapping.OwnStore(pod) {
			if ids[store.Name], err = w.p.sharedStore(ctx, store); err != nil {
				return fmt.Errorf("the store of the volumes' files: %w", err)
			}
		} else if ids[store.Name], err = w.ownStore(ctx, pod, machine, files); err != nil {
			return err
		}
	}
	for _, file := range files {
		file.Secret.Store = ids[file.GetSecret().GetStore()]
	}
	if len(w.gone) > 0 || !sameFiles(machine.GetInside().GetEnvironment(), files) {
		// What was seen of the machine may be old, and its variables are given again with the files.
		fresh, err := w.p.Virtax.Machine.Get(ctx, &machinepb.GetRequest{Machine: machine.GetId()})
		if err != nil {
			return err
		}
		has := fresh.GetInside().GetEnvironment()
		if len(w.gone) > 0 || !sameFiles(has, files) {
			environment := proto.CloneOf(has)
			if environment == nil {
				environment = &modelpb.Environment{}
			}
			environment.Files = append(slices.DeleteFunc(environment.GetFiles(), mapping.OfVolume), files...)
			if err := w.setEnvironment(ctx, fresh, environment); err != nil {
				w.p.forgetStores(err, ids)
				return fmt.Errorf("bring the files of the pod's volumes up to date: %w", err)
			}
			w.log.Info("the pod's volumes have other files now", "machine", machine.GetId(), "files", len(files))
		}
	}
	w.files = now
	return nil
}

// setEnvironment gives a machine other variables and files. virtax writes the files that are new in the set, and
// leaves those there that are in it no more. They are removed first: whoever is cut off in between still sees from
// the machine's record that they are to go.
func (w *worker) setEnvironment(ctx context.Context, machine *clusterpb.Placed, environment *modelpb.Environment) error {
	stay := map[string]bool{}
	for _, file := range environment.GetFiles() {
		stay[file.GetPath()] = true
	}
	for _, file := range machine.GetInside().GetEnvironment().GetFiles() {
		if stay[file.GetPath()] || slices.Contains(w.gone, file.GetPath()) {
			continue
		}
		w.gone = append(w.gone, file.GetPath())
		_, err := w.p.Virtax.Fs.Remove(ctx, &fspb.RemoveRequest{Machine: machine.GetId(), Path: []byte(file.GetPath())})
		if err != nil && !client.Is(err, "not-found") {
			w.gone = w.gone[:len(w.gone)-1]
			return fmt.Errorf("remove %s: %w", file.GetPath(), err)
		}
	}
	chaos.At("files.before-set")
	set := func(environment *modelpb.Environment) error {
		_, err := w.p.Virtax.Inside.Environment(ctx, &insidepb.EnvironmentRequest{Machine: machine.GetId(), Environment: environment})
		return err
	}
	// One that was removed before, when virtax did not take the set, may be wanted again by now. The machine's record
	// still has it, so to virtax it is not new, and it is only written after a set without it.
	if slices.ContainsFunc(w.gone, func(path string) bool { return stay[path] }) {
		without := proto.CloneOf(environment)
		without.Files = slices.DeleteFunc(without.Files, func(file *modelpb.SecretFile) bool { return slices.Contains(w.gone, file.GetPath()) })
		if err := set(without); err != nil {
			return err
		}
	}
	if err := set(environment); err != nil {
		return err
	}
	w.gone = nil
	return nil
}

// ownStore is the id of the pod's own store. The files that the machine has say it, but for a machine without any.
func (w *worker) ownStore(ctx context.Context, pod *corev1.Pod, machine *clusterpb.Placed, files []*modelpb.SecretFile) (string, error) {
	entries := map[string]string{} // by path
	for _, file := range files {
		if file.GetSecret().GetStore() == mapping.OwnStore(pod) {
			entries[file.GetPath()] = file.GetSecret().GetName()
		}
	}
	for _, file := range machine.GetInside().GetEnvironment().GetFiles() {
		if entry := entries[file.GetPath()]; entry != "" && entry == file.GetSecret().GetName() {
			return file.GetSecret().GetStore(), nil
		}
	}
	own, err := w.p.findOwn(ctx, pod)
	if err == nil && len(own) == 0 {
		err = fmt.Errorf("the pod's own store is not there")
	}
	if err != nil {
		return "", err
	}
	return own[0].GetId(), nil
}

func byPath(a, b *modelpb.SecretFile) int { return cmp.Compare(a.GetPath(), b.GetPath()) }

// sameFiles says whether these are the files of volumes that a machine has.
func sameFiles(has *modelpb.Environment, files []*modelpb.SecretFile) bool {
	there := slices.DeleteFunc(slices.Clone(has.GetFiles()), func(file *modelpb.SecretFile) bool { return !mapping.OfVolume(file) })
	slices.SortStableFunc(there, byPath)
	return slices.EqualFunc(there, slices.SortedStableFunc(slices.Values(files), byPath), func(a, b *modelpb.SecretFile) bool { return proto.Equal(a, b) })
}

func sumOf(files []*modelpb.SecretFile) ([sha256.Size]byte, error) {
	text, err := proto.MarshalOptions{Deterministic: true}.Marshal(&modelpb.Environment{Files: files})
	return sha256.Sum256(append(text, 1)), err // never the sum of nothing, which stands for not looked at
}
