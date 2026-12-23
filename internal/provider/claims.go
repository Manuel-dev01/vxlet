package provider

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"

	"github.com/Manuel-dev01/vxlet/internal/csi"
	"github.com/Manuel-dev01/vxlet/internal/mapping"
	"github.com/Manuel-dev01/vxlet/internal/state"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
)

// claimDisks are the disks of a pod's PersistentVolumeClaims, by claim.
func (p *Provider) claimDisks(ctx context.Context, pod *corev1.Pod) (map[string]string, error) {
	claims, volumes := map[string]*corev1.PersistentVolumeClaim{}, map[string]*corev1.PersistentVolume{}
	for i := range pod.Spec.Volumes {
		name := mapping.ClaimName(pod, &pod.Spec.Volumes[i])
		if name == "" || p.Claims == nil || p.Volumes == nil {
			continue
		}
		claim, err := p.Claims.PersistentVolumeClaims(pod.Namespace).Get(name)
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		claims[name] = claim
		volume, err := p.Volumes.Get(claim.Spec.VolumeName)
		if err == nil {
			volumes[volume.Name] = volume
		} else if !apierrors.IsNotFound(err) {
			return nil, err
		}
	}
	disks, err := csi.ClaimDisks(pod, claims, volumes)
	if err != nil {
		return nil, err
	}
	for name, id := range disks {
		// Somebody can write a PersistentVolume by hand, with any disk of the virtax cluster in it.
		disk, err := p.Virtax.Disk.Get(ctx, &diskpb.GetRequest{Disk: id})
		if err != nil {
			return nil, fmt.Errorf("the disk of the persistentvolumeclaim %q: %w", name, err)
		}
		has := disk.GetLabels()
		if has[state.LabelCluster] != p.Cluster.Name || has[state.LabelRole] != string(state.RoleVolume) {
			return nil, &mapping.Error{Reason: mapping.ReasonUnsupported, Message: fmt.Sprintf(
				"persistentvolumeclaim %q names the disk %s, which is no volume of the vxlet cluster %s", name, id, p.Cluster.Name)}
		}
	}
	return disks, nil
}

// ClaimChanged has the pods try again that wait for a claim.
func (p *Provider) ClaimChanged(claim *corev1.PersistentVolumeClaim) {
	p.wakeFor(claim.Namespace, claim.Name)
}

// VolumeChanged is ClaimChanged for a PersistentVolume, which can be seen after its claim.
func (p *Provider) VolumeChanged(volume *corev1.PersistentVolume) {
	if of := volume.Spec.ClaimRef; of != nil {
		p.wakeFor(of.Namespace, of.Name)
	}
}

// freed has the pods try again that wait for the volumes of a pod whose machine is gone.
func (p *Provider) freed(pod *corev1.Pod) {
	for i := range pod.Spec.Volumes {
		if name := mapping.ClaimName(pod, &pod.Spec.Volumes[i]); name != "" {
			p.wakeFor(pod.Namespace, name)
		}
	}
}

func (p *Provider) wakeFor(namespace, claim string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, w := range p.pods {
		w.mu.Lock()
		pod, waits := w.latest, w.machine == "" && w.latest.Namespace == namespace
		for i := range pod.Spec.Volumes {
			if waits && mapping.ClaimName(pod, &pod.Spec.Volumes[i]) == claim {
				w.wake()
			}
		}
		w.mu.Unlock()
	}
}
