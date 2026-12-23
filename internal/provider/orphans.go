package provider

import (
	"context"
	"maps"
	"slices"

	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"

	"github.com/Manuel-dev01/vxlet/internal/state"
)

// Orphan is something in the virtax cluster that vxlet made and that belongs to nothing any more.
type Orphan struct {
	Kind     string // machine, disk, store or point
	ID, Name string
	Why      string
}

// Orphans lists what adopt would remove, and changes nothing. It needs no Run.
//
// It looks at the same labels as adopt does. So it does not see what another vxlet cluster has, nor a volume, a
// snapshot, the network or the machine of k3s: none of them has the role of a pod or of a store.
func (p *Provider) Orphans(ctx context.Context) ([]Orphan, error) {
	owners, shared, err := p.owners(ctx)
	if err != nil {
		return nil, err
	}
	var found []Orphan
	for _, uid := range slices.Sorted(maps.Keys(owners)) {
		pod, err := p.owner(ctx, uid, owners[uid])
		if err != nil {
			return nil, err
		}
		if pod != nil {
			continue
		}
		why := "the pod " + owners[uid].String() + " (" + string(uid) + ") is gone"
		labels := p.labels(uid)
		labels[state.LabelRole] = string(state.RolePod)
		machines, err := p.Virtax.Machine.List(ctx, &machinepb.ListRequest{Matching: &modelpb.Matching{Labels: labels}})
		if err != nil {
			return nil, err
		}
		for _, machine := range machines.GetMachines() {
			found = append(found, Orphan{"machine", machine.GetId(), machine.GetName(), why})
		}
		disks, err := p.rootDisks(ctx, uid)
		if err != nil {
			return nil, err
		}
		for _, disk := range disks {
			found = append(found, Orphan{"disk", disk.GetId(), disk.GetName(), why})
		}
		points, err := p.ownPoints(ctx, uid)
		if err != nil {
			return nil, err
		}
		for _, point := range points {
			found = append(found, Orphan{"point", point.GetId(), point.GetName(), why})
		}
		stores, err := p.ownStores(ctx, uid)
		if err != nil {
			return nil, err
		}
		for _, store := range stores {
			found = append(found, Orphan{"store", store.GetId(), store.GetName(), why})
		}
	}
	for _, store := range shared {
		if _, gone, err := p.content(store); err != nil {
			return nil, err
		} else if gone {
			why := "the " + store.GetLabels()[state.LabelObject] + " of the namespace " + store.GetLabels()[state.LabelNamespace] + " is gone; it stays while a machine uses it"
			found = append(found, Orphan{"store", store.GetId(), store.GetName(), why})
		}
	}
	return found, nil
}
