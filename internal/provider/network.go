package provider

import (
	"context"

	"github.com/Manuel-dev01/vxlet/internal/state"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	networkpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/network"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// EnsureNetwork gives the id of the cluster's pod network, which it makes when there is none.
func EnsureNetwork(ctx context.Context, virtax *client.Client, cluster string) (string, error) {
	name, labels := state.NetworkName(cluster), map[string]string{state.LabelCluster: cluster}
	list, err := virtax.Network.List(ctx, &networkpb.ListRequest{Matching: &modelpb.Matching{Name: &name, Labels: labels}})
	if err != nil {
		return "", err
	}
	if there := list.GetNetworks(); len(there) > 0 {
		return there[0].GetId(), nil
	}
	made, err := virtax.Network.Create(ctx, &networkpb.CreateRequest{
		Described: &modelpb.Described{Name: &name, Labels: &modelpb.Labels{Labels: labels}},
	})
	return made.GetId(), err
}
