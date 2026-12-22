package fakecontrol

import (
	"time"

	accesspb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/access"
	certificatepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/certificate"
	clusterapi "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/cluster"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	fspb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/fs"
	gatewaypb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/gateway"
	guestservicepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/guest_service"
	hostpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/host"
	hostservicepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/host_service"
	insidepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/inside"
	issuerpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/issuer"
	licensepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/license"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	networkpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/network"
	pointpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/point"
	portpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/port"
	rangepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/range"
	registrypb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/registry"
	secretpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/secret"
	usagereportspb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/usage_reports"
	zonepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/zone"
)

// register adds the services the fake serves, and the rest of the API with nothing behind it, so that a
// test can override a call of those too.
func (c *Control) register() {
	s := c.server
	machinepb.RegisterMachineServer(s, machineServer{Control: c})
	diskpb.RegisterDiskServer(s, diskServer{Control: c})
	pointpb.RegisterPointServer(s, pointServer{Control: c})
	networkpb.RegisterNetworkServer(s, networkServer{Control: c})
	insidepb.RegisterInsideServer(s, insideServer{Control: c})
	clusterapi.RegisterClusterServer(s, clusterServer{Control: c})
	secretpb.RegisterSecretServer(s, secretServer{Control: c})

	accesspb.RegisterAccessServer(s, accesspb.UnimplementedAccessServer{})
	certificatepb.RegisterCertificateServer(s, certificatepb.UnimplementedCertificateServer{})
	fspb.RegisterFsServer(s, fspb.UnimplementedFsServer{})
	gatewaypb.RegisterGatewayServer(s, gatewaypb.UnimplementedGatewayServer{})
	guestservicepb.RegisterGuestServiceServer(s, guestservicepb.UnimplementedGuestServiceServer{})
	hostpb.RegisterHostServer(s, hostpb.UnimplementedHostServer{})
	hostservicepb.RegisterHostServiceServer(s, hostservicepb.UnimplementedHostServiceServer{})
	issuerpb.RegisterIssuerServer(s, issuerpb.UnimplementedIssuerServer{})
	licensepb.RegisterLicenseServer(s, licensepb.UnimplementedLicenseServer{})
	portpb.RegisterPortServer(s, portpb.UnimplementedPortServer{})
	rangepb.RegisterRangeServer(s, rangepb.UnimplementedRangeServer{})
	registrypb.RegisterRegistryCredentialServer(s, registrypb.UnimplementedRegistryCredentialServer{})
	usagereportspb.RegisterUsageReportsServer(s, usagereportspb.UnimplementedUsageReportsServer{})
	zonepb.RegisterZoneServer(s, zonepb.UnimplementedZoneServer{})

	c.findMethods()
	c.faults.overrides = map[*method]override{}
	c.faults.next = map[*method][]*fault{}
	c.faults.latency = map[*method]time.Duration{}
}
