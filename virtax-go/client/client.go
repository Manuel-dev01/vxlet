// Package client is a Go client for virtax's control API.
//
// A Client has one field for each service of the API, so every call the protos define is there:
//
//	c, err := client.Connect(client.FromEnv())
//	placed, err := c.Machine.Get(ctx, &machinepb.GetRequest{Machine: id})
//
// Errors from a client made by Connect are *Failure values, which name what went wrong the way the
// TypeScript SDK does.
package client

import (
	"google.golang.org/grpc"

	accesspb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/access"
	certificatepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/certificate"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/cluster"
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

// Client calls the control API. It is safe for use by several goroutines.
type Client struct {
	Access             accesspb.AccessClient
	Certificate        certificatepb.CertificateClient
	Cluster            clusterpb.ClusterClient
	Disk               diskpb.DiskClient
	Fs                 fspb.FsClient
	Gateway            gatewaypb.GatewayClient
	GuestService       guestservicepb.GuestServiceClient
	Host               hostpb.HostClient
	HostService        hostservicepb.HostServiceClient
	Inside             insidepb.InsideClient
	Issuer             issuerpb.IssuerClient
	License            licensepb.LicenseClient
	Machine            machinepb.MachineClient
	Network            networkpb.NetworkClient
	Point              pointpb.PointClient
	Port               portpb.PortClient
	Range              rangepb.RangeClient
	RegistryCredential registrypb.RegistryCredentialClient
	Secret             secretpb.SecretClient
	UsageReports       usagereportspb.UsageReportsClient
	Zone               zonepb.ZoneClient

	conn    grpc.ClientConnInterface
	close   func() error // nil when the caller closes conn
	timing  timing
	observe func(Call) // may be nil
}

// New makes a client on a connection the caller has made and closes. Use Connect for a cluster;
// New is for tests, and for a connection with options of its own.
func New(conn grpc.ClientConnInterface) *Client {
	return &Client{
		Access:             accesspb.NewAccessClient(conn),
		Certificate:        certificatepb.NewCertificateClient(conn),
		Cluster:            clusterpb.NewClusterClient(conn),
		Disk:               diskpb.NewDiskClient(conn),
		Fs:                 fspb.NewFsClient(conn),
		Gateway:            gatewaypb.NewGatewayClient(conn),
		GuestService:       guestservicepb.NewGuestServiceClient(conn),
		Host:               hostpb.NewHostClient(conn),
		HostService:        hostservicepb.NewHostServiceClient(conn),
		Inside:             insidepb.NewInsideClient(conn),
		Issuer:             issuerpb.NewIssuerClient(conn),
		License:            licensepb.NewLicenseClient(conn),
		Machine:            machinepb.NewMachineClient(conn),
		Network:            networkpb.NewNetworkClient(conn),
		Point:              pointpb.NewPointClient(conn),
		Port:               portpb.NewPortClient(conn),
		Range:              rangepb.NewRangeClient(conn),
		RegistryCredential: registrypb.NewRegistryCredentialClient(conn),
		Secret:             secretpb.NewSecretClient(conn),
		UsageReports:       usagereportspb.NewUsageReportsClient(conn),
		Zone:               zonepb.NewZoneClient(conn),
		conn:               conn,
		timing:             realTiming(),
	}
}
