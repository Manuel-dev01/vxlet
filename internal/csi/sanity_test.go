package csi

import (
	"context"
	"flag"
	"net"
	"testing"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/kubernetes-csi/csi-test/v5/pkg/sanity"
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"

	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

// noNode is a node on which nothing was published. The controller's tests ask it to unpublish their volumes when
// they clean up.
type noNode struct{ csi.UnimplementedNodeServer }

func (noNode) NodeGetCapabilities(context.Context, *csi.NodeGetCapabilitiesRequest) (*csi.NodeGetCapabilitiesResponse, error) {
	return &csi.NodeGetCapabilitiesResponse{}, nil
}

func (noNode) NodeUnpublishVolume(context.Context, *csi.NodeUnpublishVolumeRequest) (*csi.NodeUnpublishVolumeResponse, error) {
	return &csi.NodeUnpublishVolumeResponse{}, nil
}

// TestSanity runs the controller's and the identity's part of the CSI project's own tests. There is no node part.
func TestSanity(t *testing.T) {
	if count := flag.Lookup("test.count"); count != nil && count.Value.String() != "1" {
		t.Skip("ginkgo refuses -count")
	}
	server := New(Config{Virtax: fakecontrol.New(t).Dial(), Cluster: "test", Version: "test"}).GRPC()
	csi.RegisterNodeServer(server, noNode{})
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = server.Serve(listener) }()
	defer server.Stop()

	config := sanity.NewTestConfig()
	config.Address = "dns:///" + listener.Addr().String()
	config.TargetPath, config.StagingPath = "", "" // of the node's part
	suite := sanity.GinkgoTest(&config)
	defer suite.Finalize()
	gomega.RegisterFailHandler(ginkgo.Fail)
	options, report := ginkgo.GinkgoConfiguration()
	options.SkipStrings = []string{"Node Service"}
	report.Succinct = true
	ginkgo.RunSpecs(t, "CSI", options, report)
}
