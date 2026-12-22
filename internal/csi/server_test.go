package csi

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"

	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

func TestServe(t *testing.T) {
	socket := filepath.Join(t.TempDir(), "run", "csi.sock")
	driver := New(Config{Virtax: fakecontrol.New(t).Dial(), Cluster: "test", Version: "v1"})
	conn, err := grpc.NewClient("unix:"+filepath.ToSlash(socket), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()

	for round := range 2 {
		ctx, stop := context.WithCancel(t.Context())
		ended := make(chan error, 1)
		go func() { ended <- driver.Serve(ctx, socket) }()
		info, err := csi.NewIdentityClient(conn).GetPluginInfo(ctx, &csi.GetPluginInfoRequest{}, grpc.WaitForReady(true))
		if err != nil || info.GetName() != "vxlet.dev" || info.GetVendorVersion() != "v1" {
			t.Fatalf("round %d: %v, %v", round, info, err)
		}
		if err := driver.Serve(ctx, socket); err == nil {
			t.Error("a second process took the socket of the first")
		}
		stop()
		if err := <-ended; err != nil {
			t.Errorf("round %d: %v", round, err)
		}
	}

	if err := os.WriteFile(socket, []byte("a file"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := driver.Serve(t.Context(), socket); err == nil {
		t.Error("it served in place of a file")
	}
	if text, err := os.ReadFile(socket); err != nil || string(text) != "a file" {
		t.Errorf("the file is gone: %v", err)
	}
}

// A process that was killed leaves its socket, and the next one takes its place.
func TestAStaleSocket(t *testing.T) {
	socket := filepath.Join(t.TempDir(), "csi.sock")
	first, err := listen(t.Context(), socket)
	if err != nil {
		t.Fatal(err)
	}
	first.(interface{ SetUnlinkOnClose(bool) }).SetUnlinkOnClose(false)
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(socket); err != nil {
		t.Fatalf("nothing was left: %v", err)
	}
	next, err := listen(t.Context(), socket)
	if err != nil {
		t.Fatal(err)
	}
	_ = next.Close()
}

func TestCodes(t *testing.T) {
	failed := func(class client.Class, detail proto.Message) error {
		return fmt.Errorf("a step: %w", (&client.Failure{Class: class, Message: "no", Detail: detail}).GRPCStatus().Err())
	}
	for _, test := range []struct {
		err  error
		code codes.Code
	}{
		{refuse(codes.AlreadyExists, "no"), codes.AlreadyExists},
		{fmt.Errorf("a step: %w", refuse(codes.OutOfRange, "no")), codes.OutOfRange},
		{fakecontrol.OutcomeUnknown("no"), codes.Unavailable},
		{fakecontrol.NoLeader(), codes.Unavailable},
		{failed(client.Conflict, &modelpb.DiskNotLetGo{}), codes.Aborted},
		{failed(client.Conflict, &modelpb.NotReady{}), codes.Aborted},
		{failed(client.Conflict, &modelpb.DiskInUse{}), codes.FailedPrecondition},
		{failed(client.Missing, &modelpb.NoSuchDisk{}), codes.NotFound},
		{failed(client.Invalid, &modelpb.NotSmaller{}), codes.InvalidArgument},
		{fakecontrol.NoRoom("no"), codes.ResourceExhausted},
		{fmt.Errorf("a step: %w", context.DeadlineExceeded), codes.DeadlineExceeded},
		{context.Canceled, codes.Canceled},
		{errors.New("no"), codes.Internal},
	} {
		if got := codeOf(test.err); got != test.code {
			t.Errorf("%v: %v, want %v", test.err, got, test.code)
		}
	}
}
