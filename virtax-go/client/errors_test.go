package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/known/anypb"

	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	accesspb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/access"
	insidepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/inside"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

func withAny(t *testing.T, code codes.Code, message string, detail *anypb.Any) error {
	t.Helper()
	p := status.New(code, message).Proto()
	p.Details = append(p.Details, detail)
	return status.FromProto(p).Err()
}

func TestByReason(t *testing.T) {
	// The counts of the tables in failures.ts of v0.1.18, and the reason that a server of v0.1.22 was seen to give.
	if len(byReason) != 149+1 || len(known) != 139 {
		t.Errorf("byReason has %d entries and known %d, want 150 and 139", len(byReason), len(known))
	}
	for reason, code := range byReason {
		f := wantCode(t, FromError(status.Error(codes.FailedPrecondition, reason)), code, Conflict)
		if f.Known() != known[code] {
			t.Errorf("%s: Known() is %v", code, f.Known())
		}
		if f.Message != reason {
			t.Errorf("%s: the message became %q", code, f.Message)
		}
	}
	// Some by hand, as the loop only shows that the table is used.
	for reason, code := range map[string]string{
		"no control node is leading right now":                 "no-leader",
		"no such machine":                                      "no-such-machine",
		"the call does not prove who is calling":               "unproven",
		"the point could not be kept, and never becomes ready": "point-failed",
	} {
		if byReason[reason] != code {
			t.Errorf("byReason[%q] = %q, want %q", reason, byReason[reason], code)
		}
	}
}

func TestRenamed(t *testing.T) {
	want := map[string]string{
		"DiskHeld":     "disk-held-by-point",
		"Mismatch":     "devices-do-not-line-up",
		"NotDrained":   "node-not-drained",
		"NoInit":       "no-init-inside",
		"NotWorker":    "not-a-worker",
		"Unneeded":     "unneeded-certificate",
		"NoSuchSshKey": "no-such-ssh-key",
	}
	if len(renamed) != len(want) {
		t.Errorf("renamed has %d entries, want %d", len(renamed), len(want))
	}
	for name, code := range want {
		detail := &anypb.Any{TypeUrl: "type.googleapis.com/virtax.not.linked." + name}
		f := wantCode(t, FromError(withAny(t, codes.FailedPrecondition, "", detail)), code, Conflict)
		if !f.Known() {
			t.Errorf("%s is not known", code)
		}
	}
}

func TestKebab(t *testing.T) {
	for name, want := range map[string]string{
		"NoSuchMachine":              "no-such-machine",
		"NotAKey":                    "not-a-key",
		"NotAVni":                    "not-a-vni",
		"GicV2Processors":            "gic-v2-processors",
		"NoInterruptControllerThere": "no-interrupt-controller-there",
		"IoError":                    "io-error",
		"HTTPProxy":                  "http-proxy",
	} {
		if got := kebab(name); got != want {
			t.Errorf("kebab(%q) = %q, want %q", name, got, want)
		}
	}
}

func TestClassAndCodeWithoutDetail(t *testing.T) {
	for _, test := range []struct {
		grpc    codes.Code
		message string
		class   Class
		code    string
	}{
		{codes.InvalidArgument, "a new reason", Invalid, "a-new-reason"},
		{codes.OutOfRange, "", Invalid, "invalid"},
		{codes.NotFound, "", Missing, "missing"},
		{codes.FailedPrecondition, "Not now, please!", Conflict, "not-now-please"},
		{codes.AlreadyExists, "", Conflict, "conflict"},
		{codes.Aborted, "", Conflict, "conflict"},
		{codes.ResourceExhausted, "", Exhausted, "exhausted"},
		{codes.PermissionDenied, "", Forbidden, "forbidden"},
		{codes.Unauthenticated, "", Forbidden, "forbidden"},
		{codes.Unavailable, "", Unavailable, "unreachable"},
		{codes.Unimplemented, "unknown method Pin", Unavailable, CodeNotInAPI},
		{codes.Internal, "a bug", Unavailable, "a-bug"},
		{codes.Unknown, "", Unavailable, "unreachable"},
		{codes.DataLoss, "", Unavailable, "unreachable"},
	} {
		f := wantCode(t, FromError(status.Error(test.grpc, test.message)), test.code, test.class)
		if f.Known() {
			t.Errorf("%v %q: a code made up here counts as known", test.grpc, test.message)
		}
		if f.GRPC != test.grpc || !isStatus(f, test.grpc) {
			t.Errorf("%v: the gRPC code became %v, and %v in the status", test.grpc, f.GRPC, status.Code(f))
		}
	}
}

func TestTransportErrors(t *testing.T) {
	const wrapped = `connection error: desc = "`
	for _, test := range []struct {
		grpc    codes.Code
		message string
		code    string
	}{
		{codes.Unavailable, wrapped + `transport: Error while dialing: dial tcp 127.0.0.1:7400: connect: connection refused"`, CodeAPIUnreachable},
		{codes.Unavailable, "last connection error: " + wrapped + `transport: Error while dialing: i/o timeout"`, CodeAPIUnreachable},
		{codes.Unavailable, wrapped + `transport: authentication handshake failed: EOF"`, CodeAPIUnreachable},
		{codes.Unavailable, wrapped + `transport: authentication handshake failed: tls: failed to verify certificate: x509: certificate signed by unknown authority"`, CodeCertificateRefused},
		{codes.Unavailable, wrapped + `error reading server preface: EOF"`, CodeAPIUnreachable},
		{codes.Unavailable, `name resolver error: dns: A record lookup error: no such host`, CodeAPIUnreachable},
		{codes.Unavailable, `the connection is draining`, CodeAPIUnreachable},
		{codes.Unavailable, `stream terminated by RST_STREAM with error code: REFUSED_STREAM`, CodeAPIUnreachable},
		{codes.Unavailable, wrapped + `error reading from server: EOF"`, CodeConnectionLost},
		{codes.Unavailable, `error reading from server: read tcp: connection reset by peer`, CodeConnectionLost},
		{codes.Unavailable, `closing transport due to: x, received prior goaway: y`, CodeConnectionLost},
		{codes.Unavailable, `transport is closing`, CodeConnectionLost},
		{codes.Unavailable, wrapped + `keepalive ping failed to receive ACK within timeout"`, CodeConnectionLost},
		{codes.Internal, `stream terminated by RST_STREAM with error code: INTERNAL_ERROR`, CodeConnectionLost},
		{codes.Canceled, `stream terminated by RST_STREAM with error code: CANCEL`, CodeConnectionLost},
		{codes.DeadlineExceeded, `stream terminated by RST_STREAM with error code: CANCEL`, CodeTimedOut},
		{codes.Internal, `server closed the stream without sending trailers`, CodeConnectionLost},
		{codes.Unavailable, `unexpected HTTP status code received from server: 502 (Bad Gateway)`, CodeConnectionLost},
		{codes.Canceled, `grpc: the client connection is closing`, CodeClosed},
		{codes.Canceled, `context canceled`, CodeCancelled},
		{codes.DeadlineExceeded, `context deadline exceeded`, CodeTimedOut},
	} {
		f := wantCode(t, FromError(status.Error(test.grpc, test.message)), test.code, Unavailable)
		if !f.Known() {
			t.Errorf("%s: %s is not known", test.message, f.Code)
		}
		if got := errors.Is(f, context.Canceled); got != (test.code == CodeCancelled) {
			t.Errorf("%s: errors.Is(context.Canceled) is %v", test.message, got)
		}
		if got := errors.Is(f, context.DeadlineExceeded); got != (test.code == CodeTimedOut) {
			t.Errorf("%s: errors.Is(context.DeadlineExceeded) is %v", test.message, got)
		}
	}
}

func TestDetails(t *testing.T) {
	for _, test := range []struct {
		grpc   codes.Code
		detail proto.Message
		class  Class
		code   string
	}{
		{codes.NotFound, &modelpb.NoSuchMachine{Machine: "mch_1"}, Missing, "no-such-machine"},
		{codes.ResourceExhausted, &modelpb.NoRoom{Why: proto.String("full")}, Exhausted, "no-room"},
		{codes.FailedPrecondition, &modelpb.DiskHeld{Disk: "dsk_1", Point: "pnt_1"}, Conflict, "disk-held-by-point"},
		{codes.InvalidArgument, &modelpb.OverLimit{What: modelpb.OverLimit_WHAT_LABELS}, Invalid, "over-limit"},
		{codes.PermissionDenied, &accesspb.Unproven{}, Forbidden, "unproven"},
		{codes.Unavailable, &clusterpb.NoLeader{}, Unavailable, CodeNoLeader},
		{codes.Unavailable, &clusterpb.OutcomeUnknown{Why: "x"}, Unavailable, CodeOutcomeUnknown},
		{codes.Unavailable, &insidepb.Unreachable{Machine: "mch_1"}, Unavailable, "unreachable"},
	} {
		// The message names another failure, to show that the detail wins.
		f := wantCode(t, FromError(detailed(t, test.grpc, "no such zone", test.detail)), test.code, test.class)
		if !proto.Equal(f.Detail, test.detail) {
			t.Errorf("%s: the detail became %v", test.code, f.Detail)
		}
		if !f.Known() {
			t.Errorf("%s is not known", test.code)
		}
		if got := status.Convert(f); len(got.Details()) != 1 {
			t.Errorf("%s: its status has %d details, want 1", test.code, len(got.Details()))
		}
	}
}

func TestUnknownDetail(t *testing.T) {
	sent := &anypb.Any{TypeUrl: "type.googleapis.com/virtax.machine.NoSuchThing", Value: []byte{10, 1, 'x'}}
	f := wantCode(t, FromError(withAny(t, codes.NotFound, "no such thing", sent)), "no-such-thing", Missing)
	if !proto.Equal(f.Detail, sent) {
		t.Errorf("the detail is %v, want it as it came", f.Detail)
	}
	if f.Known() {
		t.Error("a new failure counts as known")
	}

	// One whose type is known here but whose bytes are not its own.
	bad := &anypb.Any{TypeUrl: "type.googleapis.com/virtax.machine.NoSuchMachine", Value: []byte{0xff}}
	f = wantCode(t, FromError(withAny(t, codes.NotFound, "", bad)), "no-such-machine", Missing)
	if _, ok := f.Detail.(*anypb.Any); !ok {
		t.Errorf("the detail is a %T, want an Any", f.Detail)
	}
}

func TestFromErrorLeavesOthersAlone(t *testing.T) {
	other := errors.New("a local error")
	failure := &Failure{Class: Missing, Code: "no-such-disk"}
	around := fmt.Errorf("make the root disk: %w", failure)
	for _, err := range []error{nil, io.EOF, other, failure, around} {
		if got := FromError(err); got != err {
			t.Errorf("FromError(%v) = %v", err, got)
		}
	}
	if !Is(around, "no-such-disk") || !IsClass(around, Missing) || Is(around, "no-such-machine") || Is(nil, "") || IsClass(other, Missing) {
		t.Error("Is or IsClass is wrong about a wrapped failure")
	}
}

func TestFromErrorTakesContextErrors(t *testing.T) {
	err := FromError(fmt.Errorf("while waiting: %w", context.Canceled))
	wantCode(t, err, CodeCancelled, Unavailable)
	if !errors.Is(err, context.Canceled) || !isStatus(err, codes.Canceled) {
		t.Errorf("%v does not match context.Canceled", err)
	}
	err = FromError(context.DeadlineExceeded)
	wantCode(t, err, CodeTimedOut, Unavailable)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("%v does not match context.DeadlineExceeded", err)
	}
}

func TestStatusOfAFailureMadeByHand(t *testing.T) {
	f := &Failure{Class: Missing, Code: "no-such-machine", Detail: &modelpb.NoSuchMachine{Machine: "mch_1"}}
	if !isStatus(f, codes.NotFound) {
		t.Errorf("its code is %v, want NotFound", status.Code(f))
	}
	if f.Error() != "no-such-machine" {
		t.Errorf("Error() is %q, want the code as there is no message", f.Error())
	}
	back := wantCode(t, FromError(f.GRPCStatus().Err()), "no-such-machine", Missing)
	if !proto.Equal(back.Detail, f.Detail) {
		t.Errorf("the detail came back as %v", back.Detail)
	}
}

func TestMayHaveHappened(t *testing.T) {
	for code, want := range map[string]bool{
		CodeOutcomeUnknown: true, CodeConnectionLost: true, CodeTimedOut: true, CodeCancelled: true, CodeClosed: true,
		CodeNoLeader: false, CodeAPIUnreachable: false, "no-room": false,
	} {
		if got := MayHaveHappened(&Failure{Code: code}); got != want {
			t.Errorf("MayHaveHappened(%s) = %v", code, got)
		}
	}
}

// Every method whose name says that it reads has to be in readOnly, so that one a new release adds is
// not forgotten, and nothing else may be in it.
func TestReadOnlyCoversTheAPI(t *testing.T) {
	reads := []string{"Get", "List", "Ready", "Nodes", "Node", "Version", "Pool", "Totals", "Events", "Leadership",
		"Stat", "Read", "Realpath", "Logs", "Moving", "Me", "Provider"}
	found := map[string]bool{}
	protoregistry.GlobalFiles.RangeFiles(func(file protoreflect.FileDescriptor) bool {
		if !strings.HasPrefix(string(file.Package()), "virtax.control.") {
			return true
		}
		for i := range file.Services().Len() {
			service := file.Services().Get(i)
			for j := range service.Methods().Len() {
				method := service.Methods().Get(j)
				name := string(method.Name())
				is := strings.HasPrefix(name, "Get") || strings.HasPrefix(name, "List")
				for _, read := range reads {
					is = is || name == read
				}
				full := fmt.Sprintf("/%s/%s", service.FullName(), name)
				if readOnly[full] != is {
					t.Errorf("%s: readOnly is %v, and its name says %v", full, readOnly[full], is)
				}
				found[full] = true
			}
		}
		return true
	})
	for method := range readOnly {
		if !found[method] {
			t.Errorf("%s is in readOnly and not in the API", method)
		}
	}
}
