// The mapping from a gRPC status to a failure is ported from virtax v0.1.18,
// sdk/typescript/src/internal/failures.ts and errors.ts.
// Copyright the virtax authors, licensed under the Apache License, Version 2.0; see
// ../proto/LICENSE-Apache-2.0.txt. Changed: rewritten in Go, and extended with the errors that
// grpc-go itself makes.

package client

import (
	"context"
	"errors"
	"io"
	"regexp"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	// Linked in so that a detail from these packages decodes too. The packages of the control API
	// are imported by client.go.
	_ "github.com/Manuel-dev01/vxlet/virtax-go/gen/files"
	_ "github.com/Manuel-dev01/vxlet/virtax-go/gen/init"
	_ "github.com/Manuel-dev01/vxlet/virtax-go/gen/virtax"
)

// Class says what kind of failure it is, and so what a caller can do about it.
type Class string

// The classes, as the TypeScript SDK names them.
const (
	Invalid     Class = "invalid"     // the request is wrong
	Missing     Class = "missing"     // something it names does not exist
	Conflict    Class = "conflict"    // not possible in the present state
	Exhausted   Class = "exhausted"   // no room, no address or no port is left
	Forbidden   Class = "forbidden"   // not proven, or not allowed
	Unavailable Class = "unavailable" // not possible now
)

// Codes that callers test for most, and those that this client gives without the cluster having
// said them. Every other code is a detail's name in kebab case, such as "no-such-machine".
const (
	CodeNoLeader = "no-leader" // an election is under way, and nothing was changed

	CodeNoAPI              = "no-api"              // no endpoint was given
	CodeBadConfig          = "bad-config"          // the endpoint, the key or the CA cannot be used
	CodeAPIUnreachable     = "api-unreachable"     // the request was never sent
	CodeCertificateRefused = "certificate-refused" // TLS did not accept the API's certificate
	CodeConnectionLost     = "connection-lost"     // it broke after the request may have been sent
	CodeTimedOut           = "timed-out"           // the call's deadline passed
	CodeCancelled          = "cancelled"           // the call's context was cancelled
	CodeClosed             = "closed"              // the client was closed
	CodeOutcomeUnknown     = "outcome-unknown"     // the change may or may not have happened
	CodeNotInAPI           = "not-in-api"          // the cluster is older than this client

	CodeNeverReady  = "never-ready"  // the disk could not be made
	CodePointFailed = "point-failed" // the point could not be kept
	CodeCalledOff   = "called-off"   // the cluster gave up on what was asked of the machine
	CodeOvertaken   = "overtaken"    // the machine is wanted in another phase
)

// Failure is why a call failed.
type Failure struct {
	Class   Class
	Code    string // such as "no-such-machine": the same strings as in the TypeScript SDK
	Message string // a sentence for a person
	// Detail is the message that came with the failure, such as *modelpb.NoSuchMachine. It is an
	// *anypb.Any when this client does not know its type, and nil when none came.
	Detail proto.Message
	GRPC   codes.Code

	status   *status.Status // as it came, for GRPCStatus
	cause    error          // the context's error, when the context ended the call
	proposed bool           // the code was made up from a message nobody listed
}

// Error is the message, or the code when the message is empty.
func (f *Failure) Error() string {
	if f.Message == "" {
		return f.Code
	}
	return f.Message
}

// Unwrap gives the context's error for a call that its context ended, so that errors.Is works with
// context.Canceled and context.DeadlineExceeded.
func (f *Failure) Unwrap() error {
	switch {
	case f.cause != nil:
		return f.cause
	case f.Code == CodeCancelled:
		return context.Canceled
	case f.Code == CodeTimedOut:
		return context.DeadlineExceeded
	}
	return nil
}

// GRPCStatus lets status.FromError read a Failure, so a server can pass one on as it came.
func (f *Failure) GRPCStatus() *status.Status {
	if f.status != nil {
		return f.status
	}
	code := f.GRPC
	if code == codes.OK { // a Failure is never a success, also when it was made by hand
		code = grpcCode(f.Class)
	}
	st := status.New(code, f.Error())
	if f.Detail == nil {
		return st
	}
	detail, ok := f.Detail.(*anypb.Any)
	if !ok {
		var err error
		if detail, err = anypb.New(f.Detail); err != nil {
			return st
		}
	}
	p := st.Proto()
	p.Details = append(p.Details, detail)
	return status.FromProto(p)
}

// Known says whether the code is one the TypeScript SDK lists. A code that is not may change with
// a release of the cluster, as it is made from a type or a sentence that is new to this client.
func (f *Failure) Known() bool { return !f.proposed && known[f.Code] }

// Is says whether err is a failure with this code.
func Is(err error, code string) bool {
	f, ok := errors.AsType[*Failure](FromError(err))
	return ok && f.Code == code
}

// IsClass says whether err is a failure of this class.
func IsClass(err error, class Class) bool {
	f, ok := errors.AsType[*Failure](FromError(err))
	return ok && f.Class == class
}

// MayHaveHappened says whether a change that failed with err may have been made all the same. The
// caller then has to look before asking again: this client never repeats such a change itself.
func MayHaveHappened(err error) bool {
	f, ok := errors.AsType[*Failure](FromError(err))
	if !ok {
		return false
	}
	switch f.Code {
	case CodeOutcomeUnknown, CodeConnectionLost, CodeTimedOut, CodeCancelled, CodeClosed:
		return true
	}
	return false
}

// FromError turns the error of a call into a *Failure. An error that holds a *Failure already stays
// as it is, and so do io.EOF, which is how a stream ends well, and an error that is neither a gRPC
// status nor a context's.
func FromError(err error) error {
	if err == nil || err == io.EOF {
		return err
	}
	if _, ok := errors.AsType[*Failure](err); ok {
		return err
	}
	// Not status.FromError: it puts what wraps the error into the message, and byReason needs the
	// message as it came.
	if s, ok := errors.AsType[interface {
		error
		GRPCStatus() *status.Status
	}](err); ok {
		if st := s.GRPCStatus(); st != nil && st.Code() != codes.OK {
			return fromStatus(st)
		}
	}
	switch {
	case errors.Is(err, context.Canceled):
		return &Failure{Class: Unavailable, Code: CodeCancelled, Message: err.Error(), GRPC: codes.Canceled, cause: err}
	case errors.Is(err, context.DeadlineExceeded):
		return &Failure{Class: Unavailable, Code: CodeTimedOut, Message: err.Error(), GRPC: codes.DeadlineExceeded, cause: err}
	}
	return err
}

func fromStatus(st *status.Status) *Failure {
	f := &Failure{Class: classOf(st.Code()), Message: st.Message(), GRPC: st.Code(), status: st}
	if details := st.Proto().GetDetails(); len(details) > 0 { // the API sends exactly one
		detail := details[0]
		f.Code = codeOf(shortName(detail.GetTypeUrl()))
		if m, err := detail.UnmarshalNew(); err == nil {
			f.Detail = m
		} else {
			f.Detail = detail
		}
		return f
	}
	if code, ok := byReason[f.Message]; ok {
		f.Code = code
		return f
	}
	if code := transportCode(st); code != "" {
		f.Class, f.Code = Unavailable, code
		return f
	}
	switch {
	case f.GRPC == codes.Unimplemented:
		f.Code = CodeNotInAPI
	case f.Message == "" && f.Class == Unavailable:
		f.Code = "unreachable"
	case f.Message == "":
		f.Code = string(f.Class)
	default:
		f.Code = slug(f.Message)
	}
	f.proposed = true
	return f
}

func classOf(code codes.Code) Class {
	switch code {
	case codes.InvalidArgument, codes.OutOfRange:
		return Invalid
	case codes.NotFound:
		return Missing
	case codes.FailedPrecondition, codes.AlreadyExists, codes.Aborted:
		return Conflict
	case codes.ResourceExhausted:
		return Exhausted
	case codes.PermissionDenied, codes.Unauthenticated:
		return Forbidden
	}
	return Unavailable
}

func grpcCode(class Class) codes.Code {
	switch class {
	case Invalid:
		return codes.InvalidArgument
	case Missing:
		return codes.NotFound
	case Conflict:
		return codes.FailedPrecondition
	case Exhausted:
		return codes.ResourceExhausted
	case Forbidden:
		return codes.PermissionDenied
	}
	return codes.Unavailable
}

// The errors grpc-go makes for a connection are told apart by their words alone: they all have the
// code Unavailable. These are the words of v1.86, from internal/transport and balancer/pickfirst.
const connectionError = `connection error: desc = "`

// neverSent begins the errors of a connection that was not made, or that took no more requests.
var neverSent = []string{
	"transport: Error while dialing",
	"transport: error while dialing",
	"transport: authentication handshake failed",
	"transport: failed to write client preface",
	"transport: preface mismatch",
	"transport: failed to write initial settings frame",
	"transport: failed to write window update",
	"error reading server preface",
	"initial http2 frame from server is not a settings frame",
	"name resolver error",
	"produced zero addresses",
	"the connection is draining",
	"the stream is rejected because server is draining the connection",
	"stream terminated by RST_STREAM with error code: REFUSED_STREAM", // HTTP/2: not processed
}

// broken begins the errors of a connection or a stream that broke under a call.
var broken = []string{
	connectionError,
	"error reading from server",
	"closing transport due to",
	"transport is closing",
	"keepalive ping failed",
	"stream terminated by RST_STREAM",
	"server closed the stream without sending trailers",
	"unexpected HTTP status code received from server: 5",
}

// transportCode gives the code of an error that grpc-go made on this side, and "" for one that came
// from the server.
func transportCode(st *status.Status) string {
	switch {
	case st.Code() == codes.DeadlineExceeded:
		return CodeTimedOut
	case strings.HasPrefix(st.Message(), "grpc: the client connection is closing"):
		return CodeClosed
	}
	said := strings.TrimPrefix(st.Message(), "last connection error: ")
	if inner := strings.TrimPrefix(said, connectionError); hasPrefix(inner, neverSent) {
		if strings.HasPrefix(inner, "transport: authentication handshake failed") &&
			(strings.Contains(inner, "x509:") || strings.Contains(inner, "certificate")) {
			return CodeCertificateRefused
		}
		return CodeAPIUnreachable
	}
	if hasPrefix(said, broken) {
		return CodeConnectionLost
	}
	// After the words above: a server that resets a stream with CANCEL gives this code as well, and
	// then nobody here cancelled anything.
	if st.Code() == codes.Canceled {
		return CodeCancelled
	}
	return ""
}

func hasPrefix(s string, prefixes []string) bool {
	for _, prefix := range prefixes {
		if strings.HasPrefix(s, prefix) {
			return true
		}
	}
	return false
}

// sent corrects a failure by what is known of the call: whether any of it reached a connection. That
// is firmer than the words of the error, and a change is only repeated on this ground.
func (f *Failure) sent(reached bool) *Failure {
	if f.Detail != nil || f.GRPC != codes.Unavailable {
		return f
	}
	code := f.Code
	switch {
	case !reached && code != CodeCertificateRefused:
		code = CodeAPIUnreachable
	case reached && (code == CodeAPIUnreachable || code == CodeCertificateRefused):
		code = CodeConnectionLost
	}
	if code == f.Code {
		return f
	}
	changed := *f
	changed.Code, changed.proposed = code, false
	return &changed
}

// endedBy is the failure when the context ended while the call waited to be repeated. The code still
// says what the last try met, and errors.Is finds the context's error.
func (f *Failure) endedBy(cause error) *Failure {
	changed := *f
	changed.cause = cause
	return &changed
}

// shortName is the message's name without its package, from a type URL. It does not need the type
// to be linked in.
func shortName(url string) string {
	name := url[strings.LastIndexByte(url, '/')+1:]
	return name[strings.LastIndexByte(name, '.')+1:]
}

func codeOf(name string) string {
	if code, ok := renamed[name]; ok {
		return code
	}
	return kebab(name)
}

var (
	lowerUpper = regexp.MustCompile(`([a-z0-9])([A-Z])`)
	upperWord  = regexp.MustCompile(`([A-Z])([A-Z][a-z])`)
	notPlain   = regexp.MustCompile(`[^a-z0-9]+`)
)

func kebab(name string) string {
	name = lowerUpper.ReplaceAllString(name, "${1}-${2}")
	return strings.ToLower(upperWord.ReplaceAllString(name, "${1}-${2}"))
}

func slug(message string) string {
	return strings.Trim(notPlain.ReplaceAllString(strings.ToLower(message), "-"), "-")
}
