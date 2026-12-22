package client

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	clusterapi "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/cluster"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	insidepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/inside"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

func output(text string) *insidepb.Written {
	return &insidepb.Written{Written: &insidepb.Written_Output{Output: []byte(text)}}
}

func complaint(text string) *insidepb.Written {
	return &insidepb.Written{Written: &insidepb.Written_Errors{Errors: []byte(text)}}
}

func exited(code int32) *insidepb.Written {
	return &insidepb.Written{Written: &insidepb.Written_Exited{Exited: &insidepb.Exited{Exited: &insidepb.Exited_Code{Code: code}}}}
}

func killed(signal string) *insidepb.Written {
	return &insidepb.Written{Written: &insidepb.Written_Exited{Exited: &insidepb.Exited{Exited: &insidepb.Exited_Signal{Signal: signal}}}}
}

func TestExec(t *testing.T) {
	noUser := detailed(t, codes.InvalidArgument, "", &insidepb.NoSuchUser{User: "web"})
	for _, test := range []struct {
		name    string
		answers []*insidepb.Written
		end     error
		most    int
		want    ExecResult
		code    string
		class   Class
	}{
		{name: "it succeeds", answers: []*insidepb.Written{output("h"), output("i\n"), exited(0)}, want: ExecResult{Output: []byte("hi\n")}},
		{name: "it fails", answers: []*insidepb.Written{output("hi\n"), complaint("bad\n"), exited(3)}, want: ExecResult{Output: []byte("hi\n"), Errors: []byte("bad\n"), Code: 3}},
		{name: "a signal ends it", answers: []*insidepb.Written{killed("KILL")}, want: ExecResult{Signal: "KILL"}},
		{name: "it says too much", answers: []*insidepb.Written{output("abc"), output("def"), output("ghi"), complaint("xyz"), exited(0)}, most: 4, want: ExecResult{Output: []byte("abcd"), Errors: []byte("xyz"), Truncated: true}},
		{name: "exactly as much as fits", answers: []*insidepb.Written{output("abcd"), exited(0)}, most: 4, want: ExecResult{Output: []byte("abcd")}},
		{name: "the stream ends early", answers: []*insidepb.Written{output("h")}, want: ExecResult{Output: []byte("h")}, code: CodeOutcomeUnknown, class: Unavailable},
		{name: "another caller takes it", answers: []*insidepb.Written{{Written: &insidepb.Written_Taken{Taken: &insidepb.Taken{}}}}, code: CodeOutcomeUnknown, class: Unavailable},
		{name: "it says it ended, and not how", answers: []*insidepb.Written{{Written: &insidepb.Written_Exited{Exited: &insidepb.Exited{}}}}, code: CodeOutcomeUnknown, class: Unavailable},
		{name: "no such user", end: noUser, code: "no-such-user", class: Invalid},
	} {
		t.Run(test.name, func(t *testing.T) {
			w := serve(t, func(s *grpc.Server) {
				insidepb.RegisterInsideServer(s, &insides{exec: func(stream insidepb.Inside_ExecServer) error {
					for _, answer := range test.answers {
						if err := stream.Send(answer); err != nil {
							return err
						}
					}
					return test.end
				}})
			})
			got, err := w.client(t, Config{}).Exec(within(t, 5*time.Second), "mch_1", []string{"x"}, ExecOptions{MaxOutput: test.most})
			if test.code != "" {
				wantCode(t, err, test.code, test.class)
			} else if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got.Output, test.want.Output) || !bytes.Equal(got.Errors, test.want.Errors) ||
				got.Truncated != test.want.Truncated || got.Code != test.want.Code || got.Signal != test.want.Signal {
				t.Errorf("got %+v, want %+v", got, test.want)
			}
		})
	}
}

// The start carries every option, and the input comes back whole though it is larger than what the
// connection holds and the command answers while it reads.
func TestExecStartAndInput(t *testing.T) {
	input := bytes.Repeat([]byte("0123456789abcdef"), 40<<10) // 640 KiB
	w := serve(t, func(s *grpc.Server) {
		insidepb.RegisterInsideServer(s, &insides{exec: func(stream insidepb.Inside_ExecServer) error {
			first, err := stream.Recv()
			if err != nil {
				return err
			}
			want := &insidepb.ExecStart{Machine: "mch_1", Exec: &insidepb.Exec{
				Command: []string{"cat", "-"}, Cwd: proto.String("/srv"), User: proto.String("web"),
				Env: map[string]string{"A": "1"}, Timeout: proto.Uint64(2),
			}}
			if !proto.Equal(first.GetStart(), want) {
				t.Errorf("the start is %v, want %v", first.GetStart(), want)
			}
			for {
				request, err := stream.Recv()
				if err != nil {
					return err // EOF too: the sending side may not be closed before the command has ended
				}
				if request.GetTyped().GetEnd() {
					return stream.Send(exited(0))
				}
				if err := stream.Send(output(string(request.GetTyped().GetBytes()))); err != nil {
					return err
				}
			}
		}})
	})
	got, err := w.client(t, Config{}).Exec(within(t, 5*time.Second), "mch_1", []string{"cat", "-"}, ExecOptions{
		Cwd: "/srv", User: "web", Env: map[string]string{"A": "1"}, Timeout: 1001 * time.Millisecond, Input: input,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got.Output, input) || got.Truncated {
		t.Errorf("%d bytes came back of %d", len(got.Output), len(input))
	}
}

func TestExecEndsWithTheContext(t *testing.T) {
	w := serve(t, func(s *grpc.Server) {
		insidepb.RegisterInsideServer(s, &insides{exec: func(stream insidepb.Inside_ExecServer) error {
			<-stream.Context().Done()
			return stream.Context().Err()
		}})
	})
	_, err := w.client(t, Config{}).Exec(within(t, 50*time.Millisecond), "mch_1", []string{"sleep", "60"}, ExecOptions{})
	wantCode(t, err, CodeTimedOut, Unavailable)
	if !errors.Is(err, context.DeadlineExceeded) || !MayHaveHappened(err) {
		t.Errorf("%v does not match context.DeadlineExceeded", err)
	}
}

func TestGuestCall(t *testing.T) {
	want := &modelpb.Disk{Id: "dsk_1", Size: 1 << 30, Name: strings.Repeat("n", 1000), Ready: true}
	whole, err := proto.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name   string
		chunks [][]byte
		end    error
		code   string
		class  Class
		empty  bool
	}{
		{name: "one chunk", chunks: [][]byte{whole}},
		{name: "split in the middle of a field", chunks: [][]byte{whole[:3], whole[3:500], {}, whole[500:]}},
		{name: "an empty answer", chunks: [][]byte{{}}, empty: true},
		{name: "no chunk at all", empty: true},
		{name: "not a message", chunks: [][]byte{{0xff}}, code: "internal", class: Unavailable},
		{name: "the service refuses", end: status.Error(codes.FailedPrecondition, "table 3 is older than table 4"), code: "table-3-is-older-than-table-4", class: Conflict},
		{name: "it fails half way", chunks: [][]byte{whole[:10]}, end: detailed(t, codes.Unavailable, "", &insidepb.Unreachable{}), code: "unreachable", class: Unavailable},
		{name: "no such service", end: detailed(t, codes.NotFound, "", &insidepb.NoSuchService{Service: "vxlet-agent"}), code: "no-such-service", class: Missing},
	} {
		t.Run(test.name, func(t *testing.T) {
			w := serve(t, func(s *grpc.Server) {
				insidepb.RegisterInsideServer(s, &insides{call: func(stream insidepb.Inside_CallServer) error {
					start, err := stream.Recv()
					if err != nil {
						return err
					}
					wanted := &insidepb.CallStart{Machine: "mch_1", Service: "vxlet-agent", Method: diskpb.Disk_Get_FullMethodName}
					if !proto.Equal(start.GetStart(), wanted) {
						t.Errorf("the start is %v", start)
					}
					body, err := stream.Recv()
					if err != nil {
						return err
					}
					var request diskpb.GetRequest
					if err := proto.Unmarshal(body.GetChunk().GetBytes(), &request); err != nil || request.GetDisk() != "dsk_1" {
						t.Errorf("the request is %v, %v", &request, err)
					}
					if _, err := stream.Recv(); err != io.EOF {
						t.Errorf("after the request came %v, want the end", err)
					}
					for _, chunk := range test.chunks {
						if err := stream.Send(&insidepb.Chunk{Bytes: chunk}); err != nil {
							return err
						}
					}
					return test.end
				}})
			})
			// Any generated client works over a GuestConn; the one for disks is at hand here.
			guest := diskpb.NewDiskClient(w.client(t, Config{}).GuestConn("mch_1", "vxlet-agent"))
			got, err := guest.Get(within(t, 5*time.Second), &diskpb.GetRequest{Disk: "dsk_1"})
			switch {
			case test.code != "":
				wantCode(t, err, test.code, test.class)
			case err != nil:
				t.Fatal(err)
			case test.empty:
				if !proto.Equal(got, &modelpb.Disk{}) {
					t.Errorf("got %v, want an empty message", got)
				}
			case !proto.Equal(got, want):
				t.Errorf("got %v", got)
			}
		})
	}
}

func TestGuestStreamsAreRefused(t *testing.T) {
	guest := clusterapi.NewClusterClient(New(nil).GuestConn("mch_1", "vxlet-agent"))
	_, err := guest.Events(context.Background(), &clusterapi.EventsRequest{})
	wantCode(t, err, CodeNotInAPI, Unavailable)
	if !isStatus(err, codes.Unimplemented) {
		t.Errorf("its code is %v", status.Code(err))
	}
}
