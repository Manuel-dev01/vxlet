package fakecontrol

import (
	"google.golang.org/protobuf/proto"

	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	insidepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/inside"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
	virtaxpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/virtax"
)

// failure is an error as control sends it: a class, a sentence and one detail. It is read back from its
// status, so that it has the code a client gives it.
func failure(class client.Class, message string, detail proto.Message) error {
	made := &client.Failure{Class: class, Message: message, Detail: detail}
	return client.FromError(made.GRPCStatus().Err())
}

// NoLeader is the failure while a leader is elected. Nothing was changed.
func NoLeader() error {
	return failure(client.Unavailable, "no control node is leading right now", &clusterpb.NoLeader{})
}

// OutcomeUnknown is the failure when a change may or may not have been made. Give it to FailNext for
// one that was not, and to FailNextAfterChange for one that was.
func OutcomeUnknown(why string) error {
	return failure(client.Unavailable, "the change may or may not have been made: ask again before trying again",
		&clusterpb.OutcomeUnknown{Why: why})
}

// NoRoom is the failure when no worker can take a machine.
func NoRoom(why string) error {
	return failure(client.Exhausted, "no worker has room for the machine", &modelpb.NoRoom{Why: proto.String(why)})
}

func notGiven(field string) error {
	return failure(client.Invalid, "the request leaves out "+field, &virtaxpb.NotGiven{Field: field})
}

func overLimit(what modelpb.OverLimit_What) error {
	return failure(client.Invalid, "a name, a label or a tag is longer than it may be, or there are too many of something",
		&modelpb.OverLimit{What: what})
}

func noSuchMachine(id string) error {
	return failure(client.Missing, "no such machine", &modelpb.NoSuchMachine{Machine: id})
}

func noSuchDisk(id string) error {
	return failure(client.Missing, "no such disk", &modelpb.NoSuchDisk{Disk: id})
}

func noSuchPoint(id string) error {
	return failure(client.Missing, "no such point", &modelpb.NoSuchPoint{Point: id})
}

func noSuchNetwork(id string) error {
	return failure(client.Missing, "no such network", &modelpb.NoSuchNetwork{Network: id})
}

func noSuchNode(name string) error {
	return failure(client.Missing, "no such node", &clusterpb.NoSuchNode{Node: name})
}

func noSuchStore(id string) error {
	return failure(client.Missing, "no such secret store", &modelpb.NoSuchStore{Store: id})
}

func noSuchSecret(ref *modelpb.SecretRef) error {
	return failure(client.Missing, "no such secret", &modelpb.NoSuchSecret{Secret: ref})
}

func secretInUse(ref *modelpb.SecretRef) error {
	return failure(client.Conflict, "something still refers to the secret", &modelpb.SecretInUse{Secret: ref})
}

func noSuchDevice(name string) error {
	return failure(client.Missing, "the machine has no block or net of this name", &modelpb.NoSuchDevice{Name: name})
}

func diskNotReady(id string) error {
	return failure(client.Conflict, "it is still being made", &modelpb.NotReady{What: &modelpb.NotReady_Disk{Disk: id}})
}

func pointNotReady(id string) error {
	return failure(client.Conflict, "it is still being made", &modelpb.NotReady{What: &modelpb.NotReady_Point{Point: id}})
}

func neverReady(id, why string) error {
	return failure(client.Conflict, "the disk could not be made, and never becomes ready", &modelpb.NeverReady{Disk: id, Why: why})
}

func diskFrozen(id string) error {
	return failure(client.Conflict, "a frozen disk can be copied, and no machine can have it as a block", &modelpb.DiskFrozen{Disk: id})
}

func diskInUse(id, machine string) error {
	return failure(client.Conflict, "a machine has the disk as a block", &modelpb.DiskInUse{Disk: id, Machine: machine})
}

func mismatch(device string) error {
	return failure(client.Conflict, "the devices do not line up with the point the machine is to start from", &modelpb.Mismatch{Device: device})
}

func addressTaken(address string) error {
	return failure(client.Conflict, "another net in the cluster has the address", &modelpb.AddressTaken{Address: address})
}

func noInit(machine string) error {
	return failure(client.Conflict, "nothing of virtax runs inside an efi machine", &modelpb.NoInit{Machine: machine})
}

func unreachable(machine string) error {
	return failure(client.Unavailable, "the machine's worker, or init in the machine, does not answer", &insidepb.Unreachable{Machine: machine})
}

// wrongPhase also says where the machine is heading, when that is elsewhere.
func wrongPhase(m *machine) error {
	detail := &modelpb.WrongPhase{Phase: m.Phase}
	if m.Wanted != m.Phase {
		detail.Toward = m.Wanted.Enum()
	}
	return failure(client.Conflict, "the machine cannot do this in the phase it is in", detail)
}
