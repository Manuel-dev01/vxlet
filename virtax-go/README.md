# virtax-go

A Go client for the API of [virtax](https://virtax.dev), made for vxlet and usable without it. It speaks the API of virtax 0.1.21.

```go
virtax, err := client.Connect(client.FromEnv()) // VIRTAX_API, VIRTAX_API_KEY, VIRTAX_CA
if err != nil {
	return err
}
defer virtax.Close()

point, err := virtax.Machine.Capture(ctx, &machinepb.CaptureRequest{Machine: id})
if client.Is(err, "no-such-machine") {
	return nil // it is gone already
}
if err != nil {
	return err
}
point, err = virtax.PointReady(ctx, point.GetId())
```

## Try it

[examples/fork](examples/fork/main.go) boots a machine, writes a random number to its memory, and starts a second machine from a point of the first. It needs a virtax cluster with 512 MiB free, and removes what it made.

```sh
export VIRTAX_API=http://SERVER_IP:7400 VIRTAX_API_KEY=...
go run ./examples/fork
```

```
first   mch_84e63911c6116cccf970  f642932b-07f6-40e8-ad43-dc9678cddbde
second  mch_49d64b627d4e12de3f01  f642932b-07f6-40e8-ad43-dc9678cddbde
the second answered 315ms after it was asked for
```

That is one run on a small server. Over plain `http` the API key crosses the network readable, so use it on the server itself or on a network that you trust.

## What it adds to the generated code

`client.Client` has one field for each service of the API, such as `Machine`, `Disk` and `Point`, with the generated types. Around them:

- **Typed errors.** Every failure is a `*client.Failure` with a class, a code such as `no-such-machine`, and the message that virtax sent along. The codes are the ones of virtax's TypeScript SDK. `client.Is` and `client.IsClass` test for them.
- **Repeats only what is safe to repeat.** While a cluster has no leader, or after a lost connection, a call is tried again for 10 seconds (`Config.RetryFor`). A change that may have been made already is never sent twice. `client.MayHaveHappened` says when you have to look first.
- **Waits.** `DiskReady`, `PointReady` and `UntilPhase` return when the thing is there, and with an error when it never will be.
- **Events that survive a broken stream.** `Follow` opens the stream again after the last event it saw, and calls `Resync` each time, because some may have been missed.
- **Commands.** `Exec` runs a command in a machine and gives its output and exit code.
- **Your own guest services.** `GuestConn` is a gRPC connection to a service inside a machine, for calls with one answer. vxlet talks to its agent this way.
- **The key stays secret.** Printing a `Config` does not show it.

## Tests without a cluster

[testing/fakecontrol](testing/fakecontrol) is a stand-in for the control API that runs in the test's own process:

```go
fake := fakecontrol.New(t)
api := fake.Dial() // a *client.Client
fake.FailNext("Machine.Create", fakecontrol.NoLeader(), 2)
```

It serves machines, disks, points, networks and secrets with virtax's errors, and the parts of the other services that vxlet uses. Any other call answers `Unimplemented`. It can also lose a worker or run out of memory.

## Limits

- It was tested on clusters with one control node. How `Follow` behaves when the leader changes between several is not tested.
- `GuestConn` does not carry streams.

## Licence

Apache-2.0. The files in [proto](proto) are virtax's, also Apache-2.0; [PROVENANCE.txt](proto/PROVENANCE.txt) says where they come from and what was changed. `gen.sh` makes `gen/` from them.
