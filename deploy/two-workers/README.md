# Two workers, for live moves

A machine can move only between workers that have the same storage pool. virtax takes a shared volume over NVMe for that. This directory makes one out of a file on an ordinary server, with the NVMe over TCP target of the Linux kernel, so that a trial needs no special hardware.

**State:** the whole ran on rented servers, themselves virtual machines: on 25 December 2026 with the shared volume on two with 4 processors and 8 GB (Ubuntu 26.04, virtax 0.1.18), and on 26 and 27 December with the bucket on two with 16 processors and 32 GB (Ubuntu 24.04, virtax 0.1.21 and then 0.1.22). From the empty servers to a Ready node took four to six minutes. [The moves that were measured there](../../bench/README.md#load).

It is for trials only. The volume is on one disk of one server, and the sharing ends when that server restarts (the file stays: run `up` again).

## What it takes

Two Linux servers that reach each other, both with `/dev/kvm` and the same kind of processor. You reach them by SSH with a key, and that user runs `sudo` without a password.

| Server | Runs | Needs besides |
|---|---|---|
| worker-0 | a worker, the control node, the shared volume, `vxlet`, `virtax-install` | the kernel module `nvmet-tcp` (Ubuntu: `linux-modules-extra-$(uname -r)`), free disk space for what the pods write |
| worker-1 | a worker | |

Both need `wireguard-tools`. worker-0 has to reach itself and worker-1 by SSH.

There is no ingress node, as virtax's installer refuses one on a worker's server in a cluster of several. So nothing is reached from outside the two servers, which takes one more for the [ingress node](../README.md), and `kubectl` runs on worker-0.

## Steps

1. Link the two. virtax's machines have addresses in 10.64.0.0/10, and a server's own must not be in there, as some providers' private networks are. The control node also needs an address of its own. [link.sh](link.sh) makes a WireGuard network with both.

   ```sh
   deploy/two-workers/link.sh key                                   # on each: its public key
   deploy/two-workers/link.sh up 0 --peer WORKER_1 --peer-key KEY_1 # on worker-0
   deploy/two-workers/link.sh up 1 --peer WORKER_0 --peer-key KEY_0 # on worker-1
   ```

2. On worker-0, share the volume. It has to be 128 GiB or more, as each worker takes pieces of 64 GiB; the file is sparse and takes only what is written. `up` prints the volume's `nguid`.

   ```sh
   deploy/two-workers/nvme-target.sh up --at 172.30.0.11 \
     --host nqn.2026-12.dev.vxlet:worker-0 --host nqn.2026-12.dev.vxlet:worker-1
   ```

   **Where the kernel has no `nvmet-tcp`** (some providers' own kernels), share a directory as a bucket instead, with the small S3-compatible server in [bucket/](bucket). `bucket.sh` needs Go on worker-0. For step 3 take [cluster-bucket.toml.example](cluster-bucket.toml.example) then, and put at its end what `bucket.sh pool` prints.

   ```sh
   deploy/two-workers/bucket.sh up --at 172.30.0.11                 # on worker-0
   deploy/two-workers/bucket.sh ca > ca.pem                         # on worker-0; copy the file to worker-1
   deploy/two-workers/bucket.sh trust ca.pem --at 172.30.0.11       # on worker-1
   ```

3. On worker-0, copy [cluster.toml.example](cluster.toml.example) to `cluster.toml` in a directory outside the repository, replace the words in capitals (`CONTROL_AT` is 172.30.0.11, `WORKER_0_AT` 172.30.0.1, `WORKER_1_AT` 172.30.0.2), and install virtax. `.virtax-state/` beside the file then holds the cluster's keys: keep it private.

   ```sh
   virtax-install up cluster.toml
   vx node list
   ```

4. Start k3s and vxlet there. The relays of both workers have to reach vxlet, so it listens on the link. That port asks for a client certificate, as the kubelet's does. Connections for sleeping pods are taken only from vxlet's own host, so scale to zero is off here.

   ```sh
   deploy/k3s-up.sh --cluster two --public-port none
   export KUBECONFIG=~/.kube/config-vxlet-two
   bin/vxlet up --cluster two --listen 172.30.0.1:10250 --wake-listen ""
   ```

5. Move a pod, or run the suite that does it under load:

   ```sh
   kubectl annotate pod NAME vxlet.dev/move-to=worker-1
   test/e2e/move.sh
   ```

## Taking it down

`deploy/vxlet-down.sh --cluster two` removes what the trial made on virtax. `virtax-install` has no command that uninstalls virtax, so delete the servers after that.
