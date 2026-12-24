# Two workers, for live moves

A machine can move only between workers that have the same storage pool. virtax takes a shared volume over NVMe for that. This directory makes one out of a file on an ordinary server, with the NVMe over TCP target of the Linux kernel, so that a trial needs no special hardware.

**State:** the target was tested between a server and itself (a known host is let in, a stranger is not, data arrives, `down` leaves nothing). `virtax-install up --dry-run` accepts the configuration. The whole has not run on two workers yet, so there are no figures for moves.

It is for trials only. The volume is on one disk of one server, nothing on the private network is encrypted, and the sharing ends when that server restarts (the file stays: run `up` again).

## What it takes

Four Linux servers on one private network, which you reach by SSH with a key and which let that user run `sudo` without a password:

| Server | Runs | Needs |
|---|---|---|
| control | virtax's control node, the shared volume | the kernel module `nvmet-tcp` (Ubuntu: `linux-modules-extra-$(uname -r)`), free disk space for what the pods write |
| ingress | virtax's ingress node | a public address; its ports 30000 to 32767 open |
| worker-0 | a worker, `vxlet`, `virtax-install` | `/dev/kvm` |
| worker-1 | a worker | `/dev/kvm`, the same kind of processor as worker-0 |

The ingress has a server of its own because every virtax node takes ports 7401 and 7402 at its address.

## Steps

1. On control, share the volume. It has to be 128 GiB or more, as each worker takes pieces of 64 GiB; the file is sparse and takes only what is written.

   ```sh
   deploy/two-workers/nvme-target.sh up --at CONTROL_AT \
     --host nqn.2026-12.dev.vxlet:worker-0 --host nqn.2026-12.dev.vxlet:worker-1
   ```

   It prints the `nguid` of the volume.

2. On worker-0, copy [cluster.toml.example](cluster.toml.example) to `cluster.toml` in a directory outside the repository, replace the words in capitals, and install virtax. `.virtax-state/` beside the file then holds the cluster's keys: keep it private.

   ```sh
   virtax-install up cluster.toml
   vx node list
   ```

3. Start k3s and vxlet there. The relays of both workers have to reach vxlet, so it listens at worker-0's private address. That port asks for a client certificate, as the kubelet's does. Connections for sleeping pods are taken only from vxlet's own host, so scale to zero is off here.

   ```sh
   deploy/k3s-up.sh --cluster two --server-ip INGRESS_PUBLIC
   export KUBECONFIG=~/.kube/config-vxlet-two
   bin/vxlet up --cluster two --listen WORKER_0_AT:10250 --wake-listen ""
   ```

4. Move a pod, or run the suite that does it under load:

   ```sh
   kubectl annotate pod NAME vxlet.dev/move-to=worker-1
   test/e2e/move.sh
   ```

## Taking it down

`deploy/k3s-down.sh --cluster two` removes what the trial made on virtax. `virtax-install` has no command that uninstalls virtax, so delete the servers after that. To keep the control server, first run `deploy/two-workers/nvme-target.sh down --remove-file` on it, once the workers are off: it deletes the volume with all that the pods kept on it.
