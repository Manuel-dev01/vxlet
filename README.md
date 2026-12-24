# vxlet

Kubernetes where every pod is a virtax machine, and scaling out is a fork.

<!-- TODO(Day 10): a 20-second GIF of `kubectl scale --replicas=50` by fork, with the Ready counter. -->

<!--
Writing rules for this file:
- Every number comes from bench/results with its method. Never type a figure by hand, and never write a target as a result.
- Limits are stated plainly. Comparisons with other systems are fair to them.
- The hand-in requires "What it does", "How to run it" and "What is new". Keep those three headings exactly.
-->

## What it does

vxlet is a [virtual-kubelet](https://github.com/virtual-kubelet/virtual-kubelet) provider and an in-guest agent that run every Kubernetes pod as a [virtax](https://virtax.dev) machine. Standard Kubernetes objects work unchanged: Deployments, Services, ConfigMaps, Secrets, PVCs and VolumeSnapshots. So do `kubectl logs`, `exec`, `port-forward` and `top`.

On top of that, vxlet uses virtax's copy-on-write memory and points to do things Kubernetes can't do elsewhere:

- **Scale-out by fork.** With `vxlet.dev/scale: "fork"` on a Deployment, new replicas start from a point of the ReplicaSet's first Ready replica. They are warm at once and share its memory until they write to it. <!-- TODO(M2): headline figure with link to Figures -->
- **Live pod migration.** `kubectl vxlet move pod/x --to <worker>` moves a running pod to another worker. It keeps its IP and open connections. <!-- TODO(Day 9): measured pause -->
- **Pod fork.** `kubectl vxlet fork pod/x` makes a copy of a running pod with the same memory, for debugging. No Service selects it.
- **Fast volume snapshots.** CSI snapshots and clones are copy-on-write disk copies. <!-- TODO(Day 7): measured time -->
- **Scale-to-zero that keeps memory.** <!-- TODO(Day 8): if shipped -->
- **Per-pod metrics.** The agent serves CPU and memory, so `kubectl top` and the HorizontalPodAutoscaler work.

## What is new
<!-- TODO(Day 10): tighten. Each claim gets a link to its evidence (figures, tests, docs). -->
- Scale-out of ordinary Deployments by starting VMs from a memory point of a ready replica, with re-identity inside the guest. Each fork gets its own IP, hostname and machine-id, and sockets still bound to the old address are closed.
- Live migration of ordinary pods (not VM custom resources) between workers, invisible to Kubernetes.
- Kubernetes Service networking (ClusterIP and DNS) done inside each pod VM by the agent, with nftables.
- `virtax-go`: a Go SDK for the virtax API, with typed errors, leader following and waits. No Go SDK existed.
- A CSI driver on virtax copy-on-write disks.

## Built during the hackathon
Everything in this repository was written during the virtax Holiday Hackathon (22 Dec 2026 to 2 Jan 2027):
<!-- TODO(Day 10): list each component with one line: controller, provider, fork-scaler, agent, netsvc, CSI, kubectl plugin, virtax-go, bench harness, tests, demos. Name any earlier code reused (none is planned). -->

Third-party parts, under their own licenses: virtual-kubelet (Apache-2.0), k3s (Apache-2.0), and the virtax API protos vendored in `virtax-go/proto` (Apache-2.0, see `PROVENANCE`).

## How to run it

### Requirements
- A virtax cluster (version <!-- TODO --> or later). One server is enough for everything except live migration, which needs two workers.
- `VIRTAX_API` and `VIRTAX_API_KEY` for that cluster, on the host where vxlet runs.
- `kubectl`.

### 1. Add the agent and the relay to the cluster
Add these to `cluster.toml` and apply it with `virtax-install up`. On a single server, do this before you start machines:
```toml
[[cluster.host_services]]                      # carries kubelet connections to vxlet
name   = "vxlet-kubelet"
at     = "10.64.255.250"
image  = "ghcr.io/manuel-dev01/vxlet-kubelet-relay:v0.1.1"
config = { target = "127.0.0.1:10250" }

[[cluster.guest_services]]                     # runs in every pod's machine
name    = "vxlet-agent"
image   = "ghcr.io/manuel-dev01/vxlet-agent:v0.1.1"
command = ["/agent"]
hooks   = ["before-capture", "after-start-from-point", "after-wake"]
```

### 2. Start Kubernetes and vxlet
```sh
# TODO(Day 10): test from a clean clone
deploy/k3s-up.sh                               # k3s in a machine; writes ~/.kube/config-vxlet-dev
export KUBECONFIG=~/.kube/config-vxlet-dev
make build && bin/vxlet up                     # the node virtax-amd64 becomes Ready
```
[deploy/README.md](deploy/README.md) goes from an empty server to this, and runs vxlet as a service.

### 3. Try it
```sh
# TODO(Day 10): the demo commands, each tested
kubectl apply -f demo/model-server/
kubectl scale deploy/model-server --replicas=50
kubectl vxlet points
```

### Remove it
```sh
# TODO(Day 10): test. Delete the workloads first: vxlet has to run to remove their machines.
kubectl delete deploy,sts,ds,job,pod,pvc --all -A
bin/vxlet gc --dry-run                         # lists what is left of vxlet's, and removes nothing
deploy/k3s-down.sh                             # then the k3s machine, its port and its disks
```

## How it works
<!-- TODO(D10.6): links into docs/ once its public pages are there. -->
**On the host** runs `vxlet`. To Kubernetes it is a node, one for each processor architecture of the virtax cluster. It makes, watches and removes one machine for each pod. The API server reaches it for logs, exec and metrics through a small relay, a virtax host service, because a machine reaches no port of its own host.

**In each pod's machine** runs the agent, a virtax guest service. It gives the machine the pod's hostname, DNS settings and volumes, runs the probes, and counts CPU and memory. It also starts the pod's command, so that exit codes, restart counts and the waits between restarts are as Kubernetes users know them.

| Kubernetes | virtax |
|---|---|
| Pod | A machine with a disk made from the image |
| Memory limit | The machine's memory; 1 GiB for a pod that says nothing |
| Secret, ConfigMap | A secret store, and files in the machine |
| Service, its ClusterIP | nftables rules that the agent keeps in every machine |
| PersistentVolumeClaim | A disk |
| VolumeSnapshot, clone | A copy-on-write copy of a disk |
| A new replica, with `vxlet.dev/scale: fork` | A start from a point of the first ready replica |

**Scale-out by fork.** When the first replica of a ReplicaSet is Ready, vxlet captures a point of its memory and disk, the *ready-point*. Each further replica starts from that point, never from another fork. Before a fork becomes Ready, the agent gives it its own address, hostname and machine-id, and closes the sockets that are still bound to the old address. A rollout makes a new ReplicaSet and so a new point, and the old one goes five minutes after its ReplicaSet.

**Not every pod may be forked.** A process that learnt its own name or address from a variable would keep the first replica's. vxlet checks the pod template for that, starts such pods cold, and says why in an event (`ForkUnsafe`). It cannot see an application that reads its hostname once at the start: only the user knows that.

## Figures
<!-- TODO(M2): filled only from bench/results. For each figure: runs; median and slowest (below 100 samples) or p50/p90/p99 (100 or more); outliers over 3× the median left out and counted. -->
Hardware: <!-- CPU, cores, RAM, disk -->. virtax build: <!-- hash -->. vxlet commit: <!-- hash -->. Method: `docs/figures.md`.

| Figure | Cold start | Fork | Runs |
|---|---|---|---|
| Time until 10 replicas are Ready | | | |
| Time until 50 replicas are Ready | | | |
| Memory per extra replica | | | |

## Tests
<!-- TODO(Day 10): real results, including failures and why they fail. -->
| Suite | Passed | Failed | Skipped | Notes |
|---|---|---|---|---|
| Unit | | | | |
| virtual-kubelet provider E2E | | | | |
| Kubernetes conformance subset (Pods, Services, DNS, ConfigMap, Secret) | | | | |
| Chaos (controller and agent killed at fixed points) | | | | |
| Negative controls | | | | |

## Limits
A pod that asks for one of these is refused with a reason, and never run differently without a word:

- more than one container, or init containers;
- `hostNetwork`, `hostPID`, `hostIPC`, `hostPort`, and operating systems other than Linux;
- `hostPath`, raw block volumes, `subPath` on a persistent volume, and an `emptyDir` or persistent volume mounted at two paths.

These parts of a pod are not applied. The pod runs, and vxlet's log says so:

- `securityContext`: `fsGroup`, `supplementalGroups`, `sysctls`, `readOnlyRootFilesystem` and `capabilities.drop`.

These do not work:

- `kubectl attach`, and `kubectl logs --previous`;
- reaching a Service from outside the cluster: node ports, external IPs and load balancers. `kubectl port-forward` works;
- `sessionAffinity: ClientIP` and `internalTrafficPolicy: Local` on a Service;
- a size limit of an `emptyDir` at `/run`, where virtax's init keeps files of its own.

And these follow from the design:

- **A pod needs its whole memory limit free on a worker at the moment it starts**, although it then uses only what it touches. That is virtax's rule for new machines. Give pods a realistic limit.
- A fork shares memory only until it writes to it, so what a replica costs grows as it works.
- Live migration needs two or more workers. <!-- TODO(Day 9): nothing has been moved between two real workers yet. -->
- `vxlet` runs on a host and not in a pod, because a machine cannot reach virtax's control API.
- Every Kubernetes cluster needs its own `--cluster` name on a shared virtax cluster. Two with the same name would remove each other's machines.

## Prior art
<!-- TODO(Day 10): fair comparison; see the kit's docs/11. -->
| System | What it shares with vxlet | What differs |
|---|---|---|
| vk-cocoon | | |
| Kata Containers | | |
| AWS Fargate | | |
| KubeVirt | | |
| Kubernetes checkpoint/restore (KEP-2008, KEP-5823) | | |
| AWS Lambda SnapStart | | |

## License
Apache-2.0. See `LICENSE`.
