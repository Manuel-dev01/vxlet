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
image  = "ghcr.io/manuel-dev01/vxlet-kubelet-relay:v0.1.0"
config = { target = "127.0.0.1:10250" }

[[cluster.guest_services]]                     # runs in every pod's machine
name    = "vxlet-agent"
image   = "ghcr.io/manuel-dev01/vxlet-agent:v0.1.0"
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
<!-- TODO(Day 10): short sections with links into docs/. -->
- Architecture: components and how they talk (`docs/architecture.md`).
- The mapping from Kubernetes to virtax (table).
- The agent: identity, Service networking, probes, stats, fork re-identity.
- The fork-scaler: ready-points, pins, invalidation, depth-1 forks, the fork-safety check.
- Storage: the CSI driver.
- Live migration and drain.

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
<!-- TODO(Day 10): every known limit, stated plainly. Candidates: -->
- Not supported: <!-- e.g. kubectl attach, hostNetwork, hostPath, privileged host access, NetworkPolicy -->.
- Forks are refused for pods that read the downward API or derive configuration from the hostname. vxlet starts those cold and says why.
- Live migration needs two or more workers.
- The controller runs on a host, because machines can't reach the virtax control API.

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
