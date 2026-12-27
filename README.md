# vxlet

Kubernetes where every pod is a virtax machine, and scaling out is a fork.

![Two recordings of kubectl scale. With cold starts, nine more replicas of a model server are ready after 68.88 seconds. By fork, nine more are ready after 1.74 seconds, each with a name and an address of its own.](docs/images/scale-by-fork.gif)

*One run each, [recorded](demo/scale) one after the other on the same server with 16 processors, in real time but for the labelled wait. The [medians](#figures) are below.*

<!--
Writing rules for this file:
- Every number comes from bench/results with its method. Never type a figure by hand, and never write a target as a result.
- Limits are stated plainly. Comparisons with other systems are fair to them.
- The hand-in requires "What it does", "How to run it" and "What is new". Keep those three headings exactly.
-->

## What it does

vxlet is a [virtual-kubelet](https://github.com/virtual-kubelet/virtual-kubelet) provider and an in-guest agent that run every Kubernetes pod as a [virtax](https://virtax.dev) machine. Standard Kubernetes objects work unchanged: Deployments, Services, ConfigMaps, Secrets, PVCs and VolumeSnapshots. So do `kubectl logs`, `exec`, `port-forward` and `top`.

On top of that, vxlet uses virtax's copy-on-write memory and points for what a normal node does not do:

- **Scale-out by fork.** With `vxlet.dev/scale: "fork"` on a Deployment, new replicas start from a point of the ReplicaSet's first Ready replica. They are warm at once and share its memory until they write to it. On a server with 16 processors nine more replicas of a model server were ready in 2.33 s instead of 68.74 s, and each took 33 MiB instead of 1,433. Its first request is slow: [the figures](#figures).
- **Live pod migration.** `kubectl vxlet move pod/x --to <worker>` moves a running pod to another worker. It keeps its memory, its IP and its open connections. In 100 moves of an nginx with 256 MiB under 200 requests a second, none of 144,061 requests failed, and the pod stood still for 34 ms (median; 47 ms at most but for one move, with 530 ms). In 10 of the moves the slowest request took one to two seconds. [How it was measured](bench/README.md#load).
- **Pod fork.** `kubectl vxlet fork pod/x` makes a copy of a running pod with the same memory, for debugging. No Service selects it.
- **Fast volume snapshots.** CSI snapshots and clones are copy-on-write disk copies. A snapshot could be used after 0.86 s (median of 5; 2.88 s at most).
- **Scale to zero that keeps memory.** With `vxlet.dev/idle-after: "10m"` on a pod template, a Deployment that nobody uses hibernates and gives its memory back. The next connection to its Service wakes it as it was, without a cold start. [How it works](docs/scale-to-zero.md). The first answer after sleep took 0.81 s (median of 10; 0.91 s at most).
- **Services from outside.** Services of type NodePort and LoadBalancer get [public ports of virtax](docs/architecture.md#services-from-outside), and a connection from outside wakes pods that sleep. Of 300 requests in a row, none failed when the pod was deleted that they all came in through.
- **Servers may die.** When a worker does, Deployments get their replicas on another one, and no volume is ever given to a second machine while the first may still write to it. A [second vxlet](docs/architecture.md#when-something-crashes) can stand by. We cut the power of the server that the leading one ran on: [the test](test/e2e/deadworker.sh).
- **Per-pod metrics.** The agent serves CPU and memory, so `kubectl top` and the HorizontalPodAutoscaler work.

## What is new

Pods in virtual machines, live migration and starting from saved memory all exist elsewhere, some of it for ordinary pods: see [prior art](#prior-art). What we did not find described anywhere is replicas of a plain Deployment that share the memory of a running one, and a pod that changes servers and stays the same pod with the same IP. vxlet does both, and needs no custom resource for it.

- **A Deployment scales out by fork.** New replicas start from a memory point of a Ready replica and share its memory until they write to it. [Design](docs/architecture.md#scale-out-by-fork), [end-to-end test](test/e2e/forkscale.sh), [figures](docs/figures.md#measured-vxlet-on-one-small-server).
- **A fork becomes a pod of its own before it gets traffic.** The agent gives it its own IP, hostname and machine-id, and closes sockets still bound to the old address. It gets a generation number higher than its source's, so late orders meant for the source do nothing, and the pod's status names no machine until all of that is done. [Tests of the agent](agent/guest/server_test.go), and [on a real kernel](agent/guest/kernel_linux_test.go).
- **A running pod changes servers.** It stays the same pod object, with its name, IP and open connections. [Design](docs/architecture.md#moves), [test](test/e2e/move.sh), [three runs of 100 moves under load](bench/README.md#load).
- **A Deployment sleeps with its memory.** The next connection to its Service wakes it where it was. [Design](docs/scale-to-zero.md), [test](test/e2e/idle.sh).
- **Services work inside each pod's machine.** The agent does ClusterIPs with nftables, so there is no kube-proxy on a node. [Design](docs/architecture.md#networking), [test](test/e2e/net.sh).
- **Volumes are copy-on-write virtax disks,** through a [CSI driver](deploy/csi/README.md), so a snapshot or a clone copies no data. [Test](test/e2e/storage.sh).
- **[virtax-go](virtax-go/README.md) is a Go SDK for virtax,** with typed errors, safe retries, waits and a fake cluster for tests. It works without vxlet, and has an [example that forks a machine](virtax-go/examples/fork/main.go).

## Built during the hackathon
Everything in this repository was written during the virtax Holiday Hackathon (22 December 2026 to 2 January 2027). No earlier code was reused.

| Part | What it is |
|---|---|
| [internal/provider](internal/provider), [internal/controller](internal/controller), [internal/node](internal/node) | The node: pods as machines, their status, restarts, resizes, moves and copies, and the kubelet API |
| [internal/mapping](internal/mapping) | What a pod's fields become on virtax, and which are refused |
| [internal/forkscale](internal/forkscale) | The fork-scaler: ready-points, their capture, their use and their removal |
| [internal/netsvc](internal/netsvc) | Services and DNS, as a table for every machine |
| [internal/expose](internal/expose) | Services from outside, over virtax's public ports |
| [internal/idle](internal/idle) | Scale to zero, and the wake by a connection |
| [internal/csi](internal/csi) | The CSI driver: volumes, snapshots and clones |
| [agent](agent) | The guest service in every pod's machine: identity, volumes, containers, probes, nftables rules, figures |
| [cmd/kubectl-vxlet](cmd/kubectl-vxlet) | The plugin: `fork`, `move`, `points`, `status` |
| [internal/relay](internal/relay) | The host service that carries connections to vxlet |
| [virtax-go](virtax-go) | The Go SDK for virtax, with a fake virtax to test against |
| [bench](bench) | The programs behind the figures |
| [test](test) | End-to-end, crash, kernel and conformance tests |
| [demo](demo), [deploy](deploy) | The model server of the demo, and the scripts that set up a cluster |

Third-party parts, under their own licenses: virtual-kubelet (Apache-2.0), k3s (Apache-2.0), and the virtax API protos vendored in `virtax-go/proto` (Apache-2.0, see `PROVENANCE`).

## How to run it

### Requirements
- A virtax cluster with version 0.1.22. The tests below are from it, and most of the figures from 0.1.21. One server is enough for everything except live migration, which needs two workers.
- `VIRTAX_API` and `VIRTAX_API_KEY` for that cluster, on the host where vxlet runs.
- `kubectl`.

### 1. Add the agent and the relay to the cluster
Add these to `cluster.toml` and apply it with `virtax-install up`. On a single server, do this before you start machines:
```toml
[[cluster.host_services]]                      # carries kubelet connections to vxlet
name   = "vxlet-kubelet"
at     = "10.64.255.250"
image  = "ghcr.io/manuel-dev01/vxlet-kubelet-relay:v0.1.3"
config = { target = "127.0.0.1:10250" }

[[cluster.guest_services]]                     # runs in every pod's machine
name    = "vxlet-agent"
image   = "ghcr.io/manuel-dev01/vxlet-agent:v0.1.3"
command = ["/agent"]
hooks   = ["before-capture", "after-start-from-point", "after-wake"]
```

### 2. Start Kubernetes and vxlet
```sh
deploy/k3s-up.sh                               # k3s in a machine; writes ~/.kube/config-vxlet-dev
export KUBECONFIG=~/.kube/config-vxlet-dev
make build && bin/vxlet up                     # the node virtax-amd64 becomes Ready
```
[deploy/README.md](deploy/README.md) goes from an empty server to this, and runs vxlet as a service.

### 3. Try it
```sh
export PATH=$PWD/bin:$PATH                     # for kubectl vxlet
kubectl apply -f demo/model-server/ -f demo/scale/client.yaml
kubectl rollout status deployment/model-server # the first replica starts cold and loads its model
kubectl vxlet points                           # wait until the ready-point is "pinned"
demo/scale/scale.sh model-server 10            # kubectl scale, with a count of the Ready replicas and the time
demo/scale/who.sh                              # asks each replica for its name, its address and its memory; needs jq
kubectl vxlet fork pod/<name> --name debug-copy   # copies one running pod with its memory
```
A server with 8 GB went to ten replicas, and one with 32 GB to fifty. More demos: [an app that sleeps and wakes](demo/sleep), [a pod that moves to another worker](demo/move), [the guestbook](demo/guestbook) and [Postgres from a snapshot](demo/postgres).

### Remove it
```sh
sudo systemctl disable --now vxlet             # or Ctrl-C, when it runs in a terminal
deploy/vxlet-down.sh                           # lists all that vxlet and k3s made on virtax, asks, and removes it
```

## How it works
[docs/architecture.md](docs/architecture.md) has the details, and [docs/mapping.md](docs/mapping.md) says what becomes of each field of a pod.

**On the host** runs `vxlet`. To Kubernetes it is a node, one for each processor architecture of the virtax cluster. It makes, watches and removes one machine for each pod. The API server reaches it for logs, exec and metrics through a small relay, a virtax host service, because a machine reaches no port of its own host.

**In each pod's machine** runs the agent, a virtax guest service. It gives the machine the pod's hostname, DNS settings and volumes, makes the HTTP, TCP and gRPC requests of probes, and counts CPU and memory. It also starts the pod's command, so that exit codes, restart counts and the waits between restarts are as Kubernetes users know them.

| Kubernetes | virtax |
|---|---|
| Pod | A machine with a disk made from the image |
| Memory limit | The machine's memory; 1 GiB for a pod that says nothing |
| Secret, ConfigMap | A secret store, and files in the machine |
| Service, its ClusterIP | nftables rules that the agent keeps in every machine |
| PersistentVolumeClaim | A disk |
| VolumeSnapshot, clone | A copy-on-write copy of a disk |
| A new replica, with `vxlet.dev/scale: fork` | A start from a point of the first ready replica |

**Scale-out by fork.** When the first replica of a ReplicaSet is Ready, vxlet captures a point of its memory and disk, the *ready-point*. Each further replica starts from that point, never from another fork. The fork gets an address of its own from virtax. Before it becomes Ready, the agent gives it its own hostname and machine-id, and closes the sockets that are still bound to the old address. A rollout makes a new ReplicaSet and so a new point, and the old one goes ten minutes after its ReplicaSet has no replicas any more.

**Forks repeat the random values of generators inside the application.** The kernel's own (`/dev/urandom`, `getrandom`) differ in each fork. But a generator that was seeded before the capture goes on from the same state in all of them: in our test Python's `random` and OpenSSL's `RAND_bytes` gave the same values in three replicas. Keys, session tokens or passwords made that way can then be the same in two replicas. Do not scale such an application by fork, unless `vxlet.dev/on-fork` has it seed its generators anew: [a recipe](docs/architecture.md#random-values).

**Not every pod may be forked.** A process that learnt its own name or address from a variable would keep the first replica's. vxlet checks the pod template for that, starts such pods cold, and says why in an event (`ForkUnsafe`). It cannot see an application that reads its hostname once at the start: only the user knows that.

## Figures
Measured on 26 December 2026 with vxlet v0.1.3 and virtax 0.1.21 on a rented server with 16 virtual CPUs and 32 GB, itself a virtual machine. A physical server has not been measured. The application is a [model server](demo/model-server) that loads a text-embedding model when it starts, with a limit of 1400 MiB. [docs/figures.md](docs/figures.md) has the method, all tables, the same on a server with 4 CPUs, and what they do not show. The samples are in [bench/results](bench/results/boxd-1226-v0121), [those of the forks](bench/results/boxd-1226-points) apart.

Two settings matter for the memory. The model server calls Python's `gc.freeze()` before the capture, through `vxlet.dev/warmup`, so that it writes to fewer shared pages; without it we have not measured. And virtax may give out 8 times the server's memory (`overcommit = 8`), because it counts a fork with its whole limit; with its default of 2, fifty such replicas do not fit here.

A cold figure is the median of 5 runs. A fork's is the median over 16 *ready-points*, the captures that forks start from, with one run each. They differ: with half of them, forty-nine more replicas took 11 to 13 s, and with the other half 19 to 24 s.

| Medians | Cold start | Fork |
|---|---|---|
| One more replica is Ready | 20.53 s (slowest 21.52) | **0.48 s** (slowest 0.97) |
| Nine more replicas are Ready | 68.74 s (slowest 69.06) | **2.33 s** (slowest 4.28) |
| Forty-nine more | not tried: about 70 GB | **16.22 s** (slowest 23.99) |
| Memory for each new replica, nine more | 1,433 MiB | **33 MiB** |
| The same after 20 requests | 1,434 MiB | 55 MiB |
| First request to the new replica, one more | 0.09 s | 2.55 s |
| First request to each of nine, eight at a time | 0.22 s | 13.99 s |
| An autoscaler asks for more: until they are Ready (3 runs, one ready-point) | 64.3 s (slowest 74.9) | **0.7 s** (slowest 0.9) |

**A fork is Ready before it is fast.** It loads memory when it first touches it, so its first request is slow; later ones are as fast as after a cold start. Until the first answer, one fork was about 7 times as fast as a cold start here, and nine about 4 times; until Ready it was 43 and 30 times. Much of that wait comes from virtual machines inside a virtual machine: [how that was tested](docs/figures.md#why-the-first-request-is-slow).

**An annotation takes that wait away from users.** With `vxlet.dev/prime` each fork answers one request of its own behind its readiness. On 27 December, with virtax 0.1.22 on two such servers, nine more replicas were Ready in 1.7 s, and the first request to each then took 0.13 s and not 6.8 s ([all figures](docs/figures.md#what-priming-does-to-it)). One that comes before the replica is primed is as slow as without.

## Tests
On 27 December 2026, on two rented servers with 16 processors and 32 GB, themselves virtual machines, with virtax 0.1.22 and k3s v1.37.4. All on commit `1a70fd6`, but for virtual-kubelet's suite (`e076d41`). [docs/testing.md](docs/testing.md) says what each proves, what it does not, and how to run it.

To see it on a real virtax: [a workflow](.github/workflows/real.yml) installs virtax on GitHub's runner and runs suites there, [another](.github/workflows/test.yml) runs those that need none, and `hack/ci-real.sh` does the first on an empty Ubuntu server of yours with one command.

| Suite | Against | Passed | Failed | Notes |
|---|---|---|---|---|
| Unit | a fake virtax | all | 0 | `go test` in both Go modules |
| Crashes: vxlet and the agent killed at fixed and at random points | a real API server, but a **fake virtax** | all | 0 | |
| End to end, 14 scripts | a real cluster | all | 0 | One case skipped: it needs a private registry. One script failed at first, as it read a log too early: [details](docs/testing.md#end-to-end) |
| End to end, live moves, a second vxlet and a server that loses its power, 3 scripts | a real cluster of two servers | all | 0 | And 100 moves under load, on 27 December |
| Kubernetes' conformance tests, all 462 | a real cluster | 444 | 18 | [Each that fails, and why](docs/testing.md#kubernetes-conformance-tests): most want something of the host. This is not a certification |
| virtual-kubelet's suite for providers | a real cluster | 7 | 2 | The two expect the provider to run in a pod. A third fails at times, when nginx ignores the signal to stop |
| Negative controls: checks that have to notice a fault | a real cluster | 5 | 0 | |

## Limits
A pod that asks for one of these is refused with a reason:

- `securityContext.sysctls` that the kubelet calls unsafe, unless `vxlet up --allowed-unsafe-sysctls` names them; the pod fails with `SysctlForbidden`;
- `hostNetwork`, `hostPID`, `hostIPC`, `hostPort`, and operating systems other than Linux;
- `hostPath`, raw block volumes, and volumes of other CSI drivers;
- an `emptyDir` or a claim at `/`, `/run` or `/var/run`, unless it is there whole, once and to write.

These parts of a pod are not applied. The pod runs, and vxlet's log says so:

- `securityContext`: seccomp, AppArmor and SELinux settings;
- `hostUsers: false` and `runtimeClassName`;
- the `sizeLimit` of an `emptyDir` that is not in memory.

[docs/mapping.md](docs/mapping.md) has every field, and a [short list](docs/mapping.md#left-out-without-notice) of those that are left out without a word.

These do not work:

- a volume that no other container has, and variables from a Secret, in an [ephemeral container](docs/mapping.md#ephemeral-containers) (`kubectl debug`);
- making a running pod smaller, or more than twice as large as it started. Growing it works without a restart, when its first container was made with a `resizePolicy`; the pod's status says why a change was not made;
- `externalIPs` of a Service, and an Ingress over virtax's own hosts;
- `internalTrafficPolicy: Local` on a Service, and Services over SCTP or IPv6;
- NetworkPolicies, which are not enforced;
- a size limit of an `emptyDir` at `/run`, where virtax's init keeps files of its own.

And these follow from the design:

- **A pod needs its whole memory limit free on a worker at the moment it starts**, although it then uses only what it touches. That is virtax's rule for new machines. Until there is room the pod waits, and the event `NoRoom` says so. Give pods a realistic limit.
- Forks repeat the random values of generators that the application seeded before the capture, OpenSSL's among them: [see above](#how-it-works).
- When a worker dies, its pods are not ready as soon as virtax says so, about half a minute later. Those of a Deployment without volumes are then replaced on another worker, after five minutes unless the pod says otherwise. Pods with a volume, and those of a StatefulSet, wait until the worker is back: nobody can say that the old one does not run any more. See [architecture.md](docs/architecture.md#when-a-worker-dies).
- Kubernetes itself is one k3s machine here. When its server dies, the pods on the others go on, but nothing is replaced until that server is back, and Kubernetes can have forgotten its last seconds of changes. A cluster of your own with several API servers does not have this limit.
- A pod with several containers always starts from its images, never by fork.
- A fork shares memory only until it writes to it, so what a replica costs grows as it works.
- Live migration needs two or more workers that share a storage pool. A pod that virtax started again after its server lost power could not be moved with virtax 0.1.22; one made anew could. Sessions of `kubectl exec` and `logs -f` with the pod end when it moves; connections to the pod itself stay open.
- `vxlet` runs on a host and not in a pod, because a machine cannot reach virtax's control API.
- Every Kubernetes cluster needs its own `--cluster` name on a shared virtax cluster. Two with the same name would remove each other's machines.

## Prior art
Pods in virtual machines, copies of running machines and live migration all existed before vxlet. The table is from each project's own documentation, read in December 2026. We ran none of these systems. "Not described" means that we did not find it there, not that it cannot be done.

| System | What it shares with vxlet | What differs |
|---|---|---|
| [vk-cocoon](https://github.com/cocoonstack/vk-cocoon) | The closest in design: a virtual-kubelet provider that runs pods as micro-VMs. It clones VMs from snapshots, forks a running one, and repairs the clone's network afterwards. | It scales out through [a resource of its own](https://github.com/cocoonstack/cocoon-operator/blob/main/docs/cocoonset.md), `CocoonSet`; forking the replicas of a Deployment is not described. A pod changes nodes by a snapshot and a new pod, not live. Services and volume claims are not described. It has Windows and macOS guests, which vxlet has not. |
| [GKE Pod snapshots](https://docs.cloud.google.com/kubernetes-engine/docs/concepts/pod-snapshots) | The closest in purpose: pods start from a snapshot that includes memory, to scale out faster. | A managed service that needs GKE Sandbox (gVisor) and not a VM for each pod. Snapshots are in Cloud Storage, and can be restored on another node with the same kind of processor. Memory shared between replicas is not described. |
| [Kata Containers](https://github.com/kata-containers/kata-containers) | Each pod in a light VM. [VM templating](https://github.com/kata-containers/kata-containers/blob/main/docs/how-to/what-is-vm-templating-and-how-do-I-use-it.md) starts VMs as clones that share memory. | A container runtime under the normal kubelet, and not a node of its own. What the clones share is the kernel, the initramfs and the agent's memory; a running application in the template is not described. [No checkpoint or restore](https://github.com/kata-containers/kata-containers/blob/main/docs/Limitations.md). |
| [AWS Fargate on EKS](https://docs.aws.amazon.com/eks/latest/userguide/fargate.html) | Each pod in a VM of its own, with no nodes to look after. | A managed service. A start from memory and live migration are not described. |
| [KubeVirt](https://github.com/kubevirt/user-guide/blob/main/docs/compute/live_migration.md) | Live migration of running VMs under Kubernetes. | The VMs are custom resources with their own disks and guest systems, not ordinary pods. The migrated VM runs in a new pod on the target node. |
| [Cast AI live migration](https://docs.cast.ai/docs/clm-overview) | Moves ordinary running pods to another node. | It uses CRIU on containers, not VMs. A Deployment's pod gets a new name. Whether the IP stays depends on the cluster's network. |
| [Kubelet checkpoint API (KEP-2008)](https://www.kubernetes.dev/resources/keps/2008/) | Saves the memory of a running container. | One container and not a pod, meant for forensic analysis. Kubernetes has no call to restore it. |
| [Pod checkpoint and restore (KEP-5823)](https://www.kubernetes.dev/resources/keps/5823/) | A Kubernetes API to save a pod with its memory and restore it. | Planned as alpha. At first it restores on the same node only. Many replicas from one checkpoint, and live migration, are named as out of its scope. |
| [AWS Lambda SnapStart](https://docs.aws.amazon.com/lambda/latest/dg/snapstart.html) | New instances start from a Firecracker snapshot of an initialized one. The application has to renew what must be unique, as with vxlet. | Functions and not pods. The snapshot is taken when a version is published, not from a replica that serves. |
| [Modal memory snapshots](https://modal.com/docs/guide/memory-snapshots) | New containers start from the saved memory of an earlier one. | Functions on Modal's own platform, without Kubernetes. |
| [Mitos](https://pkg.go.dev/github.com/paperclipinc/mitos) | Forks running Firecracker VMs copy-on-write, on Kubernetes. | Sandboxes for agents, as custom resources and by its own words not pods. |
| [CodeSandbox](https://dev.to/codesandboxio/how-we-clone-a-running-vm-in-2-seconds-39m3) | Clones running Firecracker VMs whose memory is shared copy-on-write. | Development environments on its own platform, without Kubernetes. |

Other entries to the same hackathon bring virtax and Kubernetes together the other way round: their Kubernetes nodes are virtax machines with ordinary containers inside, where vxlet makes each pod a machine. We read their repositories in December 2026 and ran none of them.

- [virtax-csi](https://github.com/Alafedoyinsola/virtax-csi): a CSI driver for k3s nodes in virtax machines, with fenced failover of a node.
- [warmfork](https://github.com/bejenaru1/warmfork): the Cluster Autoscaler gets new k3s nodes by fork.
- [labfork](https://github.com/lucab85/labfork): captures and forks whole Kubernetes clusters, for teaching.
- [vxdock](https://github.com/lutimize/vxdock) has no Kubernetes, but the same idea one level down: the Docker Engine API with one virtax machine for each container.

## License
Apache-2.0. See `LICENSE`.
