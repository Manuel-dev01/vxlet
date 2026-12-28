# Architecture

vxlet joins two systems. Kubernetes decides which pods there should be. [virtax](https://docs.virtax.dev) runs virtual machines, copies disks and captures memory. vxlet is a Kubernetes node made of the second: every pod that is scheduled to it becomes one virtax machine.

This page describes the code as it is, with links to it. What becomes of each field of a pod is in [mapping.md](mapping.md).

## The parts

```mermaid
flowchart LR
    subgraph host["Host with the virtax control plane"]
        vxlet["vxlet<br/>node, pods, forks, moves, Services"]
        side["CSI sidecars"]
        relay["relay<br/>(virtax host service)"]
        api["virtax API"]
        side -- "unix socket" --> vxlet
        vxlet --> api
        relay -- "127.0.0.1:10250" --> vxlet
    end
    subgraph cluster["Machines on the virtax workers"]
        k8s["k3s machine<br/>API server, scheduler"]
        subgraph pod["machine of a pod"]
            agent["agent<br/>(virtax guest service)"]
            app["the container's command"]
            agent -- "starts" --> app
        end
    end
    vxlet -- "watches pods, writes status" --> k8s
    k8s -- "logs, exec, metrics" --> relay
    api -- "calls to the agent" --> agent
```

**The controller** is the program `vxlet up` ([cmd/vxlet](../cmd/vxlet), [internal/controller](../internal/controller/controller.go)). It runs on a host and not in a pod, because a machine cannot reach virtax's control API. It is built on [virtual-kubelet](https://github.com/virtual-kubelet/virtual-kubelet), which does the part that is the same for every node: the watch on pods, the node object and its lease, and the kubelet's HTTP API. Stopping it leaves the pods running.

**The agent** ([agent](../agent)) is a virtax guest service: virtax puts it into each machine that asks for it. It gives the machine its hostname, hosts file, DNS settings and volumes. It starts the pod's command, keeps its exit codes and waits between restarts. It makes the network requests of probes, keeps the Service rules, counts CPU and memory, and gives a fork its new identity. The controller reaches it through virtax's API, not over the pod network ([agent.proto](../api/agent/v1/agent.proto)). Every call that changes something carries a token of this one pod, so a call that is meant for another pod is refused.

**The relay** ([internal/relay](../internal/relay/relay.go)) is a virtax host service of a few lines. The API server has to open connections to the kubelet API for `logs`, `exec` and metrics, and a machine reaches no port of its own host. The relay has an address inside the machine network and copies bytes to vxlet on the host's loopback. TLS goes through it untouched.

**The CSI driver** ([internal/csi](../internal/csi)) is a part of the controller that is on when `--csi-socket` is given. The upstream Kubernetes sidecars run beside it on the host.

**The plugin** `kubectl vxlet` ([cmd/kubectl-vxlet](../cmd/kubectl-vxlet)) has `fork`, `move`, `points`, `status` and `version`. It speaks only to the Kubernetes API: it sets annotations and reads the ConfigMap `vxlet-system/vxlet-status`.

**`virtax-go`** ([virtax-go](../virtax-go)) is the Go client for virtax's API that all of this uses. It is a Go module of its own and knows nothing of Kubernetes.

### The node

There is one Kubernetes node for each processor architecture, `virtax-amd64` or `virtax-arm64` ([internal/node](../internal/node/node.go)). Its memory is the sum over the workers in service, each worker's memory times its overcommit, less what machines that are not pods were given. It is read again every 15 seconds. When virtax has not answered for a minute the node becomes `NotReady`.

A worker that takes no new machines, as it is dead, drained or excluded, counts only for what its pods were given. The scheduler goes on taking those pods off the node's room for as long as they exist, and without this there would be no room for the pods that replace them.

The node's `ephemeral-storage` is the size of virtax's storage pool, less the reserve that virtax keeps of it. What pods, volumes, images and ready-points have written is not taken off. The pool is shared by all workers, so with two architectures both nodes show all of it. A request only has the scheduler count: no pod is stopped for what it writes, and its root disk is no larger for it. The node has `DiskPressure` when no more than the reserve is free, since writes to disks wait then.

The kubelet API answers only callers with a client certificate of the cluster's authority, or with a token that the API server accepts and allows ([auth.go](../internal/node/auth.go)). Its own certificate is signed by the cluster and renewed ([certificate.go](../internal/node/certificate.go)).

## The life of a pod

Each pod has one goroutine, its worker ([worker.go](../internal/provider/worker.go)). It looks at what is there, takes the next step, and looks again. It is woken by changes of the pod, by virtax's event stream, and by a timer.

```mermaid
sequenceDiagram
    participant K as Kubernetes API
    participant V as vxlet
    participant X as virtax API
    participant A as agent in the machine
    K->>V: a pod is bound to the node
    V->>X: Disk.FromImage, once for each image
    V->>X: Secret.CreateStore and SetAll
    V->>X: Disk.Copy: the pod's root disk
    V->>X: Machine.Create
    X->>A: the machine runs, init starts the agent
    A->>A: names, DNS, volumes
    X-->>V: event: it runs
    V->>A: ApplyServices
    A->>A: start the container's command
    V->>A: Probe, until the pod is ready
    V->>K: status: Running, Ready
```

1. **Is it possible?** A pod that vxlet cannot run is refused before anything is fetched, with a reason on its container. It stays `Pending`.
2. **The image.** The registry says which digest the tag has for this architecture. virtax makes one disk of each image ([internal/images](../internal/images/images.go)). Later pods with the image find that disk by its labels.
3. **The configuration.** The mapping turns the pod, its ConfigMaps and its Secrets into a machine request, a configuration for the agent, and the contents of secret stores ([internal/mapping](../internal/mapping)). It makes no calls.
4. **The disk.** `Disk.Copy` gives the pod a copy-on-write copy of the image's disk. Each further container and each [image volume](mapping.md#image-volumes) has a copy of its own ([beside.go](../internal/provider/beside.go)). Labels say which pod a disk belongs to and what it is for, so a controller that starts anew finds those that are there.
5. **The machine.** `Machine.Create`, at most 32 at a time. Names are made from the pod's UID, and labels say whose it is.
6. **The agent** sets up the guest. The pod's command is started through a small shim of the agent ([shim.go](../agent/shim.go)). It waits up to 5 seconds for DNS and the first Service table, and for as long as it takes for volumes.
7. **Ready.** The pod is Ready when its agent has the current Service table, its command has started, and its probes pass. vxlet decides when to probe and counts the results ([prober.go](../internal/inside/prober.go)). HTTP, TCP and gRPC requests are made by the agent inside the machine, and `exec` probes run through virtax.

The status is written as a patch of the pod's `status` that also tests the pod's UID, so a late write cannot reach a new pod with an old name.

**When the command ends**, the shim records its exit code and starts it again as the restart policy says, with the kubelet's waits. The machine stays: see [below](#a-container-that-is-started-again). If the command is not to run again, the shim holds the machine until vxlet has read the result. The log of a pod that has ended is kept on the host, at most 10 MiB, until the pod is deleted ([logs.go](../internal/provider/logs.go)), since virtax has none for a stopped machine.

virtax has one log for the machine, and not one for each run of the command. `kubectl logs --previous` cuts the last run out of it by the times that the agent tells ([previous.go](../internal/provider/previous.go)). When the machine itself was stopped and started again, the log of the run before was kept on the host. A run whose lines virtax no longer has gives a shorter log or an empty one. A machine that something other than vxlet stopped leaves no log, and the command then says so.

**When the pod's resources change**, vxlet works out the size of the machine anew and has virtax grow it ([resize.go](../internal/provider/resize.go)). The condition `PodResizeInProgress` stays until the agent says that the guest has the memory. The agent does not say how many CPUs the guest sees, so for those virtax's answer has to do. The status of the containers has the resources that they were given last, and a controller that starts anew goes on from there. A replica that was resized is no longer a source for the ready-point of its ReplicaSet.

**An ephemeral container** (`kubectl debug`) comes to a machine that runs ([ephemeral.go](../internal/provider/ephemeral.go)). vxlet copies its image's disk, has virtax plug the copy in, and gives the agent a configuration with the container. That the configuration has it says that all is done, so a controller that starts anew goes on from the disks and the machine as they are. The agent keeps on the root disk that it has started one, and does not start it again after a reboot. It says in its status whether it knows such containers at all. One from before is given none.

**`kubectl attach`** has no call in virtax. The shim of a container with `stdin` or `tty` holds the input and the terminal, writes what the command says to the log, and listens on a socket that only root can use ([attach.go](../agent/attach.go)). `agent attach`, run by virtax's Exec, connects the two. Who does not read for 10 seconds is let go, since the container waits meanwhile. For any other container vxlet follows the log.

**When the pod is deleted**, vxlet runs `preStop`, stops the machine with the pod's grace period, forces it when that is over, and removes the machine, its root disk, the disks of its other containers and image volumes, and its secret store. The pod stays in the Kubernetes API until the machine is gone. So a StatefulSet's next pod cannot start on a disk that the last one still writes to.

### A container that is started again

A kubelet makes a new container in the same pod. Here the command starts again in the same machine, whether it ended by itself or vxlet ended it because its liveness probe, startup probe or `postStart` hook failed ([restart.go](../internal/provider/restart.go)). Before each run but the first the shim makes the machine as it was ([fresh_linux.go](../agent/guest/fresh_linux.go)):

| What | After a restart |
|---|---|
| Processes of the run before, and those that `kubectl exec` started in the container | Ended. Init has the command in a PID namespace of its own, and all in it goes |
| `/tmp` and `/run` | As before the first run: what was added is removed. A file of init's there that the command wrote into keeps the change |
| Volumes, an emptyDir in memory too, also one inside `/tmp` or `/run` | Stay, as in Kubernetes |
| `/dev/shm` | Stays, as in Kubernetes, where it is the pod's |
| The pod's address, hostname, boot and kernel settings | Stay |
| The root disk | **Stays**, with all that the command wrote. In Kubernetes it is new |

`preStop` runs first, and the command has the pod's grace, or the probe's, as when the pod is deleted. After a failed probe it starts again also when it ended with 0 and the policy is `OnFailure`, as the kubelet does it.

The machine itself is started again instead when that is safer:

- its agent or its shim is of a vxlet that did not do so yet, or the pod's configuration is, which then lacks the stop signal;
- the agent does not answer;
- a process of the run does not end, as one can that waits for a disk, or belongs to another user than a command that is not root;
- it is not known what was in `/tmp` and `/run` before the first run, as when there were more than 10,000 files.

Then an emptyDir in memory is lost, and the machine can come up on another worker. A pod with several containers is the exception: the others are not to end with one, so its machine stays, and vxlet's log says what is left. With `restartPolicy: Never` nothing follows, and the machine is stopped.

## Networking

Every machine has its own address in virtax's machine network, and that is the pod's IP. Pods reach each other directly. There is no CNI plugin and no kube-proxy.

What those do to a node's kernel, the agent does in each machine when it starts ([system_linux.go](../agent/guest/system_linux.go)):

- **Room for connections.** The kernel remembers each connection for two minutes after its end, and sizes the table by memory: 2048 entries in 256 MiB. Beyond that it drops new connections, so a pod could take about 17 a second and no more. The agent raises the limit to one entry for each 4 KiB of memory, and at most 131072, which is the least that kube-proxy sets.
- **Low ports.** Every user may listen on ports below 1024 and send pings, as in a pod's network under containerd and Docker. CoreDNS in k3s relies on it.

**Services** are translated in the client's own machine. The controller watches Services and EndpointSlices and builds one table for all of them ([internal/netsvc](../internal/netsvc/netsvc.go)), at most every 250 ms. It sends the whole table, with a version, to every agent. The agent turns it into nftables rules ([agent/nft](../agent/nft/nft.go)):

- A connection to a ClusterIP is rewritten to one of the Service's endpoints, chosen at random, as it leaves the machine. The endpoint sees the client pod's real address.
- `sessionAffinity: ClientIP` keeps a client on its endpoint for the time that the Service gives.
- A Service without endpoints refuses connections at once instead of letting them time out.
- Rules are changed in place, so that an update does not make new connections fail. [A test on a real kernel](testing.md#service-rules-on-a-real-kernel) checks it.

A new pod does not become Ready before it has the table. Endpoints that are ready are used; when there are none, those that still serve while they terminate are.

| Part of a Service | What happens |
|---|---|
| ClusterIP, TCP and UDP over IPv4 | Applied |
| headless Services, `ExternalName` | Work through DNS alone |
| `sessionAffinity` | Applied |
| `internalTrafficPolicy: Local` | Not applied; vxlet's log says so |
| node ports, load balancers | Applied by virtax's public ports: [see below](#services-from-outside) |
| node ports, for pods | A pod's connection to the node's address (`status.hostIP`) at a node port goes to the endpoints, by the same rules as one to the ClusterIP. A pod keeps the agent that it was made with, and one from before v0.1.4 is refused |
| `externalTrafficPolicy: Local` | Applied: one pod gets all, with the client's address |
| `loadBalancerSourceRanges` | Applied, IPv4 only, to all ports of the Service |
| `externalIPs`, `healthCheckNodePort` | Not applied; vxlet's log says so of the first |
| SCTP, IPv6 | Not supported |

### Services from outside

[expose.sh](../test/e2e/expose.sh) is the test for a real cluster. It passed on 27 December 2026 with virtax 0.1.22, a worker and an ingress node on servers of their own: of 300 requests in a row, none failed when the pod was deleted that all of them came in through.

A virtax public port is a TCP or UDP port of a public address that leads to one port of one machine. A Service of type NodePort or LoadBalancer gets one for each of its ports ([internal/expose](../internal/expose/expose.go)). One of the Service's ready pods is the **entry**: the public port leads to its machine, and its agent sends each new connection on to one of the endpoints, by the table that it has anyway. The port on the machine is the node port plus 32768, so a pod cannot listen on 62768 to 65535 itself.

- **The entry stays** for as long as it can be one, since to lead a public port elsewhere breaks the connections that are open through it. That also goes for connections to other pods, when only the entry goes.
- **When the entry is deleted, is not ready or falls asleep,** the port leads to another ready pod as soon as Kubernetes tells vxlet. When its worker dies, that is only after the 30 seconds that virtax takes to notice, and until then what comes in is dropped.
- **An endpoint sees the entry's address** and not the client's, as with kube-proxy. With `externalTrafficPolicy: Local` the public port leads straight to the container's port of one pod, which sees the client and gets all of the connections.
- **A public port is taken only once a pod can be the entry**, and released when the Service goes or changes its type, also when that happened while vxlet was away.
- **Pods that sleep** are woken by a connection from outside too, over TCP. A pod that is awake has to be the entry then: another one of the namespace, or one of `kube-system`, such as CoreDNS. The port stays with it after the pods woke, as the first connection goes through it.
- **Pods with an older agent** cannot spread connections. One of them gets all, and the event `OnePodServes` says so. The agent is the image `vxlet-agent` in virtax's configuration, and a pod keeps the one that it was made with.

A **LoadBalancer** also gets the port of the Service itself, if a range in virtax's configuration gives out that number. `status.loadBalancer` has the address only while that port answers. With a range such as 30000 to 32767, port 80 cannot be had: the status stays empty, and the event `PublicPortNotGiven` names the address and node port that do answer. A Service with a `loadBalancerClass` other than `vxlet.dev/public-port` keeps its node ports and is otherwise left alone.

`loadBalancerSourceRanges` holds for the node ports as well. When it names only IPv6, nobody is let in and the Service gets no public port (event `NoSourceRange`). A port that something else holds, such as that of the k3s API, is never touched, and the event `PublicPortTaken` says who has it.

`--public-range` names the range to use, and `none` turns all of this off.

**DNS** is the cluster's own CoreDNS, reached through its ClusterIP. The agent writes `resolv.conf` with the search domains of the pod's namespace.

**NetworkPolicy** is not enforced: nothing in vxlet reads it.

## Scale-out by fork

A Deployment asks for it with the annotation `vxlet.dev/scale: fork` on its pod template. The first replica starts from its image, as always. Later ones start from its memory ([internal/forkscale](../internal/forkscale), [fork.go](../internal/provider/fork.go)).

```mermaid
sequenceDiagram
    participant V as vxlet
    participant X as virtax API
    participant S as agent of the first replica
    participant F as agent of a fork
    Note over V,S: the probes of the first replica pass
    V->>S: PrepareFork: guard rule, sync the disk
    V->>X: Machine.Capture
    Note over V,X: the ready-point is ready
    Note over V,S: the first replica is Ready
    V->>X: Point.Pin
    V->>X: Disk.Copy of the point's boot disk
    V->>X: Machine.Create from the point
    X->>F: runs on with the first replica's memory
    F->>F: drop the old identity
    V->>X: Inside.Environment, Inside.Services
    V->>F: Reidentify
    F->>F: hostname, machine-id, DNS, old sockets closed, on-fork command
    V->>F: ApplyServices, Probe
    V->>F: the prime command, if there is one
    Note over V,F: the fork is Ready
```

**The ready-point** is a virtax point of the first replica: its memory and its disk at a moment when its probes passed. There is one for each ReplicaSet and pod template. An optional `vxlet.dev/warmup` command runs before the capture. The point is pinned, so workers keep it at hand. Every fork starts from it, never from another fork.

**It is captured before the first replica is Ready.** A request that the replica is in the middle of would go on in every fork. So once its probes pass, vxlet captures it, and says that it is Ready when the point is. No Service sends it anything until then. Three limits of that:

- The pod waits for 30 seconds at the most, the warmup included. That is as long as a machine that is to stop waits for its point, and at most half of what the other replicas wait. A capture that is refused does not keep it. After the 30 seconds it is Ready and the capture goes on. Its memory has most likely been taken by then, unless the warmup takes that long.
- Traffic that does not go by readiness reaches it all the same: a client that has the pod's address, or a Service with `publishNotReadyAddresses`.
- When a point is lost, as after three failed forks, the next one is made of a replica that serves already. Making that one unready would take it away from its clients. **Its capture can fall into the middle of a request**, and each fork then goes on with that request: it can write to a database a second time. Forks have none of the source's connections, so no client gets an answer twice.

Replicas that are created before there is a point wait for it, up to a limit: twice the measured cold start of the first replica, 4 minutes at the most, and 60 seconds when nothing was measured. After that they start from the image. A new ReplicaSet goes by the last measure of its Deployment, which can only make the wait longer than 60 seconds, since the new version may be slower. The measure is also a label of the point, `vxlet.dev/cold-start`, so a controller that starts anew knows it as long as one of the Deployment's points is there.

**Its inputs are checked.** A fork keeps what the first replica started with: its variables, and what it read from files at its start. So the point carries a hash of the image's digest, the plain variables, the versions of the ConfigMaps and Secrets that the pod uses as variables or as files, and the agent's version ([inputs.go](../internal/forkscale/inputs.go)). When one of them changes, new pods do not use the old point:

- The next new pod starts from its image, is captured, and is the source of those after it. The replicas that run are not captured again, since they have the old inputs. The event `ForkPaused` on the ReplicaSet says what changed. A controller that has started anew and has not seen what the inputs were before says only that something did.
- The versions are those of the whole object, so a new label on a Secret counts as a change too.
- With Kubernetes' default `enableServiceLinks`, a pod has variables of every Service in its namespace. A Service that was only added since does not count: the replicas that run do not have its variables either, and neither has a fork. One that was changed or removed does count. To tell them apart, the hash comes with the time at which the newest of the Services was made.

**A fork becomes a pod of its own** before it gets any traffic:

1. Before the capture the agent installs a guard rule: no packet may leave from an address that the machine does not have. virtax drops such packets at the machine's network device as well; the rule only stops them one step earlier, inside the guest.
2. Right after the start the agent gives up the old identity, puts a random machine-id in place, and closes sockets bound to the old address. virtax tells it of the fork in two ways, by a hook and by the new machine's id in its configuration. Which comes first depends on virtax's version. The first one counts.
3. vxlet gives the machine its own environment and services, with a new token and a higher generation number, and calls `Reidentify`. The agent writes the hostname, hosts file, machine-id and DNS settings of the new pod, and runs the pod's `vxlet.dev/on-fork` command if there is one.
4. Until then the pod's status names no machine, so nothing is sent to it. Then it gets the Service table and its probes, like any pod.

A fork that has no identity after 30 seconds is destroyed without running its hooks, and tried again. After two failed forks a pod starts from the image. After three failed forks in a row the point is not used any more.

**Not every pod may be forked** ([forksafe.go](../internal/forkscale/forksafe.go)). vxlet starts these from their image and says why in the event `ForkUnsafe`:

- pods that belong to no ReplicaSet, or whose restart policy is not `Always`;
- pods with several containers or init containers;
- pods that use their own name, UID or IP in a variable, command, `subPath` or file;
- pods with a persistent volume;
- pods with an image volume, whose disk would have to go with the memory.

**What a fork still shares** with its source:

- What the application itself remembered: a hostname it read at the start, an identifier it made up, and the state of its random generators, OpenSSL's among them, so that forks give the same "random" values. vxlet cannot see that. `vxlet.dev/on-fork` is the place to repair it: [below](#random-values).
- The kernel's `boot_id`.
- Memory pages that neither has written to since. That is where the saving comes from. It is also a side channel between replicas of the same Deployment, as with any system that shares memory between machines.

**Points are removed** ([sweep.go](../internal/forkscale/sweep.go)) 10 minutes after their ReplicaSet was scaled to nothing, which is what a rollout does to the old one, 5 minutes after the ReplicaSet was deleted, and 30 seconds after a point's inputs are out of date. The 5 minutes are counted by the controller that runs, so after its restart they begin anew. vxlet looks once a minute, which can come on top of each of these times.

### Priming

A fork is Ready before it is fast: its first request touches memory that this machine has not touched before, and on a server that is itself a virtual machine that is slow ([figures](figures.md#why-the-first-request-is-slow)). With the annotation `vxlet.dev/prime` a command runs in each fork first, such as one request to its application ([prime.go](../internal/provider/prime.go)):

```yaml
vxlet.dev/scale: fork
vxlet.dev/prime: "curl -sf -o /dev/null http://127.0.0.1:8080/some/usual/request"
vxlet.dev/prime-when: before-ready   # or after-ready
```

- **When.** Once the fork has its own identity and Services, and its probes pass for the first time. The command runs in the same way as the warmup, as root in the machine.
- **`before-ready`** keeps the pod from being Ready until the command has ended. It is for a few replicas whose first answers matter. **`after-ready`** has it Ready at once and primes it behind that. It is for many replicas at a time, where most of them would otherwise wait for their turn.
- **It does not make the first answer come sooner.** It moves the wait from a user's request to before Ready. It uses processor time and memory that the first requests would have used later.
- **The queue.** Two forks at a time are primed on each virtax worker, since a nested server maps the pages of all machines one after another. Forks that have no identity yet go first, for up to 30 seconds each. Pods that wait to be Ready go before those that are.
- **It never fails the fork.** The pod is Ready after a command that fails, one that has not ended after 30 seconds, and one whose answer is lost, as when the machine moves to another worker meanwhile. A pod that has waited 30 seconds for its turn is Ready without. So it is Ready at most a minute later than without the annotation. The events are `PrimeFailed` and `PrimeSkipped`. They do not repeat what the command wrote. With `after-ready` the wait for the turn has no limit, as it keeps nobody.
- **The first replica is not primed**, nor is any other that started from its image: it has touched its memory itself. Whether its first request after the capture is slower was not measured. A container that is started again is not primed either, since it does not have the memory of another any more.
- **The condition `vxlet.dev/Primed`** of the pod says how it went, and `kubectl vxlet status` has it in the column `PRIMED`. A pod is told to be Ready in the same status. So a controller that starts anew leaves a pod alone that was Ready or was primed. For one in the middle it runs the command again, which therefore has to stand running twice.
- **Requests that need other memory** than the prime are still slow the first time. We expect the same after a pod has slept or has moved, and have not measured it. The command does not run again then.

[prime.sh](../test/e2e/prime.sh) tests this on a real cluster. It passed on virtax 0.1.22 on 27 December 2026.

### Random values

Forks go on from the state that a random generator in the application's memory had at the capture, so they give the same "random" values, Python's `random` and OpenSSL's `RAND_bytes` among them. The kernel's (`/dev/urandom`, `getrandom`) differ in each fork. An application that makes keys, tokens or identifiers from generators of its own has to seed them anew. Give it a way to be told, and tell it in `vxlet.dev/on-fork`, which runs before the pod is Ready:

```python
def reseed(*_):
    random.seed()                       # from the kernel
    ssl.RAND_add(os.urandom(32), 32.0)  # has OpenSSL seed its generators anew

signal.signal(signal.SIGHUP, reseed)    # or call it for POST /reseed
```

```yaml
vxlet.dev/on-fork: "curl -sf -X POST http://127.0.0.1:8080/reseed"
```

- The command runs where `kubectl exec` does, so it sees the application's processes under their own numbers. A request is still better than a signal such as `kill -HUP $(cat /run/app.pid)`: it ends when the generators are seeded, and it fails when they are not. A fork whose on-fork command fails is not used.
- Do not use `vxlet.dev/prime` for this. A fork serves also when that fails.
- An application with several processes has to reach each of them. So does one with several generators: NumPy's and PyTorch's have their own `seed`.
- The endpoint should answer only on `127.0.0.1`, or do no harm when somebody else calls it.
- What was drawn before the capture is in every fork as well, such as a key made at the start.

[prime.sh](../test/e2e/prime.sh) has a small application with and without this.

### Copies of one pod

`kubectl vxlet fork pod/x` makes a new pod with the memory of a running one ([podfork.go](../internal/provider/podfork.go)). It uses the same steps with a point of its own, which is removed once the copy runs. The plugin leaves out the labels that a Service or a ReplicaSet selects, so the copy gets no traffic. Pods with persistent volumes or image volumes are refused.

## Moves

`kubectl vxlet move pod/x --to <worker>` sets `vxlet.dev/move-to` on the pod. vxlet calls virtax's `Machine.Move`, which carries the memory and disks to the other worker while the machine runs ([move.go](../internal/provider/move.go)). The pod object, its UID and its IP stay as they are. Both workers belong to the same Kubernetes node, so Kubernetes has nothing to reschedule.

An event tells the end: `Moved`, `MoveFailed`, or `MoveStuck` with what to do. How long the machine stood still, as virtax reports it, goes to the status ConfigMap. Moves that somebody else starts, such as a drain of a worker in virtax, are followed and reported in the same way.

Once in our first 300 moves, the new worker was not ready in time and virtax switched the machine over through a point. Then the machine runs nowhere for some tenths of a second. vxlet leaves the pod's status as it is for up to ten seconds, so that the pod does not lose its Service over it.

**A lost packet can cost a DNS lookup 5 seconds.** A move sends the pod's memory over the network between the workers as fast as it goes. On the servers where we measured, one or two packets of *other* connections were then lost in some of the moves, on the link between the servers and before virtax or vxlet had them again. TCP sends such a packet again, within about a second at the start of a connection. A DNS question over UDP is sent again only when the client's resolver gives up waiting, which is 5 seconds by default. So clients whose DNS server is on another worker can see that once in a while, also when they do not talk to the pod that moves. Kubernetes' own setting shortens it, in the client's pod: `dnsConfig: {options: [{name: timeout, value: "1"}, {name: attempts, value: "3"}]}`.

What was measured on two workers is in [bench/README.md](../bench/README.md#load). A session of `kubectl exec` or `logs -f` with the pod that moves ends at the switch and has to be opened again. Connections to the pod itself stay open.

## When a worker dies

virtax calls a worker dead that has said nothing for 30 seconds (`dead_after`). Kubernetes does not see it, as all workers are one node, so vxlet does what Kubernetes does for a node ([dead.go](../internal/provider/dead.go)). [deadworker.sh](../test/e2e/deadworker.sh) tests it on two servers. It passed on 27 December 2026 with virtax 0.1.22, once with the second server frozen for 73 seconds and once with its power cut and the server started again 72 seconds later. Its pods were not ready 25 to 36 seconds after the server was gone. With a toleration of 40 seconds, a Deployment had its four replicas again after about 70. A worker that only loses its network has not been tested.

**What virtax says, and what it does not.** The machines of a dead worker [stay assigned to it](https://docs.virtax.dev/setup/worker-failure), in the phase that it last told, and cannot be started on another worker. A disk is a block of one machine at a time, and stays so as long as that machine exists. virtax's documentation names nothing that stops the machines of a worker that is only cut off. They may run on, and vxlet never takes them for stopped.

With virtax 0.1.22 on two servers, one of them frozen for 83 seconds, a machine on the dead worker could be stopped and removed at once by hand. Its disk could not be removed: "a worker has not let the disk go yet". The documentation has this refusal from 0.1.22, and we do not know what older versions do. So vxlet does not rely on it. As long as the worker is dead it sends its machines no stop and no removal, and with the machine there virtax gives its disks to no other.

| | What happens |
|---|---|
| At once | Each pod on the worker is not ready, so its Services send it nothing, and a public port that led to it leads to another pod. The event `WorkerDead` and the message of the pod's `Ready` condition name the worker, and the event says whether the pod will be replaced. |
| After the pod's toleration for `node.kubernetes.io/unreachable`, 300 seconds by default | A pod of a ReplicaSet without persistent volumes is deleted, with the event `ReplacedOnDeadWorker`, if there is another worker for the next one. The ReplicaSet makes another at once. As with a node that Kubernetes cannot reach, the old one may still run. |
| Never | Pods of a StatefulSet, pods with a persistent volume, and pods that belong to no ReplicaSet, those of Jobs among them, are not replaced. |
| A deleted pod | It stays in `Terminating` until the worker is back, and says why in an event every half hour. |
| The worker is back | Its pods are probed anew and become ready. If its server was started again, their containers have been restarted. The machines of the pods that were deleted are stopped and removed. |

`kubectl delete pod --force` frees the name of a pod and not its volumes: the next pod waits, with the message that a machine has the disk. A volume of a server that never comes back is therefore not reachable through vxlet.

After a restart, the controller asks virtax's history of events when the worker died. When virtax does not have that event any more, the time counts from the restart.

**When Kubernetes is on it.** `deploy/k3s-up.sh` makes one machine for k3s, and virtax may move it, as when a worker is drained. If its server dies, no vxlet can lead or tell anything until it is back. We saw this once, when we cut the power of that server by mistake: it was back after a minute, and 30 seconds later all pods that Kubernetes still knew were ready. It had forgotten the two made just before the cut, as k3s had not yet put its last changes on the disk, and vxlet removed their machines. The disk of a volume that was forgotten too stayed, since vxlet never deletes one that it was not asked to: `vx disk list` shows it as `pvc-...`. Look with `vx machine list` where `k3s-<cluster>` runs.

**Moves afterwards.** With virtax 0.1.22, a machine that virtax started again after such a power cut could not be moved: "the host module does not say what the machine wrote". The event `MoveFailed` tells the reason at once and the pod runs on. A pod made anew on the same worker moved. So delete a pod of a Deployment there in place of moving it. On 28 December 2026 we tried it with virtax alone, without vxlet, on two servers: with 0.1.22 three of six machines could not be moved after the power cut, and with 0.1.25 all six could. vxlet itself has not been tested with 0.1.25.

**Spread.** So that one dead worker does not take all replicas, a new pod goes to the worker that has the fewest pods of the same owner ([spread.go](../internal/provider/spread.go)). Forks do too. It is a preference: a worker that does not take the machine is passed over, and at last virtax chooses.

## Storage

The CSI driver `vxlet.dev` makes a virtax disk for each PersistentVolumeClaim ([internal/csi](../internal/csi/controller.go), [deploy/csi](../deploy/csi/README.md)):

| Kubernetes | virtax |
|---|---|
| a new volume | `Disk.Create` |
| VolumeSnapshot, volume from a snapshot, clone of a volume | `Disk.Copy`, copy-on-write |
| a larger claim | `Disk.Grow`; the file system in a running machine grows too |

There is no node part of the driver, which would mount a volume on a host and then into a container. The disk is attached to the machine when the machine is made. So volumes are `ReadWriteOnce` with an ext4 file system. Raw block volumes and mount options are not supported.

When a volume that is in use cannot be copied directly, the driver takes a capture of the machine and copies the disk from that. virtax says that it copies a disk in use directly, so this second way should not be needed, and it is tested against a fake virtax only. A snapshot has what the file system had at one moment. It does not ask the application to write out its own state, so a database recovers from it as after a power cut.

## When something crashes

vxlet keeps no database. What belongs to it in virtax carries labels ([state.go](../internal/state/state.go)): the cluster's name, the pod's UID, the role of the object, and the point it came from. A controller that starts lists those objects and the pods, and goes on from there:

- Every step can be done twice. Before a machine is made, vxlet looks for one with the pod's UID. When there are two, because an answer was lost, one is removed.
- A fork whose identity was not finished is known by the pod's status, which names no machine yet, and is taken up again.
- Machines, disks, stores and points of pods that no longer exist are removed at the start and every 5 minutes. For points there is a wait of 2 minutes after the start.
- The disk of an image is removed when nothing has needed it for an hour ([clean.go](../internal/images/clean.go)): no pod of the node, for a container or an image volume, no root disk and no ready-point. `--unused-images` changes the time. A controller that starts anew counts from its first look. A pod that finds the disk gone fetches the image again.
- `vxlet gc --dry-run` lists what would be removed, and changes nothing. It does not list the disks of images, as it does not know when they were last needed.

**Crash points.** The controller can be told to kill itself at 14 named places, each right after or before a call that changes something ([chaos.go](../internal/chaos/chaos.go)). The crash suite does that at every one of them, starts a new controller, and checks that the result is as if nothing had happened. See [testing.md](testing.md#crashes).

While the controller is away, pods run on, restarts included, and Services keep the endpoints they had. New pods wait. Probes are not made.

### A second vxlet

With `--leader-elect` a second `vxlet up` can stand by for the same node ([leader.go](../internal/node/leader.go)). Which of the two runs the node is in the Lease `vxlet-system/vxlet-virtax-amd64`. The other one listens nowhere and changes nothing. When it gets the Lease it starts as any controller does, from the labels in virtax and the pods in Kubernetes, so a takeover is a restart on another host. Every vxlet of the node needs the flag: one without it does not look at the Lease.

- **The leader dies.** The other one begins once the Lease has not been renewed for 15 seconds. In 6 kills in the middle of making pods, on one computer with a fake virtax, the node was up again after 15.9 to 18.7 seconds, 17.5 in the middle. The timers allow for up to 24 seconds and the start of vxlet. On two real hosts with virtax 0.1.22, ten pods were made and the leader was killed a second later. In 7 of 7 runs all ten became ready, each with one machine, 21 to 31 seconds after they were asked for.
- **The leader is stopped** with SIGTERM. It ends its work, gives the Lease up, and whichever of the two asks first begins within 5 seconds. With systemd that is often the same host, as it starts the service again at once.
- **The leader does not reach the Kubernetes API.** 10 seconds after the last renewal it ends its process, with nothing put in order, and so 5 seconds before another can begin. The price is that an outage of the API of more than 10 seconds ends vxlet, where without the flag it waits. The pods go on. systemd starts it again, and it stands by.
- **The leader's server is frozen and goes on later.** It ends as soon as it finds the Lease overdue or in other hands, within about 2 seconds. virtax does not know of the Lease, so a call that it makes in that time counts. As after any crash, a second machine of a pod is found by its labels and removed.

| Set-up | |
|---|---|
| Two services on one host, with the same flags | Works against a crash of the process. The ports are free again when the old process is gone. One that hangs without ending keeps them, and the new one then fails and tries again |
| Two hosts, each with its own relay address | Meant for a server that dies. The new leader writes its address and port into the node, and the API server goes there for `logs`, `exec` and metrics. Tested on two servers with [leader.sh](../test/e2e/leader.sh). [How to set it up](../deploy/README.md#a-second-vxlet) |
| Two hosts and pods that sleep | Not supported. The relay takes a connection that wakes a pod to vxlet on its own host alone, so give both `--wake-listen ""` |

What does not come along to another host: the kept logs of pods that have ended, and sessions of `exec` and `logs -f`, which break. `status.hostIP` is the relay's address, so it changes; a variable made of it does not in pods that run. And a second vxlet helps only as far as virtax's control plane and the Kubernetes API outlive the server that died: with one control node on it, there is nothing to take over.

## What is known to be missing

- An Ingress. A Service is reached by address and port only, over IPv4.
- Two Kubernetes clusters with the same `--cluster` name on one virtax cluster would remove each other's machines.
- The agent and the controller have to be the same version.
- An on-fork or a prime command can run twice when the controller is killed at the wrong moment.
- The bench has no stage of its own for a prime before Ready: it is in "Services applied and probes passed".
- A key that is taken out of a Secret or ConfigMap and put back can leave a running pod without that file, if the controller is killed in between, right after it removed the file. Taking the key out and putting it back once more brings it back.
- Only one controller may run for a node, unless [all of them have `--leader-elect`](#a-second-vxlet). Nothing stops a second one without it.
