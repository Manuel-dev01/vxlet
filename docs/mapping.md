# What vxlet does with each field of a pod

vxlet turns a pod into a virtax machine and a configuration for the agent inside it. This page lists the fields of a pod and what becomes of each. It was written from the code: [internal/mapping](../internal/mapping), which works out the machine, and [internal/provider](../internal/provider), which runs it. When the code and this page differ, the code is right and the page has a bug.

There are four outcomes:

| Word | Meaning |
|---|---|
| **Applied** | It does what it does on another Kubernetes node. Differences are named. |
| **Refused** | No machine is made. The pod stays `Pending`, and its container waits with the reason and message given here. Most reasons also come as an event. |
| **Warning** | The pod runs without it, and a line in vxlet's log says so. Nothing shows in Kubernetes unless an event is named. |
| **No notice** | The pod runs without it, and nothing says so. These are gaps. They are all [listed together](#left-out-without-notice). |

A refused pod stays `Pending` and does not become `Failed`. A ReplicaSet would replace a failed pod without end. The one exception is a [sysctl](#security) that is not allowed, where the kubelet fails the pod as well. The reasons are the kubelet's own where there is one. `UnsupportedPodSpec` and `HostPathUnsupported` are vxlet's.

The fields that only the Kubernetes scheduler or a controller reads (`nodeSelector`, `affinity`, `tolerations`, `topologySpreadConstraints`, `schedulerName`, `priorityClassName`, `schedulingGates`) work as always, and vxlet does not look at them. All of vxlet's workers of one processor architecture are one Kubernetes node. So affinity and spreading between nodes say nothing about which worker a pod gets: virtax chooses that.

## Containers and the image

| Field | Outcome | What happens |
|---|---|---|
| `containers` | Applied | The first one's command runs in the pod's machine. Each further container has a disk of its own image in the same machine, and the agent runs its command there, in a root file system, cgroup and log of its own. All share the machine's kernel, network, hostname and `/dev/shm`. |
| the size of a pod with several | Applied | The machine has the sum of what the containers ask for. The limits of all but the first container also hold for each by itself; the first has what is left. |
| `initContainers`, sidecars among them | Applied | One after the other, before the others start. A sidecar (`restartPolicy: Always`) runs on beside them, and is ended when a Job's work is done. |
| `ephemeralContainers` (`kubectl debug`) | Applied | Each starts in the running machine, from a disk of its own: see [ephemeral containers](#ephemeral-containers). |
| `image` | Applied | The tag is resolved to the digest for the node's architecture. Each image becomes one virtax disk, and each pod gets a copy-on-write copy of it. Reasons: `ErrImagePull`, `ImagePullBackOff` (10 s, doubling to 5 min), `InvalidImageName`. |
| `imagePullPolicy` | Applied | `Always` asks the registry for the digest each time. `IfNotPresent` takes the disk that is there; a tag is looked up again after 10 minutes. `Never` gives `ErrImageNeverPull` without a disk. |
| `imagePullSecrets` | Applied | User names and passwords. A registry's identity token is not used. A Secret that is missing is logged and skipped. |
| `command`, `args` | Applied | With `$(VAR)` expanded. A variable from a Secret works here too, but its value then stands in virtax's record of the machine, and vxlet's log warns of that. |
| `workingDir` | Applied | Made when the image does not have it. |
| `ports` | Applied | For information, as in Kubernetes, and for probes that name a port. |
| `ports[].hostPort` | Refused | `UnsupportedPodSpec` |
| `stdin`, `stdinOnce`, `tty` | Applied | The agent's shim keeps the input open or gives the command a terminal, and `kubectl attach` reaches it there. For a container without them, `attach` shows what it writes from then on. That goes on when the container is started again. The input or the terminal of a container that was made by a vxlet from before this is not there. |

### Ephemeral containers

`kubectl debug -it pod/web --image=busybox` adds a container to a pod that runs. vxlet makes a disk from its image, plugs it into the running machine, and the agent runs the container beside the others. It starts whatever the others do, also during init containers. It runs once and is never started again, not after its machine was stopped either: its status then says that it ended with 137. It changes nothing in the pod's phase or readiness. `exec`, `logs` and `attach` work with it. A pod that sleeps is woken for it.

- **`targetContainerName`** needs nothing. The container sees the processes of all containers of the pod, and so those of its target, as with `shareProcessNamespace`. The target's files are at `/proc/PID/root`. The API server and `ps` do not show which container a process belongs to.
- **Volumes** can be those that another container of the pod has. One that no container mounts is not in the machine, and a file volume that is mounted by `subPath` alone is not either. The container then waits with the reason.
- **Variables** with the value of a Secret are refused with a reason, since virtax's secret files are given for the whole machine.
- **An agent from before** this does not know such containers. The container waits, and an event says that the pod has to be started anew.
- **Forks**: a pod with an ephemeral container is not captured as a ready-point, since its disk would have to go with the memory. For the same reason a pod that `kubectl vxlet fork` makes of it does not start: it waits, and its status names the disk. Replicas start from the point that is there already.

## Variables

| Field | Outcome | What happens |
|---|---|---|
| `env` with a value | Applied | |
| `env[].valueFrom.secretKeyRef`, `configMapKeyRef` | Applied | Secret values go through a virtax secret store. When one that is not optional is missing the container waits with `CreateContainerConfigError`, and starts when it appears. Events: `MandatorySecretNotFound`, `MandatoryConfigMapNotFound`, and the same for a key. |
| `env[].valueFrom.fieldRef` | Applied | `metadata.name`, `.namespace`, `.uid`, `.labels['x']`, `.annotations['x']`, `spec.nodeName`, `spec.serviceAccountName`, `status.hostIP(s)`, `status.podIP(s)`. Others are refused. `status.hostIP` is the address of vxlet's relay, not of the worker. |
| `env[].valueFrom.resourceFieldRef` | Applied | Requests and limits of `cpu` and `memory`. Others are refused. |
| other sources in `valueFrom` | Refused | `UnsupportedPodSpec` |
| `envFrom` | Applied | `env` wins over `envFrom`, and that over Service variables. |
| `enableServiceLinks` | Applied | |
| `HOSTNAME`, which every container gets | Applied | The pod's hostname, unless the pod sets the variable itself. `kubectl exec` has it too. A process that came out of the memory of another pod keeps the variable of that one, as it keeps all its variables: it has to ask the system (`hostname`, `gethostname()`), which says the fork's own name. `kubectl exec` and a command that is started again in a fork have the fork's. |

## Size

A machine has one size, so requests and limits become one number: the container's limit, or else the pod's own limit (`spec.resources`), the container's request, or the pod's own request. See [resources.go](../internal/mapping/resources.go).

| Field | Outcome | What happens |
|---|---|---|
| `resources` for `cpu` | Applied | Rounded up to whole CPUs; 1 when nothing is said. There is no throttling below a whole CPU: `100m` gets one virtual CPU. |
| `resources` for `memory` | Applied | In whole MiB, at least 256 MiB; 1 GiB when nothing is said. It is the size of the whole guest, whose kernel and agent use a part of it. **The machine is as large as the limit, not the request, and virtax asks for that much free memory on a worker when it starts.** |
| a CPU limit above the largest worker | No notice | Lowered to that worker's CPUs, but not below what the pod requests. |
| a memory limit above the largest worker | Warning | The pod gets its request, or 1 GiB if it has none of its own. Event `MemoryLimitCapped`. |
| `resizePolicy` | Applied in part | A machine whose first container has one can grow to twice its size, for `cpu` and `memory` each on its own. No container is started again for a resize, not even with `RestartContainer`. |
| `resources` changed while the pod runs (`kubectl patch --subresource resize`) | Applied in part | The machine grows without a restart, within the room that it got when it was made. Its memory grows in steps of 128 MiB. **It never gets smaller**: the pod then keeps what it has, and its condition `PodResizePending` has the reason `Infeasible` and says why. So it does for more than twice the size, and for the limits of a container other than the first. While a worker has no room the reason is `Deferred`, and vxlet asks again every minute. A pod that sleeps gets its new size when it wakes. |
| `resources` for `ephemeral-storage` | Applied in part | The scheduler counts requests against the [size of the storage pool](architecture.md#the-node). A limit is not applied, with a warning. |
| `resources` for huge pages, devices, and `claims` | Warning for a limit | Not applied. |
| `runtimeClassName` | Warning | Not applied. |
| `overhead` | No notice | |

## Life and restarts

| Field | Outcome | What happens |
|---|---|---|
| `restartPolicy` | Applied | The agent starts the command again inside the same machine: at once the first time, then after 10 s, 20 s and so on up to 5 min, and from the start again after a run of 10 min. What the kubelet keeps stays: volumes, those in memory too, `/dev/shm`, the pod's address. The command's processes, `/tmp` and `/run` are gone. **The root disk stays as well**, with all that the command wrote to it: on another node a restarted container gets a new file system. More in [the architecture](architecture.md#a-container-that-is-started-again). |
| a container's own `restartPolicy` | Applied to init containers | `Always` makes a sidecar. |
| `restartPolicyRules` | Refused | `UnsupportedPodSpec` |
| `terminationGracePeriodSeconds` | Applied | |
| `activeDeadlineSeconds` | Applied | The pod becomes `Failed` with `DeadlineExceeded`. |
| `lifecycle.postStart`, `preStop` | Applied | `exec`, `httpGet` and `sleep`. A `tcpSocket` hook always fails; Kubernetes has deprecated it. |
| `lifecycle.stopSignal` | Applied | |
| `terminationMessagePath`, `terminationMessagePolicy` | Applied | `FallbackToLogsOnError` takes the last 80 lines or 2 KiB of the log. |
| `livenessProbe`, `readinessProbe`, `startupProbe` | Applied | All thresholds, delays and the probe's own grace. `httpGet`, `tcpSocket` and `grpc` are asked by the agent inside the machine, at the pod's own address. `exec` runs through virtax. A probe that could not be asked at all does not count as a failure. A fork counts as started, and is probed at once. A container that fails its liveness or startup probe is ended and started again inside its machine, as by `restartPolicy`. The whole machine is started again, and an emptyDir in memory is lost, for a pod that an earlier vxlet made, and when the agent does not answer or something of the container does not end. |
| `readinessGates` | Applied | |

## Names, DNS and the network

| Field | Outcome | What happens |
|---|---|---|
| `hostname`, `subdomain` | Applied | Cut at 63 characters. |
| `setHostnameAsFQDN` | Warning | Not applied. |
| `hostAliases` | Applied | Lines in `/etc/hosts`. |
| `dnsPolicy`, `dnsConfig` | Applied | `ClusterFirst` and `ClusterFirstWithHostNet` give the cluster's DNS, `None` only `dnsConfig`. `Default` gives the machine's own resolver settings, since there is no node whose settings it could have. |
| the host name and `/etc/resolv.conf` after a live move | Applied | Virtax gives a machine that arrives its own host name and name server. The agent puts back the pod's within a fraction of a second. The host name is always the pod's. What the pod itself wrote into `/etc/resolv.conf` stays, as on another node. |
| `hostNetwork` | Refused | `UnsupportedPodSpec` |
| `hostPID`, `hostIPC` | Refused | `UnsupportedPodSpec` |
| `shareProcessNamespace` | Warning | Not applied as such: all processes of a pod's machine are in one process namespace. |

What becomes of the fields of a Service is in [architecture.md](architecture.md#networking). Of those that have it reached from outside:

| Field | | |
|---|---|---|
| `type: NodePort`, `nodePort` | Applied | A virtax public port of the same number, which virtax's configuration has to give out. Tested against a fake virtax only, as all of this table. |
| `type: LoadBalancer` | Applied | The node ports, and the Service's own port if virtax gives that number out. `status.loadBalancer` has an address only when it does. |
| `externalTrafficPolicy` | Applied | `Local`: one pod gets all connections, and sees the client's address. |
| `loadBalancerSourceRanges` | Applied | IPv4 only. The node ports are restricted too. |
| `loadBalancerIP` | Applied | The public address to take the ports of. |
| `loadBalancerClass` | Applied | None or `vxlet.dev/public-port`. Another class is left to others, but its node ports are served. |
| `allocateLoadBalancerNodePorts: false` | In part | Without a node port one pod gets all connections. |
| `externalIPs`, `healthCheckNodePort` | Not applied | |

## Volumes

| Field | Outcome | What happens |
|---|---|---|
| `emptyDir` | Applied | A directory on the pod's root disk, or a file system in memory with `medium: Memory`. |
| `emptyDir.sizeLimit` | Applied with `medium: Memory` | On disk: warning, not applied. |
| `secret`, `configMap`, `downwardAPI`, `projected` | Applied | With `items` and modes. When the object changes, or the pod's labels or annotations do, the files follow, also when a key or an optional object comes or goes. The volume is a mount in memory that can only be read, and hides what the image has there. Each file is replaced as a whole, but not all files of a volume at one moment, as the `..data` link of the kubelet does it. When an object that is not optional is deleted, the pod keeps its files, as with the kubelet. Missing ones that are not optional: `CreateContainerConfigError`. |
| `serviceAccountToken` in `projected` | Applied | Asked of the API server for this pod, and renewed when a fifth of the life that the API server gave it is left, and once a day at the least. |
| `clusterTrustBundle` in `projected` | Applied | By name, or by signer and labels: each certificate once, in one file, which follows the bundles. In a cluster that serves `certificates.k8s.io/v1` ClusterTrustBundles, as Kubernetes 1.37 does. |
| other sources in `projected`, such as `podCertificate` | Refused | `UnsupportedPodSpec` |
| `status.podIP` as a file of `downwardAPI` | Refused | It works as a variable. |
| `persistentVolumeClaim` | Applied | For volumes of vxlet's own driver, `vxlet.dev`: the disk is part of the machine. The pod waits until the claim is bound. Volumes of other drivers, raw block volumes, and one claim behind two volumes of a pod are refused. |
| `ephemeral` | Applied | Like a claim named `<pod>-<volume>`. |
| `hostPath` | Refused | `HostPathUnsupported`: there is no host to share. |
| `image` | Applied, only to read | The volume is a disk of the pod's own, copied from the disk of the image. `pullPolicy` and `imagePullSecrets` count as for a container's image, and a failure is told with the same reasons, on the first container that mounts the volume. See [image volumes](#image-volumes). |
| other kinds (`nfs`, `csi` inline and more) | Refused | `UnsupportedPodSpec` |
| `volumeDevices` | Refused | `UnsupportedPodSpec` |
| `volumeMounts` | Applied | One volume may be at several places. |
| `volumeMounts[].readOnly` | Applied | |
| `volumeMounts[].subPath`, `subPathExpr` | Applied | A path that leaves the volume, or that a Secret or ConfigMap does not have, gives `CreateContainerConfigError`. |
| a `subPath` of a Secret, ConfigMap or the like in the first container | Applied | The file is written over the image's on the root disk. Unlike on another node it can be written, and follows changes of the object. |
| a Secret, ConfigMap or the like at `/etc`, `/var`, `/run` or another directory that vxlet needs itself | Applied in part | In the first container its files are put among those that are there. |
| a mount at `/`, `/run` or `/var/run` | Refused in part | An `emptyDir` or a claim can be there only whole, once and to write, because virtax's init and the agent keep files of their own at `/run`. A size limit of an `emptyDir` at `/run` has no effect. |
| a mount of the first container at `/etc/hosts`, `/etc/hostname` or `/etc/resolv.conf` | Applied | The file is the pod's, and vxlet does not write it. The other containers have the pod's usual one. |
| `mountPropagation` | Warning | Not applied. |
| `recursiveReadOnly` | No notice | |

### Image volumes

A volume with `image` shows the files of an image, which virtax makes a disk of as it does for a container's. Several containers can mount it, init containers and sidecars among them, whole or by `subPath`. **This was tested against a fake virtax only**, with the agent's part on a real Linux kernel.

- **Only to read**, also with `readOnly: false`. Programs in it can be run, as in Kubernetes from 1.36 on.
- **A `subPath` that the image does not have** is not made. The container does not start, and its status says so. A `subPath` can be a file too.
- **`fsGroup`** changes nothing in it.
- **A volume that no container mounts** is not fetched. The kubelet does fetch it.
- **In the first container** it cannot be at a place that vxlet needs itself, such as `/`, `/etc`, `/var` or `/run`: `UnsupportedPodSpec`.
- **Scaling by fork**: a pod with an image volume starts from its image, with the event `ForkUnsafe`, and `kubectl vxlet fork` refuses it. The disk of the volume would have to go with the memory.
- **An artifact that is no container image** may or may not work: virtax makes the disk, and we have not tried one.
- **An agent from before** this refuses the pod's configuration.
- The status does not have the digest of the volume's image.

## Security

A pod's boundary is the virtual machine. The security context is about the inside of it. A process that runs as root in the pod is root in a guest of its own, and not on the worker. The containers of a pod share that guest: root in one of them can reach the agent, and so the others. Do not put containers in one pod that are to be kept from each other.

| Field | Outcome | What happens |
|---|---|---|
| `runAsUser`, `runAsGroup` | Applied | |
| `runAsNonRoot` | Applied | `CreateContainerConfigError` when the user is root, or is a name and so not known to be another. |
| `fsGroup` | Applied | To `emptyDir`, claims, Secrets and ConfigMaps. |
| `fsGroupChangePolicy` | Applied | |
| `supplementalGroups` | Applied | |
| `supplementalGroupsPolicy` | No notice | |
| `readOnlyRootFilesystem: true` | Applied | |
| `sysctls` | Applied, or refused | The agent sets them in the pod's machine at each boot before any container runs, and a fork has them too. The kubelet's safe ones are allowed. Others need `vxlet up --allowed-unsafe-sysctls=net.core.somaxconn,kernel.msg*`. Unlike the kubelet, vxlet lets that name any sysctl, since the kernel is the pod's own. Without it the pod becomes `Failed` with the reason `SysctlForbidden`, as with the kubelet. One that the kernel refuses keeps the pod from becoming ready, and the event says which. An agent from before version 4 of its configuration cannot set them: a pod gets its agent with its machine. As with Docker and k3s, every user may listen on ports below 1024 and send pings unless the pod says otherwise. |
| `capabilities.drop`, and `capabilities.add` beside it | Applied | |
| `privileged`, `capabilities.add` alone | Nothing to do | A process has every capability of its own machine unless they are dropped. |
| `allowPrivilegeEscalation: false` | Applied | |
| `seccompProfile`, `appArmorProfile`, `seLinuxOptions`, `procMount` | Warning | Not applied. |
| `hostUsers: false` | Warning | Not applied. |
| `os.name` | Refused unless `linux` | `UnsupportedPodSpec` |
| `serviceAccountName`, `automountServiceAccountToken` | Applied | Through the projected volume that Kubernetes adds to the pod. |

## vxlet's annotations

| Annotation | On | What it does |
|---|---|---|
| `vxlet.dev/scale: fork` | the pod template | New replicas start from the memory of the first ready one. See [architecture.md](architecture.md#scale-out-by-fork). |
| `vxlet.dev/idle-after: 10m` | the pod template of a Deployment | Pods that nobody used for that long sleep, and a connection to their Service wakes them. See [scale-to-zero.md](scale-to-zero.md). |
| `vxlet.dev/warmup` | the pod template | A shell command that runs in the first replica before its memory is captured. It has 120 s. The pod is not Ready yet while it runs, for up to 30 s, so have it call the application at `127.0.0.1` and not through its Service. |
| `vxlet.dev/on-fork` | the pod template | A command that runs in each fork once it has its own identity. It has 10 s, and the fork has failed if it does. It can run twice, so it has to stand that. |
| `vxlet.dev/prime` | the pod template | A shell command that runs in each fork before users reach it, such as one request to the application at `127.0.0.1`: a fork is slow the first time that it touches its memory. It has 30 s. When it fails or takes longer the pod is Ready all the same, and an event says why. It can run twice, so it has to stand that. It does not run in a replica that started from its image. On a pod that does not scale by fork it is not run, with the event `PrimeIgnored`. See [architecture.md](architecture.md#priming). |
| `vxlet.dev/prime-when` | the pod template | `before-ready`, the default: the pod is Ready when the prime command has ended. `after-ready`: it is Ready at once, and primed behind that. Another value is taken for the default, with the event `UnknownPrimeWhen`. |
| `vxlet.dev/fork-of` | a pod | Start as a copy of the running pod named here. `kubectl vxlet fork` sets it. |
| `vxlet.dev/move-to` | a pod | Move to this worker. `kubectl vxlet move` sets it, and vxlet removes it when the move has ended. |
| `vxlet.dev/forked-from` | a pod with `fork-of` | Set by vxlet once the copy runs: the pod whose memory it started from. |

## Left out without notice

vxlet aims to refuse or to warn of what it does not do. For these fields it does neither yet:

- `supplementalGroupsPolicy`;
- `overhead`, `resources.claims`, and requests other than `cpu`, `memory` and `ephemeral-storage`;
- `recursiveReadOnly`;
- a CPU limit above the largest worker, which is lowered.

Do not rely on a seccomp or AppArmor profile inside a vxlet pod.
