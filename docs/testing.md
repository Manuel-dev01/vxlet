# Tests

vxlet is tested at four levels: without a cluster, against a real Kubernetes API server with a fake virtax, on a real Linux kernel, and on a real cluster. This page says what each suite proves, what it does not, and how to run it. How speed and memory are measured is in [figures.md](figures.md).

| Suite | Kubernetes | virtax | Needs |
|---|---|---|---|
| [Unit tests](#unit-tests) | fake API | fake | Go |
| [Crashes](#crashes) | real API server and etcd | fake | Go, two binaries |
| [Service rules on a real kernel](#service-rules-on-a-real-kernel) | none | none | Linux, root, nftables |
| [End to end](#end-to-end) | real | real | a cluster with vxlet |
| [virtual-kubelet's suite](#virtual-kubelets-suite-for-providers) | real | real | a cluster with vxlet |
| [Kubernetes' conformance tests](#kubernetes-conformance-tests) | real | real | a cluster with vxlet, `e2e.test` |

## On GitHub, and on a server of your own

Two workflows run the tests.

- [test.yml](../.github/workflows/test.yml), on each push and pull request: `make lint`, the unit tests of both Go modules, and the [crash suite](#crashes) with a real API server and a fake virtax.
- [real.yml](../.github/workflows/real.yml), on each push to `main`, once a week and by hand: it installs virtax 0.1.22 on GitHub's runner itself, starts k3s and vxlet, and runs `forkscale.sh`, `parity.sh`, `containers.sh` and `restart.sh`, then `net.sh`, `relay.sh` and `guestbook.sh` while there is time. The run's summary has a table of the suites, and its artifact `logs` has the logs of vxlet, virtax and the pods, without keys. On 27 December 2026 all seven passed there, 74 cases with 1 skipped, on a runner with 2 processors and 8 GB of memory, in 28 minutes with the installation.

[hack/ci-real.sh](../hack/ci-real.sh) does all that `real.yml` does, and is made to work on any empty Ubuntu server with KVM, a kernel of 6.17 or later, 8 GB of memory and 40 GB of free disk:

```sh
hack/ci-real.sh                              # everything
hack/ci-real.sh --no-tests                   # until the first pod has run, to try vxlet by hand
hack/ci-real.sh --suites "parity restart"    # some of the scripts
```

Take a server that you can throw away: virtax has no uninstaller. The script checks virtax's files against the release's `SHA256SUMS`, and with `GH_TOKEN` set also that virtax's own workflow built them. It builds the images of the agent and the relay from the tree and serves them from a registry on the server's loopback, `127.0.0.1:5000`, so nothing is published. When a step fails, the last lines name it with its reason; run it again and it goes on with what is there.

**What it does not prove:** speed. A runner is a small virtual machine, so its machines are virtual ones inside another. Moves need a second worker, and requests from outside need another computer: neither is tried.

## Unit tests

```sh
make test     # go test ./... in both Go modules
make lint     # gofmt, go vet and staticcheck, for Linux
```

They run on Linux and on Windows. The tests of the agent that need Linux are left out on Windows.

The controller, provider, fork scaler and CSI driver run against [a fake virtax](../virtax-go/testing/fakecontrol). It keeps machines, disks, points and secret stores in memory and answers over gRPC as virtax does. It can be told to fail calls, to lose answers and to be slow. Some tests lose the answer to a call that makes something, and still expect one machine for each pod.

The CSI project's own suite, csi-sanity, is a part of them ([sanity_test.go](../internal/csi/sanity_test.go)). 40 of its 103 cases run and pass. The others are for a node part or for features that the driver does not have and does not declare.

**What they do not prove:** that the fake behaves like virtax. That is what the last three suites are for.

## Crashes

```sh
KUBEBUILDER_ASSETS=/path/to/bin go test ./test/chaos -v
```

The directory has to hold `etcd` and `kube-apiserver`, as Kubernetes' controller-tools project publishes them for its `envtest`. Without the variable the suite is skipped.

It starts a real API server, the real `vxlet up` as a process of its own, and the real agent for each machine, beside the fake virtax ([test/chaos](../test/chaos)). A small part of the test plays the ReplicaSet controller and the scheduler. Then it breaks something, lets a new controller take over, and checks that everything comes to rest within a minute.

| Test | What it breaks |
|---|---|
| `TestCrashes` | The controller kills itself at each of the 14 [crash points](architecture.md#when-something-crashes), one after the other. In some cases the pod is deleted or the Deployment scaled down while it is away. |
| `TestCrashesAreAll` | Nothing: it fails when a crash point has no case. |
| `TestRandomKills` | The controller is killed ten times at random moments while pods come and go. The log prints a seed. With `VXLET_CHAOS_SEED` the test does the same steps again, though a fault that depends on timing may not show each time. |
| `TestAgentRestarts` | The agent is killed inside its machine. |
| `TestControlPlaneAway` | virtax does not answer for a while. |
| `TestEventsAreLost` | virtax's event stream breaks. |
| `TestTakeover` | The leader of two vxlets is killed while it makes pods, three times or as often as `VXLET_CHAOS_TAKEOVERS` says. No pod may ever have had two machines. It prints how long each takeover took. |
| `TestLeaderIsCutOff` | The leader does not reach the Kubernetes API any more. It has to end before the other one begins. |
| `TestLeaseIsTaken` | Somebody else is in the Lease. The leader has to end. |
| `TestRights` | Nothing: vxlet has only the rights of [rbac.yaml](../deploy/rbac.yaml), and goes through pods, forks, a move, volumes, public ports and sleep. The API server's audit log has to have no refusal, and a use of each right. |
| `TestRightsScript` | Nothing: it runs [rbac-up.sh](../deploy/rbac-up.sh). Needs `bash` and `jq`. |
| `TestOrphansAreRemoved` | Things are left over from pods that no longer exist. |

**What is checked afterwards** ([invariants.go](../test/chaos/invariants.go)):

1. Each ReplicaSet has as many ready pods as it asks for.
2. Each pod has exactly one machine, and its status names it. A deleted pod has none.
3. Each pod has exactly one root disk.
4. Each ReplicaSet has at most one valid ready-point, and none is stuck in its capture.
5. Each fork has its own identity.
6. Every agent has the newest Service table.
7. No secret store of a deleted pod is left, unless a point still needs it.

`TestInvariantsAreChecked` breaks each of these rules on purpose and expects the check to notice.

**What it does not prove:** anything about a real virtax. Random kills do not happen during moves, copies of single pods or volume work; those are covered at the fixed crash points only. A restart of Kubernetes itself is not tested.

## Service rules on a real kernel

```sh
sudo unshare -n python3 test/netns/service_table.py "$(command -v nft)" agent/nft/testdata
sudo unshare -n python3 test/netns/entry.py
sudo test/netns/agent.sh DIR
```

The first loads the rules that the agent generates into a network namespace and makes real connections through them. It checks that connections spread over the endpoints, that a pod reaches itself through its own Service, that a Service without endpoints refuses, that `sessionAffinity` holds, and that updates end in the same rules as a fresh start. While clients connect without pause it changes the endpoints 150 times, and no connection may fail. The same connections without the rules have to fail.

The second is about connections from outside the cluster, which come in through one pod. They spread over three endpoints; the entry sees the client's address, and the others see the entry's; without endpoints they are refused; and while 4500 connections were made during 86 changes of the table, none failed.

The third runs the agent's own tests that need a kernel: closing inherited sockets, the rule against the old address, mounts, and the start of the pod's command, an ephemeral container and a main one with a terminal that somebody attaches to. `DIR` holds the agent, its test program and `nft`; the [script's first lines](../test/netns/agent.sh) say how to make them.

**What it does not prove:** that the kernel inside a virtax machine behaves the same as the host's.

## End to end

```sh
export KUBECONFIG=~/.kube/config-vxlet-dev
make e2e                       # not hpa.sh, idle.sh, deadworker.sh and leader.sh
test/e2e/net.sh                # one script
ONLY="logs exec" test/e2e/parity.sh
```

These need a cluster where vxlet runs, with `kubectl`, `jq` and `curl`, and `vx`, virtax's command line. Each script works in a namespace of its own and prints `ok`, `FAIL` or `skip` for each case. At the end it asks virtax whether anything of the namespace is left. Logs go to `results/e2e/<run>/`.

| Script | What it proves |
|---|---|
| [parity.sh](../test/e2e/parity.sh) | A pod behaves as on another node: logs, `exec`, copying files, port-forward, variables, files, volumes, restarts, probes, grace, Jobs, StatefulSets, and that what vxlet refuses is refused with a reason. |
| [restart.sh](../test/e2e/restart.sh) | A container that fails its liveness probe or its `postStart` hook, or ends, is started again in its machine: the same address and boot, a volume in memory with its files, an empty `/tmp`, none of the old processes, the right count, exit code and `logs --previous`. |
| [net.sh](../test/e2e/net.sh) | ClusterIP Services, DNS, headless Services, node ports at the node's address, readiness, a request as the pod's first command, the API server from a pod, and few failures while a replica is replaced. |
| [relay.sh](../test/e2e/relay.sh) | The kubelet API through the relay, `kubectl top`, and that a caller without rights gets nothing. |
| [guestbook.sh](../test/e2e/guestbook.sh) | The Kubernetes project's guestbook works from its unchanged manifest. |
| [forkscale.sh](../test/e2e/forkscale.sh) | New replicas have the first one's memory and their own names and addresses. Without the annotation, or when a pod may not be forked, they do not. A rollout gets a point of its own. |
| [prime.sh](../test/e2e/prime.sh) | Each fork runs its `vxlet.dev/prime` command before it is Ready, or behind that. One that fails or takes over 30 s does not keep it from being Ready. Forks repeat the random values of an application, and do not when it is told to seed anew. |
| [hpa.sh](../test/e2e/hpa.sh) | Load makes the autoscaler ask for more, and the new replicas are forks. |
| [idle.sh](../test/e2e/idle.sh) | Pods that nobody uses sleep and give memory back, are not restarted, and wake for a connection, `exec` and `logs`. It prints the time to the first answer. Skipped when the relay cannot wake pods. |
| [debug.sh](../test/e2e/debug.sh) | Sysctls: safe ones hold in every container, after the machine was started again and in a fork; an unsafe one fails the pod. Ephemeral containers: they start in a running machine, with `exec`, logs, a volume and the processes of the others, run once, and leave no disk. `kubectl attach`, `debug -i` and `run -i`, with a terminal as well. |
| [containers.sh](../test/e2e/containers.sh) | Pods with several containers: init containers in their order, the sidecar of a Job, restarts and probes of one container alone, `exec`, logs and usage of each, and grace for all. Also parts of volumes and security contexts. |
| [storage.sh](../test/e2e/storage.sh) | Data outlives its pod, a disk in use can be snapshotted and cloned, and Postgres comes up from a snapshot. Needs the [CSI parts](../deploy/csi/README.md). |
| [move.sh](../test/e2e/move.sh) | A pod moves to another worker under load and keeps its IP, its boot and its restart count, and no request fails. Skipped with one worker. |
| [deadworker.sh](../test/e2e/deadworker.sh) | One of two servers is frozen, or loses its power. Its pods are not ready, a Deployment gets its replicas on the other one, a volume is never written by two machines, and all is as it should be once the server is back. Needs commands that stop and start it. |
| [leader.sh](../test/e2e/leader.sh) | Of two vxlets with `--leader-elect` the leader is killed while it makes pods, and then stopped. The other one goes on, and each pod has one machine. |
| [expose.sh](../test/e2e/expose.sh) | Services from outside the cluster: a node port answers, spreads over three pods and goes on when its entry is deleted (it counts the requests that fail), the status of a load balancer, source ranges, waking, and that the public ports go with the Service. The requests have to come from outside: see `OUTSIDE` and `ADDRESS` in the script. |
| [controls.sh](../test/e2e/controls.sh) | The checks notice what they are there for: see [below](#tests-that-have-to-fail). |

**Where it stands.** On 27 December 2026 all of them passed on [two servers with 16 processors](../deploy/two-workers/README.md) with virtax 0.1.22 and commit `1a70fd6`. `move.sh`, `leader.sh` and `deadworker.sh` ran with a worker on each server and two vxlets with `--leader-elect` and only the rights of [rbac.yaml](../deploy/rbac.yaml). The others ran with one worker and one vxlet, and an ingress node on the second server for `expose.sh`.

- One case was skipped: `private_image` needs a registry with a password.
- `containers.sh` failed once, in the case for init containers: the script read a log one second after the container had started, and it was still empty. In 72 pods made for it, half of them beside five other scripts, the log was there each time. The scripts now wait for the text, and it passed again.
- `deadworker.sh` ran with a real power cut, of the server on which the leading vxlet ran. It failed at first, as Kubernetes itself was on that server: virtax had moved its machine there. The script now looks for that before it begins. An earlier build failed because the new leader did not count the restart of a pod: that is mended, and [a test](../internal/provider/dead_test.go) for it runs without a cluster.
- `move.sh` failed when it ran beside ten others, as virtax gives a move up when the link between the servers is too slow for what the pod writes. It passed alone.

## virtual-kubelet's suite for providers

```sh
go test ./test/vk-e2e -v -count=1 -timeout 40m -json -args --kubeconfig "$KUBECONFIG" > run.jsonl
go run ./test/report run.jsonl
```

This is the suite that the virtual-kubelet project gives to those who write a provider ([test/vk-e2e](../test/vk-e2e/e2e_test.go)). It was written for a provider that runs nothing, and names images that do not exist. An admission policy in the test's namespace replaces them with nginx. No test is skipped. The report lists each failure, with its explanation from the file given with `-why`, and marks those that have none.

**Where it stands.** On 27 December 2026, 7 of its 9 tests passed with commit `e076d41` and virtax 0.1.22. It was the same 7 with v0.1.3, and 6 with one build before that.

- `TestGetStatsSummary` and `TestGetMetricsResource` ask for the provider's figures through a pod with the node's name, since they expect the provider to run in one. vxlet runs on the host, so these two cannot pass. `relay.sh` asks the node for the same figures.
- `TestPodLifecycleGracefulDelete` passes at times. The start script of the nginx image can ignore the signal that asks it to stop, and then the pod is only gone after its grace. The same happens under plain podman.

## Kubernetes' conformance tests

```sh
E2E_TEST=~/e2e.test test/e2e/conformance-all.sh    # all 462
E2E_TEST=~/e2e.test test/e2e/conformance.sh        # 160 of them, on a small server
```

These are the tests that Kubernetes marks `[Conformance]`, from its own test program for v1.37.4. [conformance-all.sh](../test/e2e/conformance-all.sh) runs each of them once. [conformance.sh](../test/e2e/conformance.sh) runs those about pods, containers, probes, Services, DNS, ConfigMaps, Secrets and the volumes made of them, and leaves out the serial and slow ones and those that need what vxlet refuses.

vxlet is not certified and does not claim to be: for that, all of them have to pass.

**Where it stands.** On 27 December 2026, 444 of the 462 passed with commit `1a70fd6`, virtax 0.1.22 and k3s v1.37.4 on a server with 16 processors and 32 GB. They ran twice that day, with the same 18 failures:

| Area | Passed |
|---|---|
| api-machinery | 100 of 100 |
| apps | 56 of 60 |
| architecture | 0 of 1 |
| auth | 23 of 27 |
| cli | 17 of 17 |
| instrumentation | 4 of 4 |
| network | 44 of 47 |
| node | 99 of 104 |
| scheduling | 10 of 11 |
| storage | 91 of 91 |

These are the 18 that fail:

| Tests | How many | Why |
|---|---|---|
| Two about host ports, and the StatefulSet that is evicted | 3 | They ask for a `hostPort`, which vxlet refuses |
| Pods: node-pod communication, `http` and `udp` | 2 | They ask from a pod on the host's network, which vxlet refuses |
| Two tests of a Job's pod failure policy, and `KubeletManagedEtcHosts` | 3 | They mount a path of the host. A pod here has no host to share |
| Projected `PodCertificate` | 4 | vxlet does not make certificates for pods |
| In-place resize of a pod | 3 | They read the limit from cgroup files in the container, and there are none: the limit is that of the machine |
| A container with `privileged: false` | 1 | It is to have no right to make a network device. Each pod has a kernel of its own here, and its containers all of the rights in it unless they are dropped |
| At least two untainted nodes, and the DaemonSet that is rolled back | 2 | vxlet is one node, whatever the number of servers |

- With commit `e076d41`, the day's build before, it was 439. Four failed because a pod did not reach a node port at the node's address: `1a70fd6` mended that. The fifth asks for the rest of a list that the API server has dropped, which is up to k3s; it failed that time and passed this time.
- Of the 160 chosen tests 127 passed with v0.1.1, and 159 with v0.1.3 on a small server with virtax 0.1.21.

## Tests that have to fail

A check that cannot fail proves nothing. So the important ones have a counterpart in which it must:

| Check | Counterpart |
|---|---|
| a fork has the first replica's memory | the same check on replicas that started from the image |
| replicas scale by fork | the same Deployment without the annotation |
| the crash suite's rules hold | each rule broken on purpose |
| the Service rules carry connections | the same connections without them |
| the kubelet API answers | a caller without rights |
| a pod is Ready when its probe passes | a probe for a page that is not there; a machine whose agent was taken away |
| nothing of a test is left on virtax | a disk that is left on purpose |
| what belongs to no pod is removed | a disk of a pod that never was |
| `exec` and logs go through vxlet | the same while vxlet is stopped; the pod runs on, and is not restarted |

The last four are in [controls.sh](../test/e2e/controls.sh). All its cases passed on the real cluster on 27 December 2026.
