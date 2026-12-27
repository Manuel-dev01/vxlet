# Tests

`make test` needs no cluster: the provider runs against a fake virtax control plane ([virtax-go/testing/fakecontrol](../virtax-go/testing/fakecontrol)) and a fake Kubernetes API. What follows needs a cluster where vxlet runs, and `KUBECONFIG`. How each did on a real cluster is in [docs/testing.md](../docs/testing.md).

| What | How |
|---|---|
| End to end, from kubectl to the guest | `make e2e`, or one of the scripts in [e2e](e2e) |
| virtual-kubelet's own suite for providers | `go test ./test/vk-e2e -v -count=1 -timeout 40m -json -args --kubeconfig "$KUBECONFIG" > run.jsonl`, then `go run ./test/report run.jsonl` |
| The Services' rules in network namespaces, as root on Linux | [netns](netns) |

**The scripts in `e2e`.** Each works in a namespace of its own, prints a line for each test (`ok`, `FAIL` or `skip`, with the seconds or the reason), and ends by removing the namespace and asking virtax whether anything of it is left. Lines and logs go to `results/e2e/<run>/`. `ONLY="logs exec"` runs some of the tests of a script.

- `parity.sh`: logs, exec, copy, port-forward, variables, files, restarts, probes, grace, Jobs, StatefulSets.
- `net.sh`: Services, DNS, readiness, refusal without endpoints, a request as a pod's first command.
- `expose.sh`: node ports and load balancers, asked from outside. On a cluster's only server give `OUTSIDE="ssh user@host"`, since a server does not reach its own public ports.
- `relay.sh`: what the API server asks of the kubelet API, and `kubectl top`.
- `hpa.sh`: Kubernetes' autoscaler, from requests to replicas that start by fork, and back.
- `containers.sh`: init containers, sidecars and several containers in a pod.
- `debug.sh`: `kubectl debug`, `attach` and `run -i`, and the sysctls of a pod.
- `idle.sh`: pods that nobody uses sleep, and wake for a connection. It needs a relay with `wake_ports`.
- `guestbook.sh`: the Kubernetes project's guestbook, unchanged.
- `forkscale.sh`: replicas that share the first one's memory, and those that must not.
- `prime.sh`: a command in each fork before it is Ready, and random values that forks repeat unless they are told not to.
- `storage.sh`: claims, snapshots of a disk in use, clones, Postgres. It needs the CSI parts.
- `move.sh`: a pod moves between two workers.
- `leader.sh`: one of two vxlets is killed or stopped, and the other goes on.
- `controls.sh`: breaks one thing on purpose in each case, and the check that is meant to notice has to.
- `conformance.sh`: the part of Kubernetes' own conformance tests that is about pods, Services, DNS and volumes. It needs `e2e.test`, see the script.

**virtual-kubelet's suite.** Its pods have images named `foo`, `bar` and `baz`, since it was written for a provider that runs nothing. An admission policy in the test's namespace replaces them with nginx. No test is skipped. Two of them make a pod with several containers.
