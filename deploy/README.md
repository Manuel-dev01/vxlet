# From a fresh server to pods on virtax

For Ubuntu 26.04 or 24.04 with KVM and a kernel of 6.17 or later, as a user with passwordless `sudo`. Followed from top to bottom on an empty server on 26 December 2026, it took under three minutes until the node was Ready. Every script takes `--help` and is safe to run again. Steps 1 to 4 are done once.

**1. Tools and the repository**

```bash
sudo apt-get update && sudo apt-get install -y git jq curl openssl python3 podman
curl -fsSL https://go.dev/dl/go1.27.5.linux-amd64.tar.gz | sudo tar -C /usr/local -xz
K=https://dl.k8s.io/release/v1.37.4/bin/linux/amd64/kubectl
curl -fsSLO $K && echo "$(curl -fsSL $K.sha256)  kubectl" | sha256sum -c - && sudo install kubectl /usr/local/bin/ && rm kubectl
echo 'export PATH=/usr/local/go/bin:$PATH:$HOME/.local/bin' >> ~/.bashrc && . ~/.bashrc
git clone https://github.com/Manuel-dev01/vxlet ~/vxlet && cd ~/vxlet
deploy/preflight.sh                       # goes on only when nothing is missing
```

**2. The images of the relay and the agent.** `cluster.toml.example` names the published ones, `v0.1.4`: go on with step 3. Only with changes of your own to the agent or the relay do you need images of your own, and before virtax, because adding them later means stopping every machine. In a fork of this repository GitHub builds and pushes both:

```bash
TAG=v0.1.4                                # never reuse a tag; the workflow refuses to
gh workflow run images.yml -f tag=$TAG && sleep 5 && gh run watch
```

A new package is private. Make both public once on GitHub (Packages, Package settings), then check that each can be had signed out: `podman pull ghcr.io/manuel-dev01/vxlet-agent:$TAG`, and the same for `vxlet-kubelet-relay`. To only build them here: `make agent-image relay-image VERSION=$TAG`.

**3. virtax.** The installer works over SSH, here to the server itself.

```bash
[ -f ~/.ssh/id_ed25519 ] || ssh-keygen -t ed25519 -N "" -f ~/.ssh/id_ed25519
cat ~/.ssh/id_ed25519.pub >> ~/.ssh/authorized_keys
IP=$(ip -4 route get 1.1.1.1 | sed -n 's/.* src \([0-9.]*\).*/\1/p'); CARD=$(ip -4 route get 1.1.1.1 | sed -n 's/.* dev \([^ ]*\).*/\1/p')
ssh -o StrictHostKeyChecking=accept-new $USER@$IP sudo -n true
mkdir -p ~/virtax-one && cd ~/virtax-one
R=https://storage.googleapis.com/virtax-releases/releases/0.1.22
curl -fsSLO $R/virtax-install-linux-x86_64 && curl -fsSL $R/SHA256SUMS | grep ' virtax-install-linux-x86_64$' | sha256sum -c -
mv virtax-install-linux-x86_64 virtax-install && chmod +x virtax-install
sed "s/SSH_USER/$USER/; s/SERVER_IP/$IP/g; s/OUTSIDE_CARD/$CARD/" ~/vxlet/deploy/cluster.toml.example > cluster.toml
sed -i '/^# \[\[cluster.host_services\]\]/,/^# config/s/^# //; /^# \[\[cluster.guest_services\]\]/,/^# hooks/s/^# //' cluster.toml      # their images exist now
"${EDITOR:-nano}" cluster.toml            # the pool's size, if preflight.sh warned about the disk
./virtax-install up cluster.toml --dry-run && ./virtax-install up cluster.toml
```

Copy `~/virtax-one/.virtax-state` somewhere safe and private: it holds the cluster's keys, and every later `up` needs it.

**4. vx**

```bash
curl -fsSL https://storage.googleapis.com/virtax-releases/install-vx.sh | VIRTAX_VERSION=0.1.22 sh
echo "export VIRTAX_API=$IP; export VIRTAX_API_KEY=\"\$(cat ~/virtax-one/.virtax-state/api-key)\"" >> ~/.bashrc && . ~/.bashrc
vx node list && vx host-service list
```

**5. The relay, then k3s**

```bash
cd ~/vxlet
deploy/relay-check.sh                     # a machine reaches the host's loopback, and not the host
deploy/k3s-up.sh                          # writes ~/.kube/config-vxlet-dev, mode 600
export KUBECONFIG=~/.kube/config-vxlet-dev
kubectl get --raw /readyz
```

On a server with 8 GB, add `--memory 2G` to `k3s-up.sh`. Waking a hibernated machine brings all of its memory back at once, used or not, and virtax starts a machine only when its whole memory is free right now. To get memory back after a wake, stop the machine and start it again with `vx machine stop` and `vx machine start`: k3s keeps its data on a disk.

The relay also brings vxlet the connections to pods that sleep (`docs/scale-to-zero.md`). That needs `wake_target` and `wake_ports` in its config (the comment in `cluster.toml.example` has the line), and an image that knows them. With an older image or config all else works, and pods with `vxlet.dev/idle-after` stay awake and have an event `CannotSleep` that says so.

**6. vxlet.** Try it in the terminal first: `make build && bin/vxlet up`. It logs `the node is up`, and Ctrl-C ends it. Then run it as a service:

```bash
sudo install -m 755 bin/vxlet /usr/local/bin/vxlet
sudo install -d -m 755 /etc/vxlet && sudo install -m 600 /dev/null /etc/vxlet/env
printf 'VIRTAX_API=%s\nVIRTAX_API_KEY=%s\nKUBECONFIG=%s\n' "$VIRTAX_API" "$VIRTAX_API_KEY" "$KUBECONFIG" | sudo tee /etc/vxlet/env >/dev/null
sed "s/SSH_USER/$USER/" deploy/vxlet.service | sudo tee /etc/systemd/system/vxlet.service >/dev/null
sudo systemctl daemon-reload && sudo systemctl enable --now vxlet
kubectl get nodes                         # virtax-amd64 is Ready
kubectl run nginx --image=nginx && kubectl get pod nginx -o wide -w
kubectl apply -f deploy/metrics-server.yaml   # kubectl top works some 30 s later
```

`journalctl -u vxlet -f` shows its log. For a new build: `make build`, install it again, `sudo systemctl restart vxlet`. The pods go on meanwhile.

vxlet makes one virtax disk of each image. It removes such a disk when no pod and no ready-point has needed the image for an hour. `--unused-images 24h` keeps them longer, and `0` keeps them for ever. After a restart of vxlet the hour begins anew.

Docker Hub allows only so many downloads an hour from one address without an account. Rented servers can share an outgoing address with others, who may have used them up: the installation then stops with `TOOMANYREQUESTS`. Wait an hour, or take a server with another address.

**Services of type NodePort and LoadBalancer** are reached from outside by virtax's public ports ([how](../docs/architecture.md#services-from-outside)). **They are then open to the internet**, unless the provider's firewall or `loadBalancerSourceRanges` says otherwise.

- The range `ports` in `cluster.toml` has to give out Kubernetes' node ports, 30000 to 32767, as in the example. Open them in the provider's firewall too. A range that also gives out 80 and 443 lets a LoadBalancer have these, but not on an address where a range for hosts uses them. A range without `only` gives out every port, 22 among them.
- `--public-range NAME` takes ports of that range alone, and `--public-range none` of none: no Service is reached from outside then.
- `--public-address ADDRESS` is for servers whose public address is not on their card, as in many clouds. It is what `status.loadBalancer` and the events say. virtax knows only the address on the card.
- The image of `vxlet-agent` has to be of this version too. With an older one a single pod gets all connections of a Service from outside.
- `kubectl describe service` has the events that say which port was opened, or why not. `vx port list --label vxlet.dev/role=public-port` lists the ports.
- On a cluster's only server, a public port does not answer from the server itself.
- In a cluster of several servers the ingress node is a server of its own, and its `[[ingress]]` block needs `edge`, with the name of the card that has the public address: `edge = ["eth0"]`. Without it the node is `alive` and holds the address, but no port answers.

**Fewer rights in Kubernetes.** The kubeconfig of `k3s-up.sh` is the admin's. [rbac.yaml](rbac.yaml) has the rights that vxlet needs, with what each is for, and this makes an account with them and a kubeconfig for it:

```bash
deploy/rbac-up.sh                         # writes ~/.kube/config-vxlet-dev-service, mode 600
sudo sed -i "s#^KUBECONFIG=.*#KUBECONFIG=$HOME/.kube/config-vxlet-dev-service#" /etc/vxlet/env
sudo systemctl restart vxlet
```

It can still read every Secret and ask for a token of every service account, as pods need both, so keep the file as safe as the admin's. Its token does not run out; `--renew` makes another and ends the old one. After an update of vxlet, run the script again before the restart: a new version can need more. The CSI sidecars have a kubeconfig of their own ([csi/README.md](csi/README.md)) and need other rights than these.

For PersistentVolumeClaims and snapshots, go on with [csi/README.md](csi/README.md).

To have a Deployment scale by fork, put the annotation `vxlet.dev/scale: fork` on its pod template (`spec.template.metadata.annotations`). The first replica starts from the image, and the others from its memory. `kubectl describe pod` says which pod a replica was forked from, and the ReplicaSet's events say why when its pods cannot be forked.

**7. The kubectl plugin,** on any computer with Go and a kubeconfig of the cluster:

```bash
mkdir -p ~/.local/bin && go build -o ~/.local/bin/kubectl-vxlet ./cmd/kubectl-vxlet
kubectl vxlet help                        # kubectl finds it when ~/.local/bin is on the PATH
```

`make build` makes it too, as `bin/kubectl-vxlet`, and gives it the version. It talks to the Kubernetes API with the rights of its user, and needs no virtax key. The kubeconfig of `k3s-up.sh` may do everything. A user with fewer rights needs these:

| Command | In the pod's namespace | In `vxlet-system` |
|---|---|---|
| `points`, `status` | | `get` the ConfigMap `vxlet-status` |
| `move` | `get` and `patch` pods, `list` events | `get` the ConfigMap `vxlet-status`; without it the move is still made, with a warning |
| `fork` | `get` and `create` pods; `list` services, replicationcontrollers, replicasets, statefulsets, daemonsets, jobs and poddisruptionbudgets | |

`fork` reads those lists to leave out of the new pod every label that one of them selects on. It makes no pod when one of the lists cannot be read.

`deploy/k3s-down.sh` removes the k3s port, machine and disks, and `--keep-data` leaves the data disk. `deploy/vxlet-down.sh` removes all that carries the cluster's label, the pods' machines, volumes and images too: stop vxlet before it. The API on port 7400 is plaintext with a bearer key: close it to the outside in the provider's firewall.

## A second vxlet

With `--leader-elect` on both, one vxlet runs the node and another stands by, and takes over some 15 to 25 seconds after the first one died. [What that does and does not cover](../docs/architecture.md#a-second-vxlet). On two real hosts it took over in each of 7 kills: from making ten pods, with the kill a second later, until all ten were ready it was 21 to 31 seconds.

**On two hosts**, as in [two-workers](two-workers/README.md), each vxlet has a relay of its own, since a relay has one target. In `cluster.toml`, before virtax is installed:

```toml
[[cluster.host_services]]
name = "vxlet-kubelet"
at = "10.64.255.250"
image = "ghcr.io/manuel-dev01/vxlet-kubelet-relay:TAG"
config = { target = "WORKER_0_AT:10250" }

[[cluster.host_services]]
name = "vxlet-kubelet-2"
at = "10.64.255.251"
image = "ghcr.io/manuel-dev01/vxlet-kubelet-relay:TAG"
config = { target = "WORKER_1_AT:10250" }
```

```bash
vxlet up --cluster two --leader-elect --wake-listen "" --listen WORKER_0_AT:10250 --kubelet-address 10.64.255.250   # on worker-0
vxlet up --cluster two --leader-elect --wake-listen "" --listen WORKER_1_AT:10250 --kubelet-address 10.64.255.251   # on worker-1
```

Both need `VIRTAX_API`, its key, and a kubeconfig that work from their host. **On one host** a second service with the same flags is enough.

`kubectl -n vxlet-system get lease` says who runs the node. One that stands by serves no metrics, so ask `systemctl is-active vxlet` on its host whether it is there. **The CSI sidecars have to run on both hosts**, or no volume is made while the other host has the lead: those beside the vxlet that stands by find no socket and wait. `snapshot-controller` does not use the socket, so run it on one host only, or on both with its own `--leader-election`.

## Metrics

`vxlet up` serves metrics for Prometheus at `http://127.0.0.1:9464/metrics`, next to the timeline of the pods' starts. `--debug-listen` puts both elsewhere, and takes only a loopback address, as neither asks for a key. So Prometheus runs on the same host: [prometheus/scrape.yml](prometheus/scrape.yml) is a configuration to start from, and [prometheus/rules.yml](prometheus/rules.yml) has alerts.

```bash
curl -s http://127.0.0.1:9464/metrics | grep ^vxlet_
```

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `vxlet_virtax_call_seconds` | histogram | `rpc`, `outcome` | How long calls of the virtax API took, with their retries. `rpc` is such as `Machine.Create`. `outcome` is `ok`, the code of virtax's error such as `no-room`, or `other` for a code that the client does not list. A stream counts once it ends, with the time that it was open: `Cluster.Events`, `Inside.Exec` and `Inside.Logs` can take hours, and are `cancelled` when their caller has had enough |
| `vxlet_pod_create_seconds` | histogram | `mode` | From when vxlet got a pod until it was ready for the first time. `mode` is `fork` for a pod that started from another's memory, and `cold` for one that started from its image, also after forks that failed. Pods that were made before this vxlet started are not in it |
| `vxlet_pods` | gauge | `phase` | The pods of this node in Kubernetes: `Pending`, `Running`, `Succeeded`, `Failed` or `Unknown` |
| `vxlet_forkscale_points` | gauge | `state` | The ready-points of ReplicaSets, looked at every 5 s: `capturing`, `ready`, `pinned` (every worker has all of it) or `invalid` (to be removed). While virtax does not answer it stays as it was |
| `vxlet_forkscale_capture_seconds` | histogram | | From asking for a ready-point until pods could be forked from it. Captures that failed, or that another vxlet asked for, are not in it |
| `vxlet_forkscale_forks_total` | counter | `outcome` | Tries to start a pod from a ready-point: `ok`, `failed`, `no-point` (it was gone or broken) or `unavailable` (no room, no leader, or the pod was deleted meanwhile). Forks by `kubectl vxlet fork` are not in it |
| `vxlet_forkscale_prime_seconds` | histogram | `outcome` | Of forks with a `vxlet.dev/prime` command: from when a fork could be primed, which is once its probes pass, until that was over, with the wait for its turn. `outcome` is `ok`, `failed`, `late` (over 30 s) or `skipped` (no turn within 30 s). The fork is Ready after each of them. With `before-ready` this time is a part of `vxlet_pod_create_seconds` too |
| `vxlet_agent_call_errors_total` | counter | `rpc` | Calls of the agent in a pod's machine that failed, such as `Status` or `ApplyServices`. Some are usual: a machine that starts is asked before its agent is there. Those that vxlet cancelled are not in it |
| `vxlet_service_table_version` | gauge | | The version of the newest table of Services. It is the time that the table was made, in milliseconds since 1970 |
| `vxlet_service_table_push_seconds` | histogram | | How long it took to give one pod that table |
| `vxlet_gc_removed_total` | counter | `kind` | What was removed because it belonged to nothing any more: `pod` (all that was left of a pod that Kubernetes no longer has), `store` (of a Secret or ConfigMap that is gone), `point` (a ready-point of no more use), `port` (a public port that no Service asks for, or not any more) or `image` (the disk of an image that nothing has needed for an hour, or for as long as `--unused-images` says). What goes with a pod that is deleted in the usual way is not in it |
| `vxlet_leader` | gauge | | 1 while this vxlet runs the node. With `--leader-elect`, one that stands by serves no metrics at all, so of two hosts one answers |
| `vxlet_leader_renewed_timestamp_seconds` | gauge | | When this vxlet renewed its Lease last, in seconds since 1970. It ends itself when that is 10 s ago. Only with `--leader-elect` |
| `vxlet_build_info` | gauge | `version` | Always 1, with the version of vxlet that runs |

No label has the name of a pod, an object or an image, or the text of an error. The kubelet API is another listener and does not have these metrics; the CPU and memory of the pods are there, for metrics-server.
