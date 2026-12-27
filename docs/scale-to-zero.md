# Scale to zero

A Deployment whose pod template has the annotation `vxlet.dev/idle-after: "10m"` costs no worker memory while nobody uses it. When none of its pods was used for that long, vxlet hibernates their machines. The first connection to a Service of theirs wakes one, is held meanwhile, and is then served. The pods stay in Kubernetes: Running, `Ready=False`, `vxlet.dev/Hibernated=True`.

## The activator

A hibernated machine is not woken by packets, so something awake has to take the first connection. The plan (architecture, 17.2) had a gateway machine for that. This design needs none, because the kubelet relay is already there: a virtax host service, which every machine reaches at its address on every port, and which forwards to the vxlet process.

- **The relay** listens on a range of ports more, and forwards those to a second port of vxlet. In front of the bytes it puts one line of the PROXY protocol (version 1), which has the client's address and the port it came to. The two settings are `wake_ports` and `wake_target` in the host service's config. An old config has neither, and then the relay does what it did before.
- **A port for each (Service, port)** is written on the Service, as `vxlet.dev/wake-ports: "80=20017"`. Pods keep a Service table for a while, also over a restart of vxlet, so the number must not change.
- **The Service table** gives a port the relay's address when it has no ready endpoint and one of its pods sleeps. That is worked out from the Service, its EndpointSlices and the pods' conditions alone. When a pod is ready again, the port has its own endpoint again. The agent needs no change: to it the relay is an endpoint like others.
- **vxlet** takes the connection, wakes one pod for all that wait, waits until it is ready, and joins the connection to the pod's port through `Inside.Tunnel`. The other replicas are woken once the first is ready. When there is no room for the machine, it is tried again while the connection waits, for 30 s; then the connection is closed. The wake goes on, and the next try of the client finds the pod awake.

Before pods go to sleep, one of them opens a connection to the first port of the range (with the agent's Probe). If vxlet does not see it, the relay is old, or its config is. Then the pods stay awake and an event says why.

A machine of another network could reach these ports too. So vxlet takes connections only from machines of the cluster's own network.

## When a pod is idle

A ReplicaSet sleeps as a whole, when for the whole window each of its pods was ready with all its containers, accepted no connection and had none open, used less than 2% of a core, and had no exec, port-forward or `logs` in progress. vxlet looks at them five times in a window, and at least once a minute. A window under 10 s is refused: the pods stay awake, and an event says so.

The kubelet's probes connect too. The agent makes them from inside the pod, one connection each, so vxlet counts those that got through and takes them off. A look that a probe falls into is done again. What cannot be told apart counts as use: a probe that is redirected, and an exec probe that connects over TCP, keep a pod awake.

A client that keeps a connection open would hang if the pod slept. So a pod with an open connection from outside stays awake, and the window begins anew when the connection ends.

Not put to sleep are also: a machine that is being captured or moved, a ReplicaSet whose pods are not all there and ready, and pods that no Service could wake. That is so when they have no Service with a cluster IP, or one with a port that is not TCP or with `publishNotReadyAddresses`.

## Going to sleep, and what is left after a crash

1. The pods become `Ready=False` and `Hibernated=True` while their machines still run. The table then leads to vxlet, which can still serve.
2. A few seconds later vxlet looks once more. If anything came in meanwhile, all is taken back.
3. The machines are hibernated. Probes have ended by then, and nothing restarts the pod.

Nothing that matters is only in memory. A controller that starts anew finds a machine that runs, and makes its pod ready again; or one that is hibernated, and leaves it asleep; or one on its way to either, and waits. A connection that was held is lost with the process, and the client's next one wakes the pod.

Deleting a sleeping pod wakes nothing. `kubectl exec`, `logs` and `port-forward` wake it first. While a pod sleeps its metrics are no processor time and next to no memory, so an autoscaler sees no error. Taking the annotation off a sleeping pod wakes it.

## What does not wake a pod

- A headless Service, or a connection to the pod's own address: DNS and clients lead straight to the machine.
- UDP.
- Clients inside the cluster that are not pods of vxlet's node. kube-proxy on another node, and an ingress controller that uses EndpointSlices itself, see a Service without endpoints.

A connection from outside the cluster, to a node port or a load balancer, does wake a pod, with two conditions: another pod is awake to take it in, in the same namespace or in `kube-system`, and the Service does not have `externalTrafficPolicy: Local` ([architecture.md](architecture.md#services-from-outside)). Between two servers with 16 processors and virtax 0.1.22 the first answer came after 0.66 to 0.84 s, in five rounds with a machine that was off each time. While it was awake it answered in 0.003 s.

The app sees the connections that woke it, and only those, come from inside its machine and not from the client's address. They go through vxlet until they end, so a restart of vxlet cuts them. Session affinity begins with the first connection after that.
