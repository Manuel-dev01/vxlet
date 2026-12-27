# Measuring vxlet

Each scenario runs on the server, with `VIRTAX_API`, `VIRTAX_API_KEY` and `KUBECONFIG` set, and writes to a directory that `bench figures` prints tables of. All of them have been run on real clusters. [docs/figures.md](../docs/figures.md) has the published figures. The smaller comparison of a fork with a cold start is in [s2](s2).

## Scale-out

`bench scale` measures how long a Deployment takes from some replicas to more, and what memory each new replica costs.

**1. Two Deployments** of the model server that differ in the annotation alone. Changing it on one Deployment would start a rollout.

```bash
sed -e 's/model-server$/model-fork/' demo/model-server/deploy.yaml | kubectl apply -f -
sed -e 's/model-server$/model-cold/' -e '/annotations:/d' -e '/# -f, so that/d' -e '/vxlet.dev\//d' demo/model-server/deploy.yaml | kubectl apply -f -
```

**2. Measure.** Leave the cluster alone meanwhile: another pod's memory would count as well.

```bash
RUN=$(date +%m%d-%H%M)
for to in 10 50; do
  go run ./bench scale --deploy model-cold --to $to --runs 3 --out bench/results/$RUN
  go run ./bench scale --deploy model-fork --to $to --runs 3 --out bench/results/$RUN
done
go run ./bench figures bench/results/$RUN
```

**All these runs come from one ready-point, and points differ.** On a rented virtual machine some took twice as long as others, each time that they were used. [points.sh](points.sh) makes a new first replica, and so a new point, for each run. Use it for figures of forks:

```bash
bench/points.sh 8 bench/results/$RUN
```

What a run does:

1. It waits until one replica is ready, for a fork also until the ready-point is on every worker, and then for 10 quiet seconds.
2. It scales, and takes the time from just before that call until its watch of the pods has shown each new replica Ready.
3. After 30 s it reads the server's `MemAvailable` and virtax's `memory_used`. It reads them again after each replica has answered 20 requests, since a fork shares less memory once it works. The first of these requests gets a figure of its own, because it is slower in a fork.
4. It asks each new replica for its marker, a random number that only the server's memory holds. In a fork it must be that of the first replica, and in a cold start another. The host name and the address must be the replica's own. A run that fails this check ends with an error.
5. It asks vxlet how each new replica came to be ready, step by step (`/debug/timeline` on 127.0.0.1:9464). The steps of a replica add up to the time that the bench itself saw.
6. It scales back, and waits until the machines are gone.

The directory gets `samples.jsonl` with every sample, `events.jsonl` with those steps, `markers.jsonl`, and `meta.jsonl` with the hardware, the versions and the settings. The rules for medians, percentiles and outliers are in [figures/figures.go](figures/figures.go).

`go run ./bench markercheck --deploy model-fork` does step 4 alone, at any time. For `model-cold` it has to fail: that shows that the check can.

## Load

`bench move` and `bench hpa` send requests from inside the cluster. They build [loadgen](loadgen/main.go), copy it into a busybox pod, and remove the pod at the end. It sends at a steady rate, whatever becomes of the requests before, and every second request on a connection of its own.

**Moves** need two workers, and a Deployment with one replica behind a Service:

```bash
go run ./bench move --deploy model-cold --url http://model-cold/marker --runs 100 --out bench/results/$RUN
```

Each run asks for a move to another worker with the annotation `vxlet.dev/move-to`, while 200 requests a second go to the pod, from 2 s before until at least 2 s after. The pause is what the old worker says it held the machine still. When nobody heard that, the move counts but its pause does not, and the table says so. Failed requests are of the whole time. The end of the move is read from vxlet's status, which can be 5 s late, but carries the time at which it ended.

Measured on [two servers](../deploy/two-workers/README.md), themselves virtual machines. The pod was `nginx:1.29-alpine` with 1 processor and 256 MiB. The first row is from 27 December 2026 with virtax 0.1.22, and the second from the day before with virtax 0.1.21, both on servers with 16 processors and the pool in a bucket. The others are from 25 December, with virtax 0.1.18 on servers with 4 processors and the pool on a shared volume:

| Build | Moves | Pause, median | 90 % | 99 % | Slowest | Whole move, median | Failed requests | Slowest request | Same pod, address and restarts |
|---|---|---|---|---|---|---|---|---|---|
| `22b0cec` ([samples](results/moves-1227)) | 100 | 34 ms | 40 ms | 47 ms | 530 ms | 0.86 s | 0 of 144,061 | 2.0 s | 100 of 100 |
| `06a0b19` ([samples](results/moves-1226)) | 100 | 40 ms | 47 ms | 54 ms | 57 ms | 0.84 s | 0 of 143,522 | 1.0 s | 100 of 100 |
| `c1e2254` ([samples](results/moves-1225/k1)) | 100 | 64 ms | 104 ms | 332 ms | 334 ms | 1.11 s | 0 of 197,874 | 1.6 s | 100 of 100 |
| `26a9290` ([samples](results/moves-1225/h1)) | 100 | 57 ms | 106 ms | 318 ms | 1258 ms | 1.01 s | 56 of 192,303 | 1.5 s | 100 of 100 |

The first row was asked by the Service's address and the others by its name. By name, some moves on those servers of 27 December cost a [DNS lookup 5 seconds](../docs/architecture.md#moves), so that requests failed, although not at the pod: in 13 of 50 moves, and in 1 of 50 for a client with a shorter timeout in its `dnsConfig`. A run before this one ended at its 16th move, which virtax called off because the new worker did not take the last of the machine within a second. The pod went on where it was. The benchmark goes on after such a move since then, and this run had none.

The 56 failed in the first move of the older build. virtax switched that one over through a point, because the new worker was not ready in time, and vxlet took the pod for stopped. The newer builds do not. No move of their 200 went through a point, so that fix is tested only against the fake virtax.

This table is of all samples. `bench figures` leaves out those of more than three times the median, as virtax does for its own figures, and so gives 96 and 135 ms for the second row and 74 and 162 ms for the third.

**The autoscaler:**

```bash
go run ./bench hpa --deploy model-cold --url http://model-cold/embed --body '{"input":"What is a ready-point?"}' --rate 50 --runs 3 --out bench/results/$RUN
go run ./bench hpa --deploy model-fork --url http://model-fork/embed --body '{"input":"What is a ready-point?"}' --rate 50 --runs 3 --out bench/results/$RUN
```

It makes a HorizontalPodAutoscaler for 50 % CPU and 1 to 30 replicas. *Detect* is from the first request until the autoscaler asks for more, and *actuate* from then until as many as it first asked for are ready. A fork changes only the second. The first depends on how often metrics-server and the autoscaler look: every 10 s ([metrics-server.yaml](../deploy/metrics-server.yaml)) and every 5 s ([k3s-up.sh](../deploy/k3s-up.sh)) here.

## Volume snapshots

With [Postgres](../demo/postgres/README.md) and its rows there:

```bash
go run ./bench snapshot --pod postgres-0 --runs 5 --out bench/results/$RUN \
  --check "psql -U postgres -h 127.0.0.1 -Atc 'select count(*), sum(aid) from pgbench_accounts'"
```

It times a VolumeSnapshot until it can be used, and a claim of it until a copy of the pod is ready with that. The check has to write the same in both pods. Kubernetes' own sidecars are in both times. The bench looks every 20 ms.

## virtax itself

```bash
go run ./bench primitives --runs 5 --out bench/results/$RUN
```

This is without vxlet and Kubernetes: a disk copy, a cold boot, a capture and a start from the point, of a machine with 1 CPU, 2 GiB and no network. It needs a disk of the image `docker.io/library/alpine`, which vxlet has once a pod of it has run. The table puts the times beside those of [virtax's docs](https://docs.virtax.dev/internals/performance), so that this server can be compared with theirs.
