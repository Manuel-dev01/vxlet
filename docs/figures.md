# Figures: how they are measured

This page says what each figure means, how it is taken, and what it does not show. The commands to run are in [bench/README.md](../bench/README.md), and the results are in [bench/results](../bench/results).

**What has been measured so far:** vxlet on [a server with 16 processors](#measured-vxlet-on-a-server-with-16-processors) and on [a small one with 4](#measured-vxlet-on-one-small-server), [moves between two workers](../bench/README.md#load), and [virtax alone](#measured-virtax-alone), without Kubernetes and vxlet. Nothing has been measured on a physical server.

## Rules for every figure

- **The number of runs** is always given, and all runs count in it.
- **Below 100 samples** a figure is the median and the slowest. From 100 samples on it is p50, p90 and p99. Percentiles are interpolated linearly between samples.
- **Outliers.** A sample of more than three times the median is left out, and the median is taken again without it. It still counts in the number of runs and can still be the slowest. A note under the table names each one.
- **A run that fails is not dropped quietly.** The bench stops with an error, or the table says how many runs did not finish.
- **Hardware and versions** are written beside the samples: processor, memory, kernel, virtax's build and settings, Kubernetes, the vxlet commit (with `-dirty` when there were changes), the image and the pod's resources.
- **Raw samples are kept.** `go run ./bench figures <directory>` makes the tables from them again.

These are the rules of [virtax's own performance page](https://docs.virtax.dev/internals/performance), so that the two can be compared. They are in [figures.go](../bench/figures/figures.go), and in [figures.ts](../bench/s2/figures.ts) for the harness without Kubernetes. The same [test vectors](../bench/figures/testdata/vectors.json) check both.

## Scale-out: `bench scale`

*How long until all new replicas of a Deployment are Ready, and how much memory does each cost?*

Two Deployments are compared that differ only in the annotation `vxlet.dev/scale: fork`. Before each run one replica is ready, for a fork the point is on every worker, and nothing has happened for 10 seconds.

- **Time until all are ready** runs from just before the call that scales the Deployment until a watch has shown each new pod Ready. The bench uses its own clock, because Kubernetes' conditions have a resolution of one second.
- **Time of one pod** is the same for each new replica by itself. vxlet's own record of each start splits it into steps: until vxlet has the pod, until its disk is asked for, the disk's copy, the machine's creation, the fork's new identity, the Service table and probes, and the status. The steps add up to the whole.
- **Memory for each new replica** is the fall in the server's `MemAvailable`, divided by the number of new replicas. It is read 30 seconds after all are ready, and again after each has answered 20 requests, because a fork takes memory of its own as it works. What virtax itself reports as used is given beside it. In our runs that grew by the whole size of a machine that started from an image, and by nothing or by a part of its memory for a fork, so it does not measure what a fork takes.
- **First request.** After the first reading of the memory, each new replica answers 20 requests from inside its own machine, one after another, up to eight replicas at once. The first is given apart from the median of the rest, because a fork loads memory that it had not touched before.
- **How many were forked.** Pods that vxlet started from the image after all are counted, so a slow figure is not taken for a fork's.

After each run the bench asks every replica for a number that the first replica made up at random and has only in its memory. A fork must have the same number, and a cold start must not. Each must have its own hostname and address. A run that fails this check ends with an error. `bench markercheck` does the check alone. Against the cold Deployment it has to fail, which shows that it can.

**What it does not show**

- **Ready is not the same as fast.** A fork is Ready before it has touched most of its memory. Its first real request can be slow, as the results below show. That is why the bench times it.
- The first replica and its point are a fixed cost that is not in the figure for each new replica.
- The time before Kubernetes decides to scale is not in it. That is what `bench hpa` measures.
- The bench runs on the server that it measures and takes a little of it.

## Autoscaling: `bench hpa`

*How long from the first request until the autoscaler's replicas are ready?*

A steady load goes to a Deployment with a HorizontalPodAutoscaler for 50 % CPU and 1 to 30 replicas. Two times are given:

- **detect**: from the first request until the autoscaler asks for more replicas;
- **actuate**: from then until as many as it first asked for are ready.

Only the second can be changed by forking. The first is mostly waiting: metrics-server looks every 10 seconds here, and the autoscaler every 5. Both are set faster than Kubernetes' defaults. The bench looks every 200 ms.

## Moves: `bench move`

*How long does a pod stand still when it moves to another worker, and what do its clients see?*

It needs two workers and a pod behind a Service. The default is 100 moves, so that percentiles can be given. Meanwhile 200 requests a second go to the pod, from 2 seconds before each move until at least 2 seconds after it, every second one on a connection of its own.

- **Pause** is what virtax's old worker says for how long it held the machine still. When nobody heard that, the move counts without a pause, and the table says how many those were.
- **Whole move** is from the request until vxlet sees the machine on the new worker.
- **Failed requests** are of the whole time.
- After each move the pod must have the same UID, IP and restart count, and be Ready.

The pause is not what a client sees. For that, read the failed and slow requests.

## Snapshots: `bench snapshot`

*How long until a volume's snapshot can be used, and until a copy of the pod runs with it?*

The first time is from the creation of a VolumeSnapshot until it says that it is ready to use. The second is from the creation of a claim from it until a copy of the pod is Ready. A command that the user gives, such as a sum over a table, has to print the same in both pods. The work of Kubernetes' own CSI sidecars is in both times. The bench looks every 20 ms. The default is 5 runs.

## virtax alone: `bench primitives`

A disk copy, a cold boot, a capture, and a start from the point, for a small machine without a network. There is no Kubernetes and no vxlet in it. The table sets the times beside virtax's own published ones. So one can see how much of a difference is the server's.

## Measured: vxlet on a server with 16 processors

- **Run:** 26 December 2026, [samples and tables](../bench/results/boxd-1226-v0121), and [those of the scale-outs by fork](../bench/results/boxd-1226-points), from two machines of the same kind.
- **Hardware:** a [boxd](https://boxd.sh) machine with 16 virtual CPUs and 32 GB, itself a virtual machine, so each pod runs two levels deep. virtax 0.1.21 needs 2.27 s here for a cold boot that takes 0.69 s on [its makers' server](https://docs.virtax.dev/internals/performance), and 0.14 s instead of 0.09 s for a start from a point.
- **Software:** vxlet v0.1.3, virtax 0.1.21, k3s v1.37.4.
- **Application:** the [model server](../demo/model-server) with a limit of 2 CPUs and 1400 MiB. Its image was on the server already. Before the capture it calls Python's `gc.freeze()` (`vxlet.dev/warmup`), so that it writes to fewer shared pages.
- **Memory that virtax may give out:** 8 times the server's (`overcommit = 8`), since it counts a fork with its whole limit. The default is 2.

| Scale-out | Runs | All ready, median | Slowest | Memory for each new replica | After 20 requests |
|---|---|---|---|---|---|
| 1 to 2, cold | 5 | 20.53 s | 21.52 s | 1,422 MiB | 1,427 MiB |
| 1 to 2, by fork | 16 | 0.48 s | 0.97 s | 19 MiB | 41 MiB |
| 1 to 10, cold | 5 | 68.74 s | 69.06 s | 1,433 MiB | 1,434 MiB |
| 1 to 10, by fork | 16 | 2.33 s | 4.28 s | 33 MiB | 55 MiB |
| 1 to 16, cold | 5 | 115.83 s | 118.91 s | 1,422 MiB | 1,424 MiB |
| 1 to 50, by fork | 16 | 16.22 s | 23.99 s | 38 MiB | 58 MiB |

Fifty cold replicas need about 70 GB and were not tried. All 944 forks had their first replica's random number in memory, no cold replica had it, and each had a name and an address of its own.

### Ready-points differ

Each of the 16 runs by fork has a first replica and a ready-point of its own ([points.sh](../bench/points.sh)). How fast forks are depends on the point. They fall into two groups with a gap between them, so the median alone says too little. The groups are by the time from 1 to 50:

| Scale-out by fork | The 8 faster points | The 8 slower points |
|---|---|---|
| 1 to 2 | 0.46 to 0.58 s | 0.46 to 0.97 s |
| 1 to 10 | 1.69 to 2.18 s | 2.48 to 4.28 s |
| 1 to 50 | 11.18 to 13.34 s | 19.10 to 23.99 s |

A point stays fast or slow each time that it is used. **We do not know why.** With slow ones the server's processors were busy for about twice as long, for about a sixth more page faults. By hand we ruled out the number of runs before, the cold replicas before, the files that the first replica had cached, and how much of the point lies in large pages. The first requests do not differ: they take the same time with slow and fast points, to within 3 %. That speaks against our first guess, that the memory of slow points lies in a worse place on the host around this virtual server. Whether the moment of the capture decides it has not been tested. Our first five runs of each size [came from one point](../bench/results/boxd-1226-v0121), a fast one: 0.50 s, 1.78 s and 11.87 s. They are not used here.

| First request | Replicas | Median | Slowest | Later requests, median |
|---|---|---|---|---|
| 1 to 2, cold | 5 | 0.09 s | 0.15 s | 0.06 s |
| 1 to 2, by fork | 16 | 2.55 s | 2.81 s | 0.06 s |
| 1 to 10, cold | 45 | 0.22 s | 0.28 s | 0.09 s |
| 1 to 10, by fork | 144 | 13.99 s | 16.44 s | 0.07 s |
| 1 to 16, cold | 75 | 0.21 s | 0.35 s | 0.09 s |
| 1 to 50, by fork | 784 | 14.56 s | 16.57 s | 0.08 s |

The p90 and p99 of the first requests by fork are 15.42 and 16.36 s from 1 to 10, and 15.58 and 16.39 s from 1 to 50.

With the time of the first request added, one fork is about 7 times as fast as one cold start, and nine are about 4 times as fast as nine.

**On two servers** of this kind, joined as [two workers](../deploy/two-workers/README.md), one run by hand from 1 to 50 by fork took 12.72 s. vxlet had put the ready-point on both, and virtax spread the replicas over them. It is one run, and so not in the table.

### Why the first request is slow

It is the same for ten replicas and for fifty, because the bench sends the first requests to **eight replicas at a time**. The wait is for memory that a machine touches for the first time, and on this server such first touches go one after another, for all machines together. We tested that by hand on the same server, with the model server's machines:

| A machine reads 400 MiB of the memory that it shares with the first replica | Each took |
|---|---|
| one alone | 4.14 s |
| two at once | 6.2 s |
| four at once | 11.2 s |
| nine at once | 25.8 s |

Memory that is new, and not shared, was no better: writing the same amount took 5.41 s in one machine, and 21.6 s in each of eight at once. So the cost is not one of forking. A cold replica pays it too, while it starts: that is why nine cold replicas took 69 s here, and one took 21 s. The likely cause is the virtual machine around the server, whose host has to take part in each first touch. Only a physical server can show how much of it stays, and none has been measured.

| Autoscaler, 1 to at most 15 replicas, 50 requests a second | Runs | Detect, median | Actuate, median | Slowest | Whole, median |
|---|---|---|---|---|---|
| cold | 3 | 5.1 s | 64.3 s | 74.9 s | 69.2 s |
| by fork | 3 | 10.0 s | 0.7 s | 0.9 s | 10.7 s |

In every run the autoscaler first asked for four replicas. The three runs by fork used one ready-point. How soon it asks depends on when it and metrics-server look, and not on the way of starting: see [the bench](#autoscaling-bench-hpa).

| Other times | Runs | Median | Slowest |
|---|---|---|---|
| VolumeSnapshot until it can be used | 5 | 1.20 s | 2.36 s |
| Claim of the snapshot until a Postgres with it is ready | 5 | 20.58 s | 21.61 s |
| First answer of a Deployment that slept | 10 | 0.31 s | 0.42 s |

**What this does not show:** a physical server, or replicas that work for hours and share less and less memory.

## What priming does to it
Measured on 27 December 2026 with vxlet v0.1.4-dev6 and virtax 0.1.22 on two rented servers with 16 virtual CPUs and 32 GB each, themselves virtual machines. [An annotation](architecture.md#priming) has each fork answer one request of its own: before it is Ready, or behind that. The three ways ran in turn, four rounds each, and each round had a ready-point of its own. The figures are medians. The samples are in [bench/results](../bench/results), in the three folders that begin with `prime-1227`.

| | Not primed | `after-ready` | `before-ready` |
|---|---|---|---|
| One more replica is Ready | 0.65 s | 0.69 s | 4.44 s |
| Nine more are Ready | 1.45 s | 1.74 s | 16.48 s |
| First request to the new replica, one more | 2.66 s | **0.09 s** | 0.11 s |
| First request to each of nine, eight at a time | 6.80 s | **0.13 s** | 0.14 s |
| Later requests | 0.06 s | 0.06 s | 0.06 s |

The work does not go away: priming moves it to a time when no user waits. With `after-ready` a request that comes before the replica is primed is as slow as without. The requests here came 30 seconds after the last replica was Ready. `before-ready` says how long the priming takes, since at most two forks on each worker are primed at a time.

## Measured: vxlet on one small server

- **Run:** 25 December 2026, [samples and tables](../bench/results/small-1225-v0121).
- **Hardware:** a cloud server with 4 virtual CPUs and 8 GB, itself a virtual machine, so each pod runs two levels deep. virtax 0.1.21 needs 3.50 s here for a cold boot that takes 0.69 s on [its makers' server](https://docs.virtax.dev/internals/performance), and 0.40 s instead of 0.09 s for a start from a point.
- **Software:** vxlet v0.1.3 (commit `c891782`), virtax 0.1.21, k3s v1.37.4.
- **Application:** the [model server](../demo/model-server) with a limit of 2 CPUs and 1400 MiB. Its image was on the server already.

| Scale-out | Runs | All ready, median | Slowest | Memory for each new replica | After 20 requests |
|---|---|---|---|---|---|
| 1 to 2, cold | 5 | 34.01 s | 35.59 s | 1,391 MiB | 1,383 MiB |
| 1 to 2, by fork | 5 | 1.23 s | 1.64 s | 24 MiB | 41 MiB |
| 1 to 10, by fork | 5 | 6.28 s | 6.80 s | 37 MiB | 56 MiB |

The forks of each size came from one ready-point, and [points differ](#ready-points-differ). Ten cold replicas need about 14 GB and did not fit, so there is no comparison at ten. All 50 forks had the first replica's random number in memory, and each had a name and an address of its own.

**The first request to a fork is slow:**

| Scale-out | Replicas | First request, median | Slowest | Later requests, median |
|---|---|---|---|---|
| 1 to 2, cold | 5 | 0.11 s | 0.14 s | 0.10 s |
| 1 to 2, by fork | 5 | 2.09 s | 2.16 s | 0.10 s |
| 1 to 10, by fork | 45 | 9.36 s | 10.29 s | 0.50 s |

With ten, the requests went to eight replicas at a time ([what that does](#why-the-first-request-is-slow)). With the time of the first request added, the fork from 1 to 2 is about 10 times as fast as the cold start, and not 28 times. The wait is for memory that the fork has not touched before. In a try by hand with two forks (with virtax 0.1.18), a program first read all memory that the application had, and the first request then took 0.45 and 0.49 s, against 2.02 and 2.08 s in two others. Reading it took 9 s for each fork here, so vxlet does not do that.

| Other times | Runs | Median | Slowest |
|---|---|---|---|
| VolumeSnapshot until it can be used | 5 | 0.86 s | 2.88 s |
| Claim of the snapshot until a Postgres with it is ready | 5 | 27.93 s | 38.12 s |
| First answer of a Deployment that slept | 10 | 0.81 s | 0.91 s |

The snapshot of 2.88 s is not in its median, because it is more than three times the others' ([the rule](#rules-for-every-figure)).

**With virtax 0.1.18**, earlier the same day on the same server, the figures were close: 36.46 s cold, 1.25 s and 6.59 s by fork, 1.15 s for a snapshot, 0.91 s after sleep. [All of them](../bench/results/small-1225).

**What this does not show:** a physical server, more than ten replicas, or replicas that work for hours and share less and less memory.

## Measured: virtax alone

This asks whether forking is worth building on: is a start from a point faster and smaller than a start from the image, for an application that takes long to load? The harness is [bench/s2](../bench/s2). It uses virtax's own SDK, without Kubernetes and vxlet. So these are not vxlet's figures, and vxlet's will be higher: there is a scheduler, a status and an identity on top.

**The server is small**, and is a virtual machine itself, so each guest runs two levels deep. Ten cold replicas did not fit into it, so there is no comparison at ten.

- **Run:** 23 December 2026, [results](../bench/results/s2-s2-1223.md) and [raw samples](../bench/results/s2-s2-1223.jsonl).
- **Hardware:** a cloud server with 4 virtual CPUs and 8 GB, nested virtualization.
- **Application:** a [model server](../demo/model-server) that loads a text-embedding model when it starts, in a machine with 2 CPUs and 2 GiB.
- **Ready:** from just before the replica's disk copy until its `/ready` answers, asked every 20 ms.
- **Memory:** the fall in `MemAvailable` for each new replica, 30 seconds after the last is ready.

| New replicas at once | From the image, all ready | Fork, all ready | Ratio | Runs |
|---|---|---|---|---|
| 1 | 30.07 s | 0.656 s | 45.8× | 5 each |
| 3 | 58.10 s | 1.065 s | 54.5× | 3 each |
| 10 | did not fit | 3.676 s | none | 3, forks only |

Medians. The slowest are in the results.

| Memory for each new replica | From the image | Fork |
|---|---|---|
| when idle | 1,494 to 1,516 MiB | 19 to 24 MiB |
| after 20 requests | about the same | 33 to 38 MiB |

The ranges are over the group sizes in the first table. The replica that the forks come from and its point take memory of their own, which is not in the table; the results give it.

**The first real request after a fork is slow.** It took 1.88 s with one fork, 3.07 s with three and 9.88 s with ten, against 0.12 to 0.21 s in a replica that started from its image. Counted until the first real answer, forks were 11.9 times faster with one new replica and 13.9 times with three. That is still a gain, and a much smaller one than the table above suggests. The cause is not proved. The likely one is that a fork loads its memory page by page when it first touches it, which costs most on a nested host.

**Were they really forks?** All 44 forks had the first replica's random number in memory, and the same check failed on cold starts, as it should. In a separate check, no packet with the first replica's address came from a fork in 20 seconds.

**What this does not show:** anything about Kubernetes or vxlet, larger servers, more than ten replicas, or replicas that work for hours and share less and less memory.
