# Measuring scale-out

`bench scale` measures how long a Deployment takes from some replicas to more, and what memory each new replica costs. It runs on the server, with `VIRTAX_API`, `VIRTAX_API_KEY` and `KUBECONFIG` set. **Nothing has been measured with it yet.**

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

What a run does:

1. It waits until one replica is ready, for a fork also until the ready-point is on every worker, and then for 10 quiet seconds.
2. It scales, and takes the time from just before that call until its watch of the pods has shown each new replica Ready.
3. After 30 s it reads the server's `MemAvailable` and virtax's `memory_used`. It reads them again after each replica has answered 20 requests, since a fork shares less memory once it works.
4. It asks each new replica for its marker, a random number that only the server's memory holds. In a fork it must be that of the first replica, and in a cold start another. The host name and the address must be the replica's own. A run that fails this check ends with an error.
5. It asks vxlet how each new replica came to be ready, step by step (`/debug/timeline` on 127.0.0.1:9464). The steps of a replica add up to the time that the bench itself saw.
6. It scales back, and waits until the machines are gone.

The directory gets `samples.jsonl` with every sample, `events.jsonl` with those steps, `markers.jsonl`, and `meta.jsonl` with the hardware, the versions and the settings. The rules for medians, percentiles and outliers are in [figures/figures.go](figures/figures.go).

`go run ./bench markercheck --deploy model-fork` does step 4 alone, at any time. For `model-cold` it has to fail: that shows that the check can.
