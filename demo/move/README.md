# A pod moves to another worker

The scene needs [two workers](../../deploy/two-workers/README.md), and `bin/` on the `PATH`.

```sh
kubectl apply -f demo/move/pod.yaml
demo/move/hit.sh      # in one terminal: requests to the Service, and how many failed
demo/move/listen.sh   # in another: one connection to the pod that stays open
demo/move/scene.sh    # in a third: moves the pod
```

[move.cast](move.cast) is a recording of it from 25 December 2026, with the build `c1e2254`. `asciinema play demo/move/move.cast` shows it. The pod stood still for 53 ms, none of some 400 requests failed, and the open connection went on.
