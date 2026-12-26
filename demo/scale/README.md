# A Deployment scales out by fork

```sh
kubectl apply -f demo/model-server/ -f demo/scale/client.yaml
kubectl rollout status deployment/model-server
kubectl vxlet points                       # wait until the ready-point is "pinned"
demo/scale/scale.sh model-server 10        # scales, and counts the Ready replicas with the time
demo/scale/who.sh                          # asks every replica for its name, its address and its marker
```

To compare with a cold start, leave the two annotations out. Ten cold replicas need about 14 GB of free memory; on a smaller server, scale to 2:

```sh
sed '/vxlet.dev\//d' demo/model-server/deploy.yaml | kubectl apply -f -
kubectl rollout status deployment/model-server
demo/scale/scale.sh model-server 10
```

[cold.cast](cold.cast) and [fork.cast](fork.cast) are recordings of both from 26 December 2026, on a server with 16 processors and 32 GB, with vxlet v0.1.3 and virtax 0.1.21. `asciinema play demo/scale/fork.cast` shows one. The picture in the main README is made of them.

`who.sh` needs `jq`. The marker is random and only in the memory of the model server. So all forks give the first replica's, and each has a name and an address of its own. It ends with an error when one has not.

A replica of the model server has a limit of 1400 MiB, and virtax starts a machine only where that much is free. Where it is not, the pod waits and `kubectl describe pod` shows the event `NoRoom`.
