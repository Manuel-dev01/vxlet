# An app sleeps, and a request wakes it

```sh
kubectl apply -f demo/sleep/deploy.yaml -f demo/scale/client.yaml
kubectl rollout status deployment/nap && kubectl wait --for=condition=Ready pod/client
demo/sleep/scene.sh
```

The scene needs `bin/` on the `PATH`. It asks the app, waits until its pod sleeps, and asks again. The second answer has the same start time and the same token as the first: both are only in memory, so the app was woken and not started anew. [How it works](../../docs/scale-to-zero.md).
