# Guestbook

`guestbook-all-in-one.yaml` is the manifest of the Kubernetes project, not changed by a byte: [kubernetes/examples](https://github.com/kubernetes/examples/blob/612e91cf97b1274983503f61e6202cb9e9fd6d17/web/guestbook/all-in-one/guestbook-all-in-one.yaml), commit `612e91cf97b1`, Apache-2.0. A PHP front end in three replicas writes to a Redis leader and reads from two followers, all through Services and cluster DNS.

```bash
kubectl create namespace guestbook
kubectl -n guestbook apply -f demo/guestbook/guestbook-all-in-one.yaml
kubectl -n guestbook rollout status deployment/frontend
kubectl -n guestbook port-forward service/frontend 8080:80   # then open http://localhost:8080
```

[scene.sh](scene.sh) does this in the default namespace, with a few looks around. The first time takes a minute or two longer, for the images.

The front end's Service is a NodePort. vxlet takes a [public port](../../docs/architecture.md#services-from-outside) of virtax for it, when virtax's configuration gives that number out, so the guestbook is then open to everybody who reaches the server. `kubectl get service frontend` shows the number. This was tested against a fake virtax only; `port-forward` works in any case. `test/e2e/guestbook.sh` writes an entry, deletes every front end, and reads the entry from the new ones.
