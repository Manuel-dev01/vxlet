# Postgres on a vxlet volume

```bash
kubectl apply -f demo/postgres/postgres.yaml
kubectl rollout status statefulset/postgres
kubectl exec postgres-0 -- pgbench -U postgres -i -s 50 postgres   # five million rows
```

A snapshot of the volume while Postgres runs is what its disk holds at that moment, as after a power cut. Postgres recovers from its log when it starts on a copy. [bench/README.md](../../bench/README.md) times both and compares the rows.
