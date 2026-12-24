#!/usr/bin/env bash
# Volumes and snapshots through the CSI driver (deploy/csi/README.md first).
#   KUBECONFIG=~/.kube/config-vxlet-dev test/e2e/storage.sh
cd "$(dirname "$0")/../.."
source test/e2e/lib.sh
POSTGRES=${POSTGRES:-docker.io/library/postgres:17-alpine}
CLASS=${CLASS:-vxlet}

# claim NAME [SOURCE]: SOURCE is YAML for dataSource.
claim() {
  k apply -f - >/dev/null <<YAML
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: $1}
spec:
  storageClassName: $CLASS
  accessModes: [ReadWriteOnce]
  resources: {requests: {storage: ${SIZE:-1Gi}}}
${2:+  dataSource: $2}
YAML
}

# user NAME CLAIM: a pod with the claim at /data.
user() {
  k apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata: {name: $1}
spec:
  terminationGracePeriodSeconds: 1
  containers:
  - {name: main, image: $BUSYBOX, command: [sleep, infinity], volumeMounts: [{name: data, mountPath: /data}]}
  volumes: [{name: data, persistentVolumeClaim: {claimName: $2}}]
YAML
  ready "$1"
}

# snapshot NAME CLAIM: waits until it can be used.
snapshot() {
  k apply -f - >/dev/null <<YAML
apiVersion: snapshot.storage.k8s.io/v1
kind: VolumeSnapshot
metadata: {name: $1}
spec: {volumeSnapshotClassName: $CLASS, source: {persistentVolumeClaimName: $2}}
YAML
  k wait --for=jsonpath='{.status.readyToUse}'=true "volumesnapshot/$1" --timeout=60s >/dev/null || fail "the snapshot is not ready: $(k get volumesnapshot "$1" -o jsonpath='{.status}')"
}

case_kept() {
  claim data
  user first data
  k exec first -- sh -c "echo $RUN >/data/file && sync"
  k delete pod first >/dev/null
  user second data
  same "$RUN" "$(k exec second -- cat /data/file)" "the file in the next pod"
}

# A second pod with the claim waits, since the disk is one machine's.
case_one_at_a_time() {
  k apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata: {name: third}
spec:
  terminationGracePeriodSeconds: 1
  containers:
  - {name: main, image: $BUSYBOX, command: [sleep, infinity], volumeMounts: [{name: data, mountPath: /data}]}
  volumes: [{name: data, persistentVolumeClaim: {claimName: data}}]
YAML
  sleep 8
  [ "$(of third '{.status.phase}')" != Running ] || fail "two pods have the disk at once"
  k delete pod second >/dev/null
  ready third
}

# The pod goes on writing while its disk is copied, and the copy has all that was synced before.
case_snapshot_live() {
  k exec third -- sh -c '(i=0; while :; do i=$((i+1)); echo $i >>/data/log; done) >/dev/null 2>&1 & echo before >/data/mark && sync'
  snapshot live data
  k exec third -- sh -c 'echo after >/data/mark && sync'
  claim restored '{apiGroup: snapshot.storage.k8s.io, kind: VolumeSnapshot, name: live}'
  user reader restored
  same before "$(k exec reader -- cat /data/mark)" "the mark in the copy"
  same "$RUN" "$(k exec reader -- cat /data/file)" "the file in the copy"
  same True "$(of third '{.status.conditions[?(@.type=="Ready")].status}')" "whether the pod that writes is ready"
}

case_clone() {
  claim twin '{kind: PersistentVolumeClaim, name: restored}'
  user cloned twin
  same before "$(k exec cloned -- cat /data/mark)" "the mark in the clone"
}

# postgres NAME [SOURCE]
postgres() {
  k apply -f - >/dev/null <<YAML
apiVersion: apps/v1
kind: StatefulSet
metadata: {name: $1}
spec:
  serviceName: $1
  replicas: 1
  selector: {matchLabels: {app: $1}}
  template:
    metadata: {labels: {app: $1}}
    spec:
      containers:
      - name: main
        image: $POSTGRES
        env: [{name: POSTGRES_PASSWORD, value: test}, {name: PGDATA, value: /data/pg}]
        readinessProbe: {exec: {command: [pg_isready, -U, postgres, -h, 127.0.0.1]}, periodSeconds: 1}
        volumeMounts: [{name: data, mountPath: /data}]
        resources: {requests: {cpu: 100m}, limits: {cpu: '2', memory: 1Gi}}
  volumeClaimTemplates:
  - metadata: {name: data}
    spec:
      storageClassName: $CLASS
      accessModes: [ReadWriteOnce]
      resources: {requests: {storage: 2Gi}}
${2:+      dataSource: $2}
YAML
  k rollout status "statefulset/$1" --timeout=240s >/dev/null || fail "$1 is not ready: $(k get pods -o wide)"
}
sql() { k exec "$1-0" -- psql -U postgres -tAc "$2"; }

case_postgres() {
  postgres db
  sql db "create table t as select generate_series(1, 100000) as n" >/dev/null
  snapshot rows data-db-0
  sql db "drop table t" >/dev/null
  postgres back '{apiGroup: snapshot.storage.k8s.io, kind: VolumeSnapshot, name: rows}'
  same 100000 "$(sql back 'select count(*) from t')" "the rows in the database from the snapshot"
}

case_removed() {
  k delete pods --all >/dev/null
  k delete statefulsets --all >/dev/null
  k delete volumesnapshots --all --timeout=60s >/dev/null
  k delete pvc --all --timeout=60s >/dev/null || fail "the claims do not go"
  eventually 60 sh -c '! kubectl get pv -o json | jq -e --arg ns "$NS" ".items | any(.spec.claimRef.namespace == \$ns)" >/dev/null'
}

suite kept one_at_a_time snapshot_live clone postgres removed
