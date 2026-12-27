#!/usr/bin/env bash
# A worker dies and comes back. Needs a cluster of two servers (deploy/two-workers/README.md), and stops one of them: it
# takes down whatever else runs there. k3s, vxlet and virtax's control node have to be on the other one.
#
#   LOST=worker-1 \
#   STOP='ssh worker-1 sudo systemctl stop virtax-worker.service' \
#   START='ssh worker-1 sudo systemctl start virtax-worker.service' \
#   KUBECONFIG=~/.kube/config-vxlet-two test/e2e/deadworker.sh
#
# STOP and START can be any commands, such as those that freeze and resume the whole server. With them, or the ones above,
# the machines are as they were once the worker is back. RESTARTED=1 says that STOP ends them, as when the server is
# switched off, so that their containers have been started again.
# With the storage class CLASS, vxlet by default, it also tries a pod with a volume.
# DEAD_AFTER is how long virtax waits until it calls a worker dead, in seconds.
cd "$(dirname "$0")/../.."
source test/e2e/lib.sh
LOST=${LOST:-worker-1}
DEAD_AFTER=${DEAD_AFTER:-30}
CLASS=${CLASS:-vxlet}
STAYS=40 # for so long the pods stay on a dead worker, in seconds
export LOST

# Without an API server nothing can be told, and nothing is made elsewhere. virtax may have moved k3s here.
kubernetes=$(vx machine list --on "$LOST" --json | jq -r '.machines[] | select(.name // "" | startswith("k3s-")) | .id')
if [ -n "$kubernetes" ]; then
  echo "Kubernetes itself runs on $LOST. Move it to another worker first: vx machine move $kubernetes --wait" >&2
  exit 2
fi

# machines [--on WORKER]: the pods of the test that have a machine, on a worker or anywhere.
machines() { vx machine list "$@" --json | jq -r --arg ns "$NS" '.machines[] | select(.labels["vxlet.dev/namespace"] == $ns) | .labels["vxlet.dev/pod"]' | sort; }
on() { machines --on "$1"; }

# readiness POD
readiness() { of "$1" '{.status.conditions[?(@.type=="Ready")].status}'; }

# serving APP: how many of its pods are Ready and are to stay.
serving() {
  k get pods -l "app=$1" -o json | jq '[.items[] | select(.metadata.deletionTimestamp == null) |
    select(any(.status.conditions[]?; .type == "Ready" and .status == "True"))] | length'
}
serves() { [ "$(serving "$1")" = "$2" ]; }
unready() { local pod; for pod in "$@"; do [ "$(readiness "$pod")" = False ] || return 1; done; }
health() { vx node list --json | jq -r --arg name "$LOST" '.members[] | select(.name == $name) | .health'; }
is_health() { [ "$(health)" = "$1" ]; }
none_ready() { ! k get pod "$1" >/dev/null 2>&1 || [ "$(readiness "$1")" != True ]; }
renewed() { [ -n "$(of "$1" '{.metadata.uid}' 2>/dev/null)" ] && [ "$(of "$1" '{.metadata.uid}')" != "$2" ]; }
# to_lost POD: has it run on the worker that is to be lost.
to_lost() { on "$LOST" | grep -qx "$1" || kubectl vxlet move -n "$NS" "pod/$1" --to "$LOST" --timeout 120s >/dev/null; }
none_of() { local pod; for pod in "$@"; do gone "pod/$pod" || return 1; done; }

# A pod may ask for room on the disk.
case_storage() {
  k apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata: {name: storage}
spec:
  terminationGracePeriodSeconds: 1
  containers:
  - {name: main, image: $BUSYBOX, command: [sleep, infinity], resources: {requests: {ephemeral-storage: 1Gi}}}
YAML
  ready storage
  kubectl get node "$NODE" -o jsonpath='{.status.allocatable.ephemeral-storage} allocatable, DiskPressure {.status.conditions[?(@.type=="DiskPressure")].status}{"\n"}'
  k delete pod storage --wait=false >/dev/null
}

case_spread() {
  k apply -f - >/dev/null <<YAML
apiVersion: apps/v1
kind: Deployment
metadata: {name: web}
spec:
  replicas: 4
  selector: {matchLabels: {app: web}}
  template:
    metadata: {labels: {app: web}}
    spec:
      terminationGracePeriodSeconds: 1
      tolerations: [{key: node.kubernetes.io/unreachable, operator: Exists, effect: NoExecute, tolerationSeconds: $STAYS}]
      containers: [{name: main, image: $NGINX, ports: [{containerPort: 80}]}]
---
apiVersion: v1
kind: Service
metadata: {name: web}
spec: {selector: {app: web}, ports: [{port: 80}]}
YAML
  rolled web
  same 2 "$(on "$LOST" | grep -c '^web-')" "the number of the 4 replicas on $LOST"
}

case_dead() {
  local lost kept began ip failed pod all volume="" uid=""
  k get deployment web >/dev/null 2>&1 || fail "there is no Deployment: the case spread makes it"
  k apply -f - >/dev/null <<YAML
apiVersion: apps/v1
kind: StatefulSet
metadata: {name: db}
spec:
  serviceName: db
  replicas: 1
  selector: {matchLabels: {app: db}}
  template:
    metadata: {labels: {app: db}}
    spec:
      terminationGracePeriodSeconds: 1
      tolerations: [{key: node.kubernetes.io/unreachable, operator: Exists, effect: NoExecute, tolerationSeconds: $STAYS}]
      containers: [{name: main, image: $BUSYBOX, command: [sleep, infinity]}]
YAML
  eventually 60 k get pod db-0 >/dev/null 2>&1
  ready db-0
  sleeper client
  ready client
  to_lost db-0
  sleeper doomed
  ready doomed
  to_lost doomed
  if kubectl get storageclass "$CLASS" >/dev/null 2>&1; then
    volume=vol-0
    k apply -f - >/dev/null <<YAML
apiVersion: apps/v1
kind: StatefulSet
metadata: {name: vol}
spec:
  serviceName: vol
  replicas: 1
  selector: {matchLabels: {app: vol}}
  template:
    metadata: {labels: {app: vol}}
    spec:
      terminationGracePeriodSeconds: 1
      containers:
      - name: main
        image: $BUSYBOX
        command: [sh, -c, 'echo started >>/data/starts; sync; while :; do date +%s >>/data/ticks; sleep 0.2; done']
        volumeMounts: [{name: data, mountPath: /data}]
  volumeClaimTemplates:
  - metadata: {name: data}
    spec: {storageClassName: $CLASS, accessModes: [ReadWriteOnce], resources: {requests: {storage: 1Gi}}}
YAML
    eventually 60 k get pod vol-0 >/dev/null 2>&1
    ready vol-0
    eventually 20 k exec vol-0 -- grep -q . /data/ticks # so it has written what it does not want to lose
    to_lost vol-0
    uid=$(of vol-0 '{.metadata.uid}')
  else
    echo "there is no storage class $CLASS, so no volume is tried"
  fi
  if on "$LOST" | grep -qx client; then
    kubectl vxlet move -n "$NS" pod/client --to "$(vx node list --json | jq -r --arg lost "$LOST" '[.members[] | select(.kind == "worker" and .name != $lost) | .name][0]')" --timeout 120s >/dev/null
  fi
  lost=$(on "$LOST" | grep '^web-') || fail "no replica is on $LOST"
  kept=$(k get pods -l app=web -o name | sed 's|pod/||' | grep -vxF "$lost") || fail "all replicas are on $LOST"
  ip=$(k get service web -o jsonpath='{.spec.clusterIP}')

  # Whatever happens from here on, the worker is started again.
  trap 'bash -c "$START" >&2' EXIT
  began=$SECONDS
  bash -c "$STOP" >&2 || fail "the command of STOP failed"
  # shellcheck disable=SC2086
  eventually $((DEAD_AFTER + 30)) unready $lost db-0 doomed $volume
  echo "not ready after $((SECONDS - began)) s"
  same dead "$(health)" "the health of $LOST"
  for pod in $lost db-0; do
    eventually 15 has_event "Pod/$pod" WorkerDead || fail "$pod has no event WorkerDead"
  done
  for pod in $kept; do same True "$(readiness "$pod")" "whether $pod is ready, on the worker that lives"; done

  # Somebody deletes two of them. The one stays and says why, and the volume of the other goes to no second machine.
  k delete pod doomed --wait=false >/dev/null
  if [ -n "$volume" ]; then
    k delete pod vol-0 --force --grace-period=0 >/dev/null 2>&1
    eventually 60 renewed vol-0 "$uid"
  fi
  sleep 2 # until the new Service table is in every pod
  failed=$(k exec client -- sh -c "n=0; for i in \$(seq 100); do wget -T 2 -qO- http://$ip/ >/dev/null 2>&1 || n=\$((n+1)); done; echo \$n")
  same 0 "$failed" "the failed requests of 100 to the Service"

  eventually $((STAYS + 90)) serves web 4
  echo "four are ready again after $((SECONDS - began)) s"
  for pod in $lost; do
    [ -n "$(of "$pod" '{.metadata.deletionTimestamp}')" ] || fail "$pod is not on its way out"
    eventually 15 has_event "Pod/$pod" ReplacedOnDeadWorker || fail "$pod has no event ReplacedOnDeadWorker"
  done
  same False "$(readiness doomed)" "whether the deleted pod is ready"
  k get events --field-selector involvedObject.name=doomed,reason=WorkerDead -o json | jq -r '.items[].message' | has "cannot end" ||
    fail "the deleted pod does not say why it stays"
  if [ -n "$volume" ]; then none_ready vol-0 || fail "a second pod has the volume while the first may still write to it"; fi
  same "" "$(of db-0 '{.metadata.deletionTimestamp}')" "when the pod of the StatefulSet was deleted"
  all=$(on "$LOST")
  for pod in db-0 doomed $volume; do
    has -x "$pod" <<<"$all" || fail "the machine of $pod is not on $LOST any more"
  done

  trap - EXIT
  began=$SECONDS
  bash -c "$START" >&2 || fail "the command of START failed"
  eventually 180 is_health alive
  eventually 120 sh -c "[ \"\$(kubectl -n $NS get pod db-0 -o jsonpath='{.status.conditions[?(@.type==\"Ready\")].status}')\" = True ]"
  echo "db-0 is ready again after $((SECONDS - began)) s"
  same "${RESTARTED:-0}" "$(of db-0 '{.status.containerStatuses[0].restartCount}')" "the restarts of db-0"
  # shellcheck disable=SC2086
  eventually 120 none_of $lost doomed
  if [ -n "$volume" ]; then
    eventually 60 renewed vol-0 "$uid"
    ready vol-0
    # Once by the first pod, once by the second. A server that starts again may have started the first once more.
    [ "$(k exec vol-0 -- grep -c started /data/starts)" -ge 2 ] || fail "the volume has lost what the first pod wrote"
    k exec vol-0 -- sh -c 'sort -nc /data/ticks' || fail "two machines wrote to the volume"
  fi
  serves web 4 || fail "$(serving web) replicas are ready, and not 4"
  same 4 "$(machines | grep -c '^web-')" "the number of machines of the Deployment"
}

command -v vx >/dev/null || { echo "vx is not on the PATH" >&2; exit 2; }
command -v kubectl-vxlet >/dev/null || { echo "kubectl-vxlet is not on the PATH: make build, and put bin/ there" >&2; exit 2; }
[ -n "${STOP:-}" ] && [ -n "${START:-}" ] || { echo "STOP and START are the commands that stop and start the worker $LOST; see the head of this script" >&2; exit 2; }
export STOP START
[ "$(health)" = alive ] || { echo "there is no worker $LOST that is alive" >&2; exit 2; }
suite storage spread dead
