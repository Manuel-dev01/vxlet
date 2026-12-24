#!/usr/bin/env bash
# Scale to zero (docs/scale-to-zero.md): pods that nobody uses sleep, and their Service wakes them. It measures the
# time to the first answer after sleep, and the memory that the worker gets back.
#   KUBECONFIG=~/.kube/config-vxlet-dev test/e2e/idle.sh
cd "$(dirname "$0")/../.."
source test/e2e/lib.sh
AFTER=${AFTER:-30}      # seconds without use until the pods sleep
BALLAST=${BALLAST:-200} # MiB that each pod holds, so that there is something to get back
ROUNDS=${ROUNDS:-5}

web() { k get pods -l app=web --field-selector status.phase=Running -o name | cut -d/ -f2; }

# with TYPE: how many of web's pods have this condition as True.
with() { k get pods -l app=web -o json | jq --arg type "$1" '[.items[] | select(.metadata.deletionTimestamp == null) | select(any(.status.conditions[]?; .type == $type and .status == "True"))] | length'; }

all_are() { [ "$(with "$1")" = 2 ]; }
none_is() { [ "$(with "$1")" = 0 ]; }

machines() { vx machine list --label "vxlet.dev/namespace=$NS" --json; }

# phases PHASE: how many machines of web are in this phase.
phases() { machines | jq --arg phase "$1" '[.machines[] | select((.labels["vxlet.dev/pod"] // "") | startswith("web-")) | select(.phase == $phase)] | length'; }

all_off() { [ "$(phases hibernated)" = 2 ]; }

# in_use: the memory of the processes that machines run in, in MiB. What virtax says of a worker is of its whole host,
# with all else that runs there, so this needs a cluster on this host.
in_use() { pgrep -x virtax-vmm | while read -r pid; do sudo -n cat "/proc/$pid/smaps_rollup" 2>/dev/null; done | awk '/^Pss:/ {kb += $2} END {printf "%d", kb / 1024}'; }
here() { [ "$(in_use)" -gt 0 ]; }

freed() { [ $(($1 - $(in_use))) -ge "$2" ]; }

# asleep: waits until web sleeps. That it cannot because the relay is an old one is no failure of this test.
asleep() {
  local end=$((SECONDS + AFTER * 3 + 90)) pod
  until all_are vxlet.dev/Hibernated; do
    for pod in $(web); do
      if has_event "Pod/$pod" CannotSleep; then
        skip "the pods cannot sleep: $(k get events --field-selector "involvedObject.name=$pod,reason=CannotSleep" -o 'jsonpath={.items[0].message}')"
      fi
    done
    [ $SECONDS -lt $end ] || fail "the pods do not sleep after $((AFTER * 3 + 90)) s: $(k get pods -l app=web -o wide)"
    sleep 1
  done
  if command -v vx >/dev/null; then eventually 60 all_off; fi
}

# ask: one request from the visitor to the Service, and the milliseconds that it took. It fails without a good answer.
ask() {
  local said
  said=$(k exec visitor -- curl -sS -m 60 -o /dev/null -w '%{http_code} %{time_total}' http://web/) || fail "no answer: $said"
  same 200 "${said% *}" "the answer"
  awk '{printf "%d", $1 * 1000}' <<<"${said#* }"
}

restarts() { k get pods -l app=web -o json | jq '[.items[].status.containerStatuses[]?.restartCount] | add'; }
uids() { k get pods -l app=web -o json | jq -r '[.items[].metadata.uid] | sort | join(" ")'; }

# The probes come every two seconds, so this also shows that they alone keep nobody awake.
case_sleeps() {
  k apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Service
metadata: {name: web}
spec: {selector: {app: web}, ports: [{port: 80, targetPort: 8080}]}
---
apiVersion: apps/v1
kind: Deployment
metadata: {name: web}
spec:
  replicas: 2
  selector: {matchLabels: {app: web}}
  template:
    metadata: {labels: {app: web}, annotations: {vxlet.dev/idle-after: ${AFTER}s}}
    spec:
      automountServiceAccountToken: false
      enableServiceLinks: false
      terminationGracePeriodSeconds: 1
      containers:
      - name: main
        image: $BUSYBOX
        resources: {limits: {cpu: '1', memory: $((BALLAST + 128))Mi}}
        command:
        - sh
        - -c
        - |
          head -c $((BALLAST * 1048576)) /dev/urandom >/ballast/bytes
          mkdir -p /tmp/www/cgi-bin && hostname >/tmp/www/index.html
          printf '%s\n' '#!/bin/sh' 'sleep $((AFTER * 2 + 20))' 'printf "Content-Type: text/plain\r\n\r\n"; echo done' >/tmp/www/cgi-bin/slow
          chmod +x /tmp/www/cgi-bin/slow
          cat /proc/sys/kernel/random/uuid >/dev/shm/mark
          echo started
          exec httpd -f -p 8080 -h /tmp/www
        startupProbe: {httpGet: {path: /, port: 8080}, periodSeconds: 1, failureThreshold: 60} # it makes its ballast first
        readinessProbe: {httpGet: {path: /, port: 8080}, periodSeconds: 2}
        livenessProbe: {httpGet: {path: /, port: 8080}, periodSeconds: 2, failureThreshold: 2}
        volumeMounts: [{name: ballast, mountPath: /ballast}]
      volumes: [{name: ballast, emptyDir: {medium: Memory}}]
---
apiVersion: v1
kind: Pod
metadata: {name: visitor}
spec:
  terminationGracePeriodSeconds: 1
  containers:
  - name: main
    image: $CURL
    command: [sleep, infinity]
YAML
  rolled web
  ready visitor
  ask >/dev/null
  uids >"$WORK/uids"
  for pod in $(web); do k exec "$pod" -- cat /dev/shm/mark; done | sort >"$WORK/marks"
  local before=
  if here; then before=$(in_use); fi
  asleep
  same 0 "$(with Ready)" "how many sleeping pods are ready"
  same 0 "$(restarts)" "how often containers were restarted"
  if [ -n "$before" ]; then
    # Half is enough for a pass: other machines of the cluster use more or less memory meanwhile.
    eventually 60 freed "$before" "$BALLAST"
    result "measured memory: all machines use $before MiB with 2 pods awake, and $(in_use) MiB with both asleep"
  fi
}

# They stay as they are: no probe, no eviction and no ReplicaSet does anything about them.
case_stays() {
  all_are vxlet.dev/Hibernated || skip "they do not sleep"
  sleep 60
  all_are vxlet.dev/Hibernated || fail "somebody woke them: $(k get pods -l app=web)"
  same "$(cat "$WORK/uids")" "$(uids)" "the pods after a minute of sleep"
  same 0 "$(restarts)" "how often containers were restarted"
  kubectl get --raw "/api/v1/nodes/$NODE/proxy/stats/summary" >/dev/null || fail "the node has no figures while pods sleep"
}

case_wakes() {
  all_are vxlet.dev/Hibernated || skip "they do not sleep"
  local n warm=() first=() pod
  for n in $(seq "$ROUNDS"); do
    asleep
    first+=("$(ask)")
    eventually 60 all_are Ready
    none_is vxlet.dev/Hibernated || fail "a pod is ready and asleep at once"
    # After this the table leads to the pods again, and an answer takes as long as ever.
    sleep 3
    warm+=("$(ask)")
  done
  result "measured first answer after sleep: ${first[*]} ms; when awake: ${warm[*]} ms"
  for pod in $(web); do k exec "$pod" -- cat /dev/shm/mark; done | sort | cmp -s - "$WORK/marks" || fail "the pods do not have the memory they had"
  same "$(cat "$WORK/uids")" "$(uids)" "the pods after $ROUNDS times asleep"
  same 0 "$(restarts)" "how often containers were restarted"
}

# Many at once: each is answered, none is refused.
case_crowd() {
  all_are Ready || skip "the pods are not awake"
  asleep
  local codes
  codes=$(k exec visitor -- sh -c 'for n in $(seq 30); do curl -sS -m 60 -o /dev/null -w "%{http_code}\n" http://web/ & done; wait')
  same 30 "$(grep -c '^200$' <<<"$codes")" "how many of 30 visitors were served"
  eventually 60 all_are Ready
}

# A page that takes longer to come than the pods may be unused: its connection keeps them awake until it is there,
# and only then does the time begin that they have to be unused for.
case_open() {
  all_are Ready || skip "the pods are not awake"
  k exec visitor -- curl -sS -m $((AFTER * 3 + 30)) http://web/cgi-bin/slow >"$WORK/open" &
  local held=$!
  sleep $((AFTER * 2 + 10))
  none_is vxlet.dev/Hibernated || fail "they sleep with a connection open"
  wait $held || fail "the connection was cut: $(cat "$WORK/open")"
  same done "$(cat "$WORK/open")" "the slow page"
  sleep $((AFTER * 2 / 3))
  all_are Ready || fail "they went to sleep right after the connection ended"
}

case_kubectl() {
  all_are Ready || skip "the pods are not awake"
  local pod
  asleep
  pod=$(web | head -n 1)
  same yes "$(k exec "$pod" -- echo yes)" "what exec in a sleeping pod says"
  asleep
  k logs "$pod" | has '^started$' || fail "a sleeping pod has no logs"
  eventually 60 all_are Ready # it wakes the others too
}

case_rollout() {
  all_are Ready || skip "the pods are not awake"
  asleep
  k set env deployment/web ROUND=2 >/dev/null
  rolled web
  eventually 60 all_are Ready
  ask >/dev/null
}

# Nobody has to be woken to be deleted.
case_delete() {
  all_are Ready || skip "the pods are not awake"
  asleep
  k delete deployment web --cascade=foreground --timeout=90s >/dev/null || fail "it does not go: $(k get pods)"
  same "" "$(web)" "the pods that are left"
}

suite sleeps stays wakes crowd open kubectl rollout delete
