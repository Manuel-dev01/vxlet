#!/usr/bin/env bash
# Services reached from outside the machines, by virtax's public ports (internal/expose): a node port answers, spreads
# over the pods and goes on when its entry is deleted; the status of a load balancer; source ranges; pods that sleep;
# what is left when the Service goes. It needs a vxlet that has --public-range other than none, and a range that gives
# out the node ports.
#   KUBECONFIG=~/.kube/config-vxlet-dev test/e2e/expose.sh
#
# ADDRESS is where to ask: by default the address that virtax has for the port. Behind a cloud's translation of
# addresses, give the one that is reached from outside.
# OUTSIDE runs the requests elsewhere, such as OUTSIDE="ssh user@host". It is needed where this script runs on a
# cluster's only server, or on the ingress node: virtax takes in a public port only from outside.
cd "$(dirname "$0")/../.."
source test/e2e/lib.sh
OUTSIDE=${OUTSIDE:-}
ADDRESS=${ADDRESS:-}
ROUNDS=${ROUNDS:-60}
AFTER=${AFTER:-30} # seconds without use until pods sleep

need_vx() { command -v vx >/dev/null || skip "vx is not installed here"; }

# from_outside SCRIPT: runs it in a shell there.
from_outside() {
  if [ -z "$OUTSIDE" ]; then sh -c "$1"; else
    # shellcheck disable=SC2086 # it is a command with its words
    $OUTSIDE "$(printf 'sh -c %q' "$1")"
  fi
}

# held SERVICE: the public ports that virtax has for a Service, one JSON object in a line.
held() {
  vx port list --label "vxlet.dev/cluster=$CLUSTER" --label "vxlet.dev/namespace=$NS" --json |
    jq -c --arg ns "$NS" --arg name "$1" '.ports[] | select(.labels["vxlet.dev/namespace"] == $ns and .labels["vxlet.dev/service"] == $name)'
}
none_held() { [ -z "$(held "$1")" ]; }

node_port() { k get service "$1" -o 'jsonpath={.spec.ports[0].nodePort}'; }

# where SERVICE: address:port to ask for its node port.
where() {
  local at=$ADDRESS number
  number=$(node_port "$1")
  if [ -z "$at" ]; then
    need_vx >&2
    at=$(held "$1" | jq -r --argjson port "$number" 'select(.port == $port) | .address' | head -n 1)
  fi
  echo "${at:?virtax has no public port for the Service $1}:$number"
}

ask() { from_outside "curl -sS -m ${2:-5} http://$1/"; }
answers() { ask "$1" >/dev/null 2>&1; }
silent() { ! ask "$1" 2 >/dev/null 2>&1; }

# opened SERVICE: waits until its node port answers, and writes where.
opened() {
  local at
  eventually 60 sh -c "[ -n \"\$(kubectl -n $NS get events --field-selector involvedObject.kind=Service,involvedObject.name=$1,reason=PublicPortOpen -o name)\" ]" >&2 ||
    { echo "vxlet opened no public port for $1: $(k get events --field-selector "involvedObject.name=$1" -o 'jsonpath={.items[*].message}')" >&2; return 1; }
  at=$(where "$1") || return 1
  eventually 20 answers "$at" >&2 || { echo "nothing answers at $at from ${OUTSIDE:-this host}: see ADDRESS and OUTSIDE in this script, and the firewall" >&2; return 1; }
  echo "$at"
}

# servers NAME REPLICAS [ANNOTATIONS]: a Deployment that answers with the pod's name, and logs who asks.
servers() {
  k apply -f - >/dev/null <<YAML
apiVersion: apps/v1
kind: Deployment
metadata: {name: $1}
spec:
  replicas: $2
  selector: {matchLabels: {app: $1}}
  template:
    metadata: {labels: {app: $1}, annotations: {${3:-}}}
    spec:
      terminationGracePeriodSeconds: 2
      containers:
      - name: main
        image: $BUSYBOX
        command: [sh, -c, 'mkdir /www; hostname >/www/index.html; exec httpd -f -vv -p 8080 -h /www']
        readinessProbe: {tcpSocket: {port: 8080}, periodSeconds: 1}
YAML
  rolled "$1"
}

# service NAME APP TYPE [MORE]: MORE is more of the spec, in YAML's short form.
service() {
  k apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Service
metadata: {name: $1}
spec: {type: $3, selector: {app: $2}, ports: [{port: 80, targetPort: 8080}]${4:+, $4}}
YAML
}

case_node_port() {
  servers web 3
  service web web NodePort
  local at
  at=$(opened web) || fail "$(tail -n 1 "$WORK/node_port.log")"
  has '^web-' <<<"$(ask "$at")" || fail "$at says $(ask "$at")"
}

case_spreads() {
  local at seen
  at=$(where web)
  seen=$(from_outside "for i in \$(seq $ROUNDS); do curl -sS -m 5 http://$at/ 2>/dev/null || echo failed; done" | sort | uniq -c)
  ! has failed <<<"$seen" || fail "some of $ROUNDS requests failed: $(xargs <<<"$seen")"
  same 3 "$(wc -l <<<"$seen" | tr -d ' ')" "the number of pods that answered $ROUNDS requests"
  result "measured $ROUNDS requests from outside by pod: $(xargs <<<"$seen")"
}

# Requests come one after the other while the pod goes that all of them pass through.
case_entry_deleted() {
  need_vx
  local at machine pod lines failed longest
  at=$(where web)
  machine=$(held web | jq -r '.to.machine' | head -n 1)
  pod=$(vx machine get "$machine" --json | jq -r '.labels["vxlet.dev/pod"]')
  k get pod "$pod" >/dev/null || fail "the entry $machine is no pod of this namespace: $pod"
  from_outside "for i in \$(seq 300); do curl -s -o /dev/null -m 2 -w '%{http_code}\n' http://$at/; sleep 0.05; done" >"$WORK/codes" &
  local asking=$!
  sleep 3
  k delete pod "$pod" --wait=false >/dev/null
  wait $asking || true
  lines=$(wc -l <"$WORK/codes" | tr -d ' ')
  failed=$(grep -vc '^200$' "$WORK/codes" || true)
  longest=$(awk '$1 == "200" {n = 0; next} {n++; if (n > most) most = n} END {print most + 0}' "$WORK/codes")
  result "measured when the entry was deleted: $failed of $lines requests failed, $longest in a row"
  same 300 "$lines" "the number of requests"
  [ "$failed" -le 5 ] || fail "$failed of $lines requests failed when the entry was deleted, $longest in a row"
  [ "$(held web | jq -r '.to.machine' | head -n 1)" != "$machine" ] || fail "the port still leads to the machine of the deleted pod"
  rolled web
}

# With externalTrafficPolicy Local the pod sees who asks. Another way it would see a pod.
case_local() {
  service near web NodePort "externalTrafficPolicy: Local"
  local at mark=/seen-$RUN pods
  at=$(opened near) || fail "the Service with externalTrafficPolicy Local does not answer"
  from_outside "curl -sS -m 5 -o /dev/null http://$at$mark" || true
  pods=$(k get pods -o json | jq -r '.items[].status.podIP' | sort -u)
  k logs -l app=web --tail=-1 >"$WORK/seen"
  local from
  from=$(grep -B 2 -F "$mark" "$WORK/seen" | grep -oE '[0-9]+(\.[0-9]+){3}' | sort -u | head -n 1)
  [ -n "$from" ] || fail "no pod has the request in its log"
  ! has -xF "$from" <<<"$pods" || fail "the pod sees the address of another pod, $from"
  k delete service near >/dev/null
}

# Its port is the node port, which the range has. Port 80 is in few ranges, and case_load_balancer_refused is for that.
case_load_balancer() {
  local number at
  service pick web NodePort # Kubernetes picks a number that is free
  number=$(node_port pick)
  k delete service pick >/dev/null
  need_vx
  eventually 30 none_held pick
  k apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Service
metadata: {name: front}
spec: {type: LoadBalancer, selector: {app: web}, ports: [{port: $number, nodePort: $number, targetPort: 8080}]}
YAML
  eventually 60 sh -c "[ -n \"\$(kubectl -n $NS get service front -o 'jsonpath={.status.loadBalancer.ingress[0].ip}')\" ]"
  at=$(k get service front -o 'jsonpath={.status.loadBalancer.ingress[0].ip}')
  eventually 20 answers "${ADDRESS:-$at}:$number"
  # Nobody could answer, so the address goes.
  k scale deployment/web --replicas=0 >/dev/null
  eventually 60 sh -c "[ -z \"\$(kubectl -n $NS get service front -o 'jsonpath={.status.loadBalancer.ingress[0].ip}')\" ]"
  k scale deployment/web --replicas=3 >/dev/null
  rolled web
  eventually 60 answers "${ADDRESS:-$at}:$number"
}

case_load_balancer_refused() {
  service eighty web LoadBalancer
  local at
  at=$(opened eighty) || fail "the node port of the load balancer does not answer"
  if [ -n "$(k get service eighty -o 'jsonpath={.status.loadBalancer.ingress[0].ip}')" ]; then
    answers "${at%:*}:80" || fail "its status names an address whose port 80 does not answer"
    k delete service eighty >/dev/null
    return
  fi
  has_event Service/eighty PublicPortNotGiven || has_event Service/eighty PublicPortTaken || fail "nothing says why the load balancer has no address"
  k get events --field-selector involvedObject.name=eighty -o json | jq -r '.items[].message' | has -F ":$(node_port eighty)" || fail "no Event says where the Service is reached instead"
  k delete service eighty >/dev/null
}

case_source_ranges() {
  service few web LoadBalancer
  local at
  at=$(opened few) || fail "the load balancer does not answer"
  k patch service few -p '{"spec":{"loadBalancerSourceRanges":["192.0.2.0/24"]}}' >/dev/null # nobody has these
  eventually 20 silent "$at"
  k patch service few --type=json -p '[{"op":"remove","path":"/spec/loadBalancerSourceRanges"}]' >/dev/null
  eventually 20 answers "$at"
  k delete service few >/dev/null
}

lazy_is_off() { vx machine list --label "vxlet.dev/namespace=$NS" --json | jq -e '[.machines[] | select((.labels["vxlet.dev/pod"] // "") | startswith("lazy-")) | .phase] == ["hibernated"]' >/dev/null; }

# A connection from outside wakes pods, by way of a pod that is awake: CoreDNS, when the namespace has none.
case_wakes() {
  need_vx
  servers lazy 1 "vxlet.dev/idle-after: ${AFTER}s"
  service lazy lazy NodePort
  local at took
  at=$(opened lazy) || fail "the node port does not answer"
  local end=$((SECONDS + AFTER * 3 + 90))
  until k get pods -l app=lazy -o json | jq -e 'any(.items[].status.conditions[]?; .type == "vxlet.dev/Hibernated" and .status == "True")' >/dev/null; do
    if k get events -o json | jq -e 'any(.items[]; .reason == "CannotSleep")' >/dev/null; then skip "the pods cannot sleep here"; fi
    [ $SECONDS -lt $end ] || fail "the pod does not sleep"
    sleep 1
  done
  # The condition is there before the machine is off, and a request in between keeps the pod awake.
  eventually 60 lazy_is_off
  took=$(from_outside "curl -sS -m 60 -o /dev/null -w '%{time_total}' http://$at/") || fail "no answer from pods that sleep"
  result "measured first answer from outside after sleep: $took s"
  k delete deployment,service lazy >/dev/null
}

case_released() {
  need_vx
  local at
  at=$(where web)
  k patch service web -p '{"spec":{"type":"ClusterIP"}}' >/dev/null
  eventually 20 none_held web
  silent "$at" || fail "$at still answers"
  k patch service web -p '{"spec":{"type":"NodePort"}}' >/dev/null
  eventually 30 sh -c "vx port list --label 'vxlet.dev/namespace=$NS' --json | jq -e '.ports | length > 0' >/dev/null"
  k delete service web >/dev/null
  eventually 20 none_held web
}

suite node_port spreads entry_deleted local load_balancer load_balancer_refused source_ranges wakes released
