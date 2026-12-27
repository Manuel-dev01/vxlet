#!/usr/bin/env bash
# Services and DNS, as pods see them.
#   KUBECONFIG=~/.kube/config-vxlet-dev test/e2e/net.sh
cd "$(dirname "$0")/../.."
source test/e2e/lib.sh

# servers NAME REPLICAS [READY]: a Deployment that answers with its host name, and its Service on port 80. With READY
# a replica is ready while it has the file /tmp/ready.
servers() {
  local probe=""
  [ -z "${3:-}" ] || probe="        readinessProbe: {exec: {command: [test, -e, /tmp/ready]}, periodSeconds: 1, failureThreshold: 1}"
  k apply -f - >/dev/null <<YAML
apiVersion: apps/v1
kind: Deployment
metadata: {name: $1}
spec:
  replicas: $2
  selector: {matchLabels: {app: $1}}
  template:
    metadata: {labels: {app: $1}}
    spec:
      terminationGracePeriodSeconds: 1
      containers:
      - name: main
        image: $BUSYBOX
        command: [sh, -c, 'mkdir /www; hostname >/www/index.html; exec httpd -f -p 8080 -h /www']
        ports: [{name: web, containerPort: 8080}]
$probe
---
apiVersion: v1
kind: Service
metadata: {name: $1}
spec: {selector: {app: $1}, ports: [{name: http, port: 80, targetPort: web}]}
YAML
}

endpoints() { k get endpointslices -l "kubernetes.io/service-name=$1" -o json | jq '[.items[].endpoints[]? | select(.conditions.ready)] | length'; }
has_endpoints() { [ "$(endpoints "$1")" -eq "$2" ]; }
fetch() { k exec client -- wget -T 5 -qO- "$1"; }

client() {
  k get pod client >/dev/null 2>&1 || sleeper client
  ready client
}

case_cluster_ip() {
  client
  servers web 2
  rolled web
  local ip seen
  ip=$(k get service web -o 'jsonpath={.spec.clusterIP}')
  eventually 10 fetch "http://$ip/" >/dev/null
  seen=$(k exec client -- sh -c "for i in \$(seq 40); do wget -T 5 -qO- http://$ip/ || echo failed; done" | sort | uniq -c)
  ! grep -q failed <<<"$seen" || fail "some of 40 requests failed: $(xargs <<<"$seen")"
  same 2 "$(wc -l <<<"$seen" | tr -d ' ')" "the number of replicas that answered 40 requests"
}

# A pod calls a Service at the node's address, which it can read from its own status.
case_node_port() {
  client
  k apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Service
metadata: {name: at-node}
spec: {type: NodePort, selector: {app: web}, ports: [{port: 80, targetPort: web}]}
YAML
  local at seen
  at="$(k get pod client -o 'jsonpath={.status.hostIP}'):$(k get service at-node -o 'jsonpath={.spec.ports[0].nodePort}')"
  eventually 10 fetch "http://$at/" >/dev/null
  seen=$(k exec client -- sh -c "for i in \$(seq 40); do wget -T 5 -qO- http://$at/ || echo failed; done" | sort | uniq -c)
  ! grep -q failed <<<"$seen" || fail "some of 40 requests to $at failed: $(xargs <<<"$seen")"
  same 2 "$(wc -l <<<"$seen" | tr -d ' ')" "the number of replicas that answered 40 requests"
  k delete service at-node >/dev/null
  eventually 10 sh -c "! kubectl -n $NS exec client -- wget -T 2 -qO- http://$at/ >/dev/null 2>&1"
}

case_dns() {
  client
  for name in web "web.$NS" "web.$NS.svc.cluster.local"; do fetch "http://$name/" >/dev/null || fail "$name does not answer"; done
  k exec client -- nslookup kubernetes.default.svc.cluster.local >/dev/null || fail "the name of the API server is not known"
  ! k exec client -- nslookup "nobody.$NS.svc.cluster.local" >/dev/null 2>&1 || fail "a Service that is not there has an address"
}

case_headless() {
  k apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Service
metadata: {name: each}
spec: {clusterIP: None, selector: {app: web}, ports: [{port: 8080}]}
YAML
  local pods
  pods=$(k get pods -l app=web -o json | jq -r '.items[].status.podIP' | sort | xargs)
  eventually 30 sh -c "[ \"\$(kubectl -n $NS exec client -- nslookup each.$NS.svc.cluster.local | awk '/^Address/ && !/:53/{print \$NF}' | sort -u | xargs)\" = '$pods' ]"
}

case_readiness_gates() {
  client
  servers gate 1 ready
  local pod ip code=0 began
  eventually 60 sh -c '[ "$(kubectl -n "$NS" get pods -l app=gate -o "jsonpath={.items[0].status.phase}")" = Running ]'
  pod=$(k get pods -l app=gate -o 'jsonpath={.items[0].metadata.name}')
  ip=$(k get service gate -o 'jsonpath={.spec.clusterIP}')
  same 0 "$(endpoints gate)" "the endpoints before it is ready"
  began=$SECONDS
  fetch "http://$ip/" 2>"$WORK/why" || code=$?
  [ $code -ne 0 ] || fail "it answers before it is ready"
  grep -qi refused "$WORK/why" || fail "without endpoints a connection is not refused but: $(cat "$WORK/why")"
  [ $((SECONDS - began)) -lt 4 ] || fail "the refusal took $((SECONDS - began)) s"
  k exec "$pod" -- touch /tmp/ready
  eventually 20 has_endpoints gate 1
  eventually 5 fetch "http://$ip/" >/dev/null
  k exec "$pod" -- rm /tmp/ready
  eventually 20 has_endpoints gate 0
}

# A pod may use a Service with its first command: its rules are there before that runs.
case_service_at_start() {
  local ip i
  ip=$(k get service web -o 'jsonpath={.spec.clusterIP}')
  for i in 1 2 3 4 5; do
    k run "early-$i" --image="$BUSYBOX" --restart=Never -- wget -T 5 -qO- "http://$ip/" >/dev/null
  done
  for i in 1 2 3 4 5; do
    eventually 60 sh -c "case \$(kubectl -n $NS get pod early-$i -o 'jsonpath={.status.phase}') in Succeeded|Failed) ;; *) false ;; esac"
    same Succeeded "$(of "early-$i" '{.status.phase}')" "the end of pod early-$i, whose first command is a request"
  done
}

case_api_server() {
  k run api --image="$CURL" --restart=Never --command -- sh -c '
    d=/var/run/secrets/kubernetes.io/serviceaccount
    curl -sS -m 10 --cacert $d/ca.crt -H "Authorization: Bearer $(cat $d/token)" https://kubernetes.default.svc/version' >/dev/null
  eventually 60 sh -c '[ "$(kubectl -n "$NS" get pod api -o "jsonpath={.status.phase}")" = Succeeded ]'
  k logs api | has gitVersion || fail "the API server says $(k logs api)"
}

case_outside() {
  client
  fetch http://example.com/ | has -i example || fail "a pod does not reach the internet"
}

# Requests go on while a replica is replaced.
case_replica_replaced() {
  client
  local ip failed
  ip=$(k get service web -o 'jsonpath={.spec.clusterIP}')
  k exec client -- sh -c "n=0; for i in \$(seq 100); do wget -T 2 -qO- http://$ip/ >/dev/null 2>&1 || n=\$((n+1)); sleep 0.1; done; echo \$n" >"$WORK/failed" &
  sleep 1
  k delete "$(k get pods -l app=web -o name | head -n 1)" --wait=false >/dev/null
  wait $!
  failed=$(cat "$WORK/failed")
  [ "$failed" -le 2 ] || fail "$failed of 100 requests failed while a replica was replaced"
}

# A machine's kernel remembers each connection for two minutes after its end. By itself it has room for 1024 of them in
# 128 MiB, and drops the ones that come then.
case_many_connections() {
  client
  k apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata: {name: small}
spec:
  terminationGracePeriodSeconds: 1
  containers:
  - name: main
    image: $BUSYBOX
    command: [sh, -c, 'mkdir /www; echo small >/www/index.html; exec httpd -f -p 8080 -h /www']
    resources: {limits: {memory: 128Mi, cpu: "1"}}
YAML
  ready small
  local ip failed
  ip=$(k get pod small -o 'jsonpath={.status.podIP}')
  eventually 10 fetch "http://$ip:8080/" >/dev/null
  failed=$(k exec client -- sh -c "n=0; for i in \$(seq 1500); do wget -T 2 -qO- http://$ip:8080/ >/dev/null 2>&1 || n=\$((n+1)); [ \$n -lt 5 ] || break; done; echo \$n")
  same 0 "$failed" "the number of 1500 connections that failed"
}

suite cluster_ip node_port dns headless readiness_gates service_at_start api_server outside replica_replaced many_connections
