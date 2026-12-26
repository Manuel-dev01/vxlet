#!/usr/bin/env bash
# Replicas that start from the memory of the first. The application here is a shell that keeps a random number in a
# variable: another replica has the same number only when its memory was copied.
#   KUBECONFIG=~/.kube/config-vxlet-dev REPLICAS=10 test/e2e/forkscale.sh
cd "$(dirname "$0")/../.."
source test/e2e/lib.sh
REPLICAS=${REPLICAS:-10}

# app NAME ANNOTATIONS [ENV]: a Deployment with one replica. Its page has the number, and what the shell learns anew
# each second: the host name and the address.
app() {
  k apply -f - >/dev/null <<YAML
apiVersion: apps/v1
kind: Deployment
metadata: {name: $1}
spec:
  replicas: 1
  selector: {matchLabels: {app: $1}}
  template:
    metadata: {labels: {app: $1}, annotations: {$2}}
    spec:
      automountServiceAccountToken: false
      enableServiceLinks: false
      terminationGracePeriodSeconds: 1
      containers:
      - name: main
        image: $BUSYBOX
        env: [${3:-}]
        command:
        - sh
        - -c
        - |
          number=\$(cat /proc/sys/kernel/random/uuid)
          while :; do
            echo "\$number \$(hostname) \$(hostname -i)" >/tmp/next && mv /tmp/next /tmp/page
            sleep 0.5
          done
        readinessProbe: {exec: {command: [test, -e, /tmp/page]}, periodSeconds: 1}
YAML
  rolled "$1"
}

# to NAME COUNT: scales, and waits until just that many are there and ready. Right after another change of the scale,
# kubectl rollout status can go by the count from before it, and be content too early.
to() { k scale "deployment/$1" --replicas="$2" >/dev/null; rolled "$1" 300; eventually 60 are "$1" "$2"; }
are() {
  k get pods -l "app=$1" -o json | jq -e --argjson want "$2" '[.items[] | select(.metadata.deletionTimestamp == null)] |
    length == $want and all(any(.status.conditions[]?; .type == "Ready" and .status == "True"))' >/dev/null
}

# numbers NAME: how many different numbers its replicas have. Each has to give its own host name and address.
numbers() {
  local pod ip page all=()
  while read -r pod ip; do
    eventually 5 sh -c "[ \"\$(kubectl -n $NS exec $pod -- cut -d ' ' -f 2- /tmp/page)\" = '$pod $ip' ]" >&2
    page=$(k exec "$pod" -- cat /tmp/page)
    all+=("${page%% *}")
  done < <(k get pods -l "app=$1" -o json | jq -r '.items[] | select(.metadata.deletionTimestamp == null) | "\(.metadata.name) \(.status.podIP)"')
  printf '%s\n' "${all[@]}" | sort -u | wc -l | tr -d ' '
}

points() { kubectl vxlet points -n "$NS" -o json; }
has_point() { points | jq -e --arg rs "$1" '.items | any((.replicaSet | startswith($rs)) and .state == "pinned")' >/dev/null; }

case_scale_by_fork() {
  app fork 'vxlet.dev/scale: fork'
  eventually 60 has_point fork-
  to fork "$REPLICAS"
  same 1 "$(numbers fork)" "how many different memories $REPLICAS replicas have"
  same "$REPLICAS" "$(k get pods -l app=fork -o json | jq '[.items[].status.podIP] | unique | length')" "the number of addresses"
  k exec "$(k get pods -l app=fork -o name | tail -n 1)" -- cat /proc/sys/kernel/random/boot_id >/dev/null
}

case_scale_down_and_up() {
  to fork 1
  to fork 3
  same 1 "$(numbers fork)" "how many different memories the replicas have"
}

# All at once, with no point yet: one starts cold and the others wait for its memory.
case_scale_from_nothing() {
  app burst 'vxlet.dev/scale: fork' >/dev/null
  k scale deployment/burst --replicas=0 >/dev/null
  k set env deployment/burst "AT=$RUN" >/dev/null # another template, so there is no point of it
  to burst 5
  same 1 "$(numbers burst)" "how many different memories the replicas have"
}

# Without the annotation nothing is forked. This shows that the numbers can differ.
case_annotation_off() {
  app cold ''
  to cold 3
  same 3 "$(numbers cold)" "how many different memories 3 cold replicas have"
}

# A pod that reads its own name from a variable would have another's name in a fork, so it starts cold, and is told why.
case_unsafe() {
  app unsafe 'vxlet.dev/scale: fork' '{name: ME, valueFrom: {fieldRef: {fieldPath: metadata.name}}}'
  local rs
  rs=$(k get rs -l app=unsafe -o 'jsonpath={.items[0].metadata.name}')
  to unsafe 3
  same 3 "$(numbers unsafe)" "how many different memories the replicas have"
  eventually 10 has_event "ReplicaSet/$rs" ForkUnsafe
}

# After a rollout no replica has the memory of the old version, and the old point goes.
case_rollout() {
  local before after
  before=$(k exec "$(k get pods -l app=fork -o name | head -n 1)" -- cut -d ' ' -f 1 /tmp/page)
  k set env deployment/fork VERSION=2 >/dev/null
  rolled fork 300
  eventually 60 sh -c "[ \"\$(kubectl -n $NS get pods -l app=fork -o name | wc -l | tr -d ' ')\" = 3 ]"
  after=$(k exec "$(k get pods -l app=fork -o name | head -n 1)" -- cut -d ' ' -f 1 /tmp/page)
  [ "$before" != "$after" ] || fail "the new version has the memory of the old one"
  same 1 "$(numbers fork)" "how many different memories the new replicas have"
}

# kubectl vxlet fork gives a copy to look into, which no Service and no ReplicaSet takes for its own.
case_fork_pod() {
  local source page
  source=$(k get pods -l app=fork -o 'jsonpath={.items[0].metadata.name}')
  page=$(k exec "$source" -- cut -d ' ' -f 1 /tmp/page)
  kubectl vxlet fork -n "$NS" "pod/$source" --name copy --wait >/dev/null
  same "$page" "$(k exec copy -- cut -d ' ' -f 1 /tmp/page)" "the memory of the copy"
  eventually 5 sh -c '[ "$(kubectl -n "$NS" exec copy -- cut -d " " -f 2 /tmp/page)" = copy ]'
  same "" "$(of copy '{.metadata.ownerReferences}')" "the owner of the copy"
  same "" "$(of copy '{.metadata.labels.app}')" "the label that the ReplicaSet selects by"
  same True "$(of "$source" '{.status.conditions[?(@.type=="Ready")].status}')" "whether the source is ready"
}

# The first replica is captured before it is Ready, so before a Service sends it anything.
case_captured_before_ready() {
  app early 'vxlet.dev/scale: fork'
  eventually 60 has_point early-
  local made ready
  made=$(points | jq -r '[.items[] | select(.replicaSet | startswith("early-"))][0].madeAt | sub("\\.[0-9]+"; "") | fromdate')
  ready=$(k get pods -l app=early -o json | jq -r '.items[0].status.conditions[] | select(.type == "Ready") | .lastTransitionTime | fromdate')
  [ "$made" -le "$ready" ] || fail "it was Ready at $ready, and captured at $made"
}

# files: a Deployment as most are, with a token and the variables of Services. It reads a Secret's file once, at its start.
files() {
  k create secret generic password --from-literal=password=one >/dev/null
  k apply -f - >/dev/null <<YAML
apiVersion: apps/v1
kind: Deployment
metadata: {name: files}
spec:
  replicas: 1
  selector: {matchLabels: {app: files}}
  template:
    metadata: {labels: {app: files}, annotations: {vxlet.dev/scale: fork}}
    spec:
      terminationGracePeriodSeconds: 1
      volumes: [{name: password, secret: {secretName: password}}]
      containers:
      - name: main
        image: $BUSYBOX
        volumeMounts: [{name: password, mountPath: /password}]
        command:
        - sh
        - -c
        - |
          number=\$(cat /proc/sys/kernel/random/uuid) password=\$(cat /password/password)
          while :; do
            echo "\$password" >/tmp/password
            echo "\$number \$(hostname) \$(hostname -i)" >/tmp/next && mv /tmp/next /tmp/page
            sleep 0.5
          done
        readinessProbe: {exec: {command: [test, -e, /tmp/page]}, periodSeconds: 1}
YAML
  rolled files
  eventually 60 has_point files-
}

# passwords: how many replicas go by which password, as in "3 one 1 two".
passwords() {
  local pod
  for pod in $(k get pods -l app=files -o name); do k exec "$pod" -- cat /tmp/password; done | sort | uniq -c | xargs
}

# A Service that is added has nothing to do with the replicas that run, so new ones are still forked from them.
case_service_added() {
  files
  k create service clusterip later --tcp=80 >/dev/null
  sleep 3
  to files 3
  same 1 "$(numbers files)" "how many different memories the replicas have"
}

# After the Secret has changed, a new replica reads it anew, and those after it are forked from that one.
case_secret_changed() {
  local rs
  rs=$(k get rs -l app=files -o 'jsonpath={.items[0].metadata.name}')
  k create secret generic password --from-literal=password=two --dry-run=client -o yaml | k apply -f - >/dev/null 2>&1
  sleep 3
  to files 4
  same "3 one 1 two" "$(passwords)" "what the replicas read"
  eventually 10 has_event "ReplicaSet/$rs" ForkPaused
  to files 6
  same "3 one 3 two" "$(passwords)" "what the replicas read"
  same 2 "$(numbers files)" "how many different memories the replicas have"
}

command -v kubectl-vxlet >/dev/null || { echo "kubectl-vxlet is not on the PATH: make build, and put bin/ there" >&2; exit 2; }
suite scale_by_fork scale_down_and_up scale_from_nothing annotation_off unsafe rollout fork_pod captured_before_ready service_added secret_changed
