#!/usr/bin/env bash
# A pod moves to another worker while it runs. Needs two workers.
#   KUBECONFIG=~/.kube/config-vxlet-dev test/e2e/move.sh
cd "$(dirname "$0")/../.."
source test/e2e/lib.sh

worker_of() { kubectl vxlet status -n "$NS" -o json | jq -r --arg pod "$1" '[.nodes[].pods[]? | select(.name == $pod) | .worker][0] // empty'; }
workers() { vx node list --json | jq -r '.members[] | select(.kind == "worker") | .name'; }

# has_its_names POD: it finds a Service by its short name, and has its own host name.
has_its_names() {
  same "$1" "$(k exec "$1" -- hostname)" "the host name of $1"
  k exec "$1" -- sh -c 'wget -T 5 -qO- http://web/ || curl -sf -m 5 http://web/' | has nginx ||
    fail "$1 does not find the Service: $(k exec "$1" -- cat /etc/resolv.conf | xargs)"
}

# Virtax gives a machine that has moved its own host name and name server. The agent puts them right again, for the
# pod's further containers as well. What a pod wrote into /etc/resolv.conf itself stays.
case_names() {
  local all from to pod
  all=$(workers)
  [ "$(wc -l <<<"$all")" -ge 2 ] || skip "there is one worker"
  k get pod web >/dev/null 2>&1 || { k run web --image="$NGINX" --restart=Never >/dev/null; ready web; }
  k expose pod web --port=80 >/dev/null
  sleeper one
  sleeper own
  k apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata: {name: both}
spec:
  terminationGracePeriodSeconds: 1
  containers:
  - {name: main, image: $BUSYBOX, command: [sleep, infinity]}
  - {name: other, image: $BUSYBOX, command: [sleep, infinity]}
YAML
  for pod in one own both; do ready "$pod"; done
  eventually 20 k exec one -- wget -T 5 -qO /dev/null http://web/
  k exec own -- sh -c 'echo "options timeout:7" >>/etc/resolv.conf'
  for pod in one own both one; do # one of them twice, there and back
    eventually 15 sh -c "[ -n \"\$(kubectl vxlet status -n $NS -o json | jq -r '.nodes[].pods[]? | select(.name == \"$pod\") | .worker // empty')\" ]"
    from=$(worker_of "$pod")
    to=$(grep -vx "$from" <<<"$all" | head -n 1)
    kubectl vxlet move -n "$NS" "pod/$pod" --to "$to" --timeout 120s >/dev/null || fail "$pod does not move"
    eventually 10 sh -c "[ \"\$(kubectl -n $NS exec $pod -- hostname)\" = $pod ]"
    sleep 1 # whatever comes after the move has come
    has_its_names "$pod"
  done
  same both "$(k exec both -c other -- hostname)" "the host name in the second container"
  k exec both -c other -- wget -T 5 -qO- http://web/ | has nginx || fail "the second container does not find the Service"
  k exec own -- cat /etc/resolv.conf | has -x "options timeout:7" || fail "what the pod wrote itself is gone"
}

case_moves() {
  local all from to ip uid boot said
  all=$(workers)
  [ "$(wc -l <<<"$all")" -ge 2 ] || skip "there is one worker"
  k run web --image="$NGINX" --restart=Never >/dev/null
  sleeper client
  ready web
  ready client
  eventually 15 sh -c "[ -n \"\$(kubectl vxlet status -n $NS -o json | jq -r '.nodes[].pods[]? | select(.name == \"web\") | .worker // empty')\" ]"
  from=$(worker_of web)
  to=$(grep -vx "$from" <<<"$all" | head -n 1)
  ip=$(of web '{.status.podIP}') uid=$(of web '{.metadata.uid}')
  boot=$(k exec web -- cat /proc/sys/kernel/random/boot_id)
  k exec client -- sh -c "n=0; for i in \$(seq 300); do wget -T 3 -qO- http://$ip/ >/dev/null 2>&1 || n=\$((n+1)); sleep 0.05; done; echo \$n" >"$WORK/failed" &
  sleep 1
  said=$(kubectl vxlet move -n "$NS" pod/web --to "$to" --timeout 120s) || fail "$said"
  wait $!
  echo "$said"
  same 0 "$(cat "$WORK/failed")" "the failed requests of 300 during the move"
  same "$ip|$uid" "$(of web '{.status.podIP}|{.metadata.uid}')" "the pod's address and uid"
  same "$boot" "$(k exec web -- cat /proc/sys/kernel/random/boot_id)" "the boot of its machine"
  same 0 "$(of web '{.status.containerStatuses[0].restartCount}')" "its restarts"
  eventually 15 sh -c "[ \"\$(kubectl vxlet status -n $NS -o json | jq -r '.nodes[].pods[]? | select(.name == \"web\") | .worker')\" = '$to' ]"
}

case_no_such_worker() {
  k get pod web >/dev/null 2>&1 || skip "there is one worker"
  ! kubectl vxlet move -n "$NS" pod/web --to nowhere --timeout 60s >/dev/null 2>&1 || fail "it says that it moved to a worker that is not there"
  same True "$(of web '{.status.conditions[?(@.type=="Ready")].status}')" "whether the pod is ready"
  same "" "$(of web '{.metadata.annotations.vxlet\.dev/move-to}')" "the request that is left"
}

command -v kubectl-vxlet >/dev/null || { echo "kubectl-vxlet is not on the PATH: make build, and put bin/ there" >&2; exit 2; }
suite moves no_such_worker names
