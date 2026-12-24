#!/usr/bin/env bash
# A pod moves to another worker while it runs. Needs two workers.
#   KUBECONFIG=~/.kube/config-vxlet-dev test/e2e/move.sh
cd "$(dirname "$0")/../.."
source test/e2e/lib.sh

worker_of() { kubectl vxlet status -n "$NS" -o json | jq -r --arg pod "$1" '[.nodes[].pods[]? | select(.name == $pod) | .worker][0] // empty'; }
workers() { vx node list --json | jq -r '(.members // .nodes)[] | select(.node.worker != null) | .node.name'; }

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
suite moves no_such_worker
