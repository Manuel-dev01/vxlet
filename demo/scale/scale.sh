#!/usr/bin/env bash
# scale.sh DEPLOYMENT REPLICAS: scales up, and counts the Ready replicas until all are there. The clock starts just before
# the call of kubectl scale, and stops when the API server tells of the last Ready replica.
set -euo pipefail
[ $# -eq 2 ] || { echo "usage: $0 DEPLOYMENT REPLICAS" >&2; exit 2; }
name=$1 want=$2

exec 3< <(exec kubectl get deployment "$name" --watch -o jsonpath='{.status.readyReplicas}{"\n"}')
watcher=$!
trap 'kill "$watcher" 2>/dev/null || true' EXIT
# The first line is the state before, so the watch is open when the clock starts. It is empty where no replica is Ready.
read -r -t 30 ready <&3 || { echo "no answer about the deployment $name" >&2; exit 1; }
ready=${ready:-0}
[ "$ready" -lt "$want" ] || { echo "$name has $ready Ready replicas already" >&2; exit 1; }

show() {
  local ms=$((($(date +%s%N) - start) / 1000000))
  printf '\r Ready %3d / %d   %3d.%02d s ' "$ready" "$want" $((ms / 1000)) $((ms % 1000 / 10))
}
start=$(date +%s%N)
kubectl scale deployment "$name" --replicas="$want" >/dev/null &
while [ "$ready" -lt "$want" ]; do
  code=0
  read -r -t 0.05 line <&3 || code=$?
  if [ "$code" -eq 0 ]; then
    ready=${line:-0}
  elif [ "$code" -le 128 ]; then # more than 128 is the time that ran out
    echo; echo "the watch of $name ended" >&2; exit 1
  fi
  show
done
echo
wait $! || true
