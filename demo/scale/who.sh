#!/usr/bin/env bash
# who.sh: asks every replica of the model server who it is. A fork has to have a name and an address of its own, and the
# marker, which is random and only in memory, of the replica that it was made from.
set -euo pipefail
pods=$(kubectl get pods -l app=model-server -o json |
  jq -r '.items[] | select(any(.status.conditions[]?; .type == "Ready" and .status == "True")) | "\(.metadata.name) \(.status.podIP)"')
[ -n "$pods" ] || { echo "no replica is Ready" >&2; exit 1; }

answers=$(printf '%s\n' "$pods" | kubectl exec -i client -- sh -c \
  'while read -r name ip; do printf "%s %s " "$name" "$ip"; wget -T 5 -qO- "http://$ip:8080/marker" || printf "{}"; echo; done')

printf '%s\n' "$answers" | jq -rRn '
  [inputs | select(length > 0) | capture("^(?<name>\\S+) (?<ip>\\S+) (?<says>.*)$") | .says |= fromjson
    | .ok = (.says.hostname == .name and .says.ip == .ip)] as $all
  | ($all[] | "\(.name)  \(.ip)  marker \((.says.marker // "none")[:8])  \(if .ok then "ok" else "WRONG: says \(.says.hostname) \(.says.ip)" end)"),
    "",
    "\($all | length) replicas, \([$all[] | select(.ok)] | length) with their own name and address, \([$all[].says.ip] | unique | length) addresses, \([$all[].says.marker] | unique | length) marker(s)",
    (if all($all[]; .ok) then empty else error("a replica has a wrong identity") end)'
