#!/usr/bin/env bash
# The Kubernetes project's guestbook, not changed: its front end reaches Redis through Services and DNS.
#   KUBECONFIG=~/.kube/config-vxlet-dev test/e2e/guestbook.sh
cd "$(dirname "$0")/../.."
source test/e2e/lib.sh

case_comes_up() {
  k apply -f demo/guestbook/guestbook-all-in-one.yaml >/dev/null
  local one
  for one in redis-leader redis-follower frontend; do k rollout status "deployment/$one" --timeout=300s >/dev/null || fail "$one is not rolled out: $(k get pods -o wide)"; done
  sleeper client
  ready client
}

ask() { k exec client -- wget -T 5 -qO- "http://frontend/guestbook.php?cmd=$1&key=messages${2:+&value=$2}"; }

# The front ends have no readiness probe, so they count as ready a moment before Apache listens.
kept() { eventually 15 sh -c 'kubectl -n "$NS" exec client -- wget -T 5 -qO- "http://frontend/guestbook.php?cmd=get&key=messages" | grep -q "kept-'"$RUN"'"'; }

case_entry() {
  ask set ",kept-$RUN" | has Updated || fail "the entry is not taken: $(ask set ",kept-$RUN")"
  kept
}

case_front_ends_replaced() {
  k delete pods -l app=guestbook,tier=frontend >/dev/null
  k rollout status deployment/frontend --timeout=120s >/dev/null || fail "the front ends do not come back"
  kept || fail "the entry is gone: $(ask get)"
}

suite comes_up entry front_ends_replaced
