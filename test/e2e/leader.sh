#!/usr/bin/env bash
# The vxlet that runs the node is killed while it makes pods, and another goes on. Needs two vxlets with --leader-elect,
# each a systemd service: on two hosts, or two services on one (docs/architecture.md, "A second vxlet").
#
#   ONE='sudo systemctl' OTHER='ssh worker-1 sudo systemctl' \
#   KUBECONFIG=~/.kube/config-vxlet-two test/e2e/leader.sh
#
# ONE and OTHER are systemctl on the host of each. UNITS="vxlet vxlet" are the names of the two services.
cd "$(dirname "$0")/../.."
source test/e2e/lib.sh
read -ra UNIT <<<"${UNITS:-vxlet vxlet}"
LEASE=vxlet-$NODE

holder() { kubectl -n vxlet-system get lease "$LEASE" -o 'jsonpath={.spec.holderIdentity}'; }
other_than() { local now; now=$(holder) && [ -n "$now" ] && [ "$now" != "$1" ]; }
# at N WORD...: systemctl for one of the two services.
at() { local n=$1 how; shift; [ "$n" = 0 ] && how=$ONE || how=$OTHER; $how "$@" "${UNIT[$n]}"; }
both_run() { at 0 is-active >/dev/null && at 1 is-active >/dev/null; }

# leader: which of the two holds the Lease, 0 or 1. The Lease names the process by its host, and two services can be on
# one, so this asks which of them said last that it runs the node.
leader() {
  local n who
  who=$(holder)
  for n in 0 1; do
    if at $n status --no-pager --lines=2000 | grep "this vxlet runs the node" | grep -qF "$who"; then echo $n; return; fi
  done
  fail "neither service says that it is $who"
}

machines() { vx machine list --label "vxlet.dev/namespace=$NS" --json | jq -r --arg ns "$NS" '.machines[] | select(.labels["vxlet.dev/namespace"] == $ns) | .labels["vxlet.dev/pod-uid"]' | sort; }

deployment() { # NAME REPLICAS
  k create deployment "$1" --image="$BUSYBOX" --replicas="$2" -- sleep infinity >/dev/null
}

# taken_over WAS SECONDS: another holds the Lease in time, and all is as after a restart.
taken_over() {
  local began=$SECONDS
  until other_than "$1"; do
    [ $((SECONDS - began)) -lt "$2" ] || fail "after $2 s $(holder) still holds the Lease"
    sleep 0.5
  done
  echo "another vxlet holds the Lease after $((SECONDS - began)) s"
}

case_kill() {
  local was n pods
  eventually 60 both_run
  was=$(holder) n=$(leader)
  deployment stays 1
  rolled stays
  deployment web 10
  sleep 1
  at "$n" kill -s KILL
  taken_over "$was" 30
  rolled web
  pods=$(k get pods -o json | jq -r '.items[].metadata.uid' | sort)
  same "$pods" "$(machines)" "the pods that have a machine, each one"
  same 0 "$(k get pods -l app=stays -o 'jsonpath={.items[0].status.containerStatuses[0].restartCount}')" "the restarts of a pod that ran"
  k exec deployment/stays -- true || fail "exec does not get through to the new vxlet"
}

# One that is stopped gives the Lease up, so that the other need not wait until it runs out.
case_stop() {
  local was n
  eventually 60 both_run
  was=$(holder) n=$(leader)
  at "$n" restart
  taken_over "$was" 10
  sleeper after
  ready after
}

[ -n "${ONE:-}" ] && [ -n "${OTHER:-}" ] || { echo "ONE and OTHER are systemctl on the two hosts; see the head of this script" >&2; exit 2; }
holder >/dev/null || { echo "there is no Lease $LEASE: do the two run with --leader-elect?" >&2; exit 2; }
suite kill stop
