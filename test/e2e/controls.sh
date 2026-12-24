#!/usr/bin/env bash
# Tests of the tests. Each case breaks one thing on purpose, and the check that is meant to notice it has to. A check
# that cannot fail says nothing when it passes. Two more of this kind are in the other scripts: annotation_off in
# forkscale.sh, where replicas must not share their memory, and readiness_gates in net.sh, where a connection must be refused.
#   KUBECONFIG=~/.kube/config-vxlet-dev test/e2e/controls.sh
# It needs vx, and vxlet_down needs vxlet to be a systemd service of this host: it is stopped for some seconds.
cd "$(dirname "$0")/../.."
source test/e2e/lib.sh

# web NAME PATH: nginx with a readiness probe for PATH, which goes through the agent.
web() {
  k apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata: {name: $1, labels: {app: $1}}
spec:
  terminationGracePeriodSeconds: 1
  containers:
  - name: main
    image: $NGINX
    readinessProbe: {httpGet: {path: $2, port: 80}, periodSeconds: 2, failureThreshold: 2}
YAML
}

is_ready() { [ "$(of "$1" '{.status.conditions[?(@.type=="Ready")].status}')" = "$2" ]; }

machine_of() {
  vx machine list --label "vxlet.dev/namespace=$NS" --json |
    jq -er --arg pod "$1" --arg ns "$NS" '.machines[] | select(.labels["vxlet.dev/pod"] == $pod and .labels["vxlet.dev/namespace"] == $ns) | .id'
}

# A probe for a page that is not there.
case_probe_fails() {
  web missing /no-such-page
  eventually 90 sh -c '[ "$(kubectl -n "$NS" get pod missing -o jsonpath={.status.phase})" = Running ]'
  sleep 10
  is_ready missing False || fail "a pod is ready whose probe fails"
}

# A pod's machine without the agent: nobody makes its probes any more.
case_agent_gone() {
  local machine
  web orphan /
  ready orphan
  machine=$(machine_of orphan)
  vx machine services "$machine" >/dev/null
  eventually 60 is_ready orphan False
}

# What `nothing_left` looks for at the end of each script, made by hand.
case_leak_seen() { # disk is not local: the trap runs when the function has returned
  disk=$(vx disk create 1G --name leak --label "vxlet.dev/namespace=$NS" --json | jq -er .id)
  trap 'vx disk remove "$disk" >/dev/null' EXIT
  leaks | has -F "disk leak $disk"
}

# A machine's disk of a pod that Kubernetes never had. vxlet lists it as left over, and removes it by itself.
case_stray() {
  local uid disk
  uid=$(cat /proc/sys/kernel/random/uuid)
  disk=$(vx disk create 1G --name "root-$(tr -d - <<<"$uid" | cut -c1-12)" --label "vxlet.dev/cluster=$CLUSTER" --label vxlet.dev/role=pod \
    --label "vxlet.dev/pod-uid=$uid" --label "vxlet.dev/namespace=$NS" --label vxlet.dev/pod=stray --json | jq -er .id)
  "$VXLET" gc --dry-run --cluster "$CLUSTER" >"$WORK/gc" 2>&1 || fail "$(cat "$WORK/gc")"
  has -F "$disk" <"$WORK/gc" || fail "vxlet gc does not list it: $(cat "$WORK/gc")"
  eventually 600 sh -c "! vx disk get $disk >/dev/null 2>&1"
}

# Without vxlet nobody answers for logs, and the pod runs on. So it is vxlet that the tests of logs and exec ask.
case_vxlet_down() {
  systemctl is-active -q vxlet 2>/dev/null || skip "vxlet is no service here"
  local boot
  sleeper stays
  ready stays
  k exec stays -- true
  boot=$(k exec stays -- cat /proc/sys/kernel/random/boot_id)
  trap 'sudo systemctl start vxlet' EXIT
  sudo systemctl stop vxlet
  ! timeout 20 kubectl -n "$NS" exec stays -- true >/dev/null 2>&1 || fail "exec works without vxlet"
  ! timeout 20 kubectl -n "$NS" logs stays >/dev/null 2>&1 || fail "logs work without vxlet"
  sudo systemctl start vxlet
  eventually 60 sh -c 'kubectl -n "$NS" exec stays -- true 2>/dev/null'
  same "$boot" "$(k exec stays -- cat /proc/sys/kernel/random/boot_id)" "the boot of its machine"
  same 0 "$(of stays '{.status.containerStatuses[0].restartCount}')" "its restarts"
}

command -v vx >/dev/null || { echo "vx is not installed here" >&2; exit 2; }
VXLET=${VXLET:-$(command -v vxlet || echo bin/vxlet)}
suite probe_fails agent_gone leak_seen stray vxlet_down
