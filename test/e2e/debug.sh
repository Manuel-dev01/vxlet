#!/usr/bin/env bash
# What a pod asks of its kernel (sysctls).
#   test/e2e/debug.sh          ONLY="sysctls" test/e2e/debug.sh
# shellcheck disable=SC2016 # the scripts in quotes are for the pods
source "$(dirname "$0")/lib.sh"

# yaml: makes what comes in.
yaml() { k apply -f - >/dev/null; }

# sysctl POD CONTAINER NAME: how a container sees it.
sysctl() { k exec "$1" -c "$2" -- cat "/proc/sys/${3//.//}" | xargs; }

# The kernel.shm one belongs to a namespace that a container could have to itself, so it shows whether it has.
case_sysctls() {
  yaml <<YAML
apiVersion: v1
kind: Pod
metadata: {name: tuned}
spec:
  terminationGracePeriodSeconds: 1
  securityContext:
    sysctls:
    - {name: net.ipv4.ip_local_port_range, value: "20000 30000"}
    - {name: net/ipv4/tcp_syncookies, value: "0"}
    - {name: kernel.shm_rmid_forced, value: "1"}
  containers:
  - {name: main, image: $BUSYBOX, command: [sh, -c, 'cat /proc/sys/net/ipv4/ip_local_port_range; exec sleep infinity']}
  - {name: other, image: $BUSYBOX, command: [sleep, infinity]}
YAML
  ready tuned
  same "20000 30000" "$(k logs tuned -c main | xargs)" "the range that the first command saw"
  local one
  for one in main other; do
    same "20000 30000" "$(sysctl tuned $one net.ipv4.ip_local_port_range)" "the range in $one"
    same 0 "$(sysctl tuned $one net.ipv4.tcp_syncookies)" "tcp_syncookies in $one"
    same 1 "$(sysctl tuned $one kernel.shm_rmid_forced)" "shm_rmid_forced in $one"
  done
}

# The kernel is a new one after that.
case_sysctls_machine_again() {
  command -v vx >/dev/null || skip "vx is not installed here"
  yaml <<YAML
apiVersion: v1
kind: Pod
metadata: {name: again}
spec:
  terminationGracePeriodSeconds: 1
  securityContext: {sysctls: [{name: net.ipv4.ip_local_port_range, value: "20000 30000"}]}
  containers: [{name: main, image: $BUSYBOX, command: [sleep, infinity]}]
YAML
  ready again
  local machine boot
  boot=$(k exec again -- cat /proc/sys/kernel/random/boot_id)
  machine=$(vx machine list --label "vxlet.dev/namespace=$NS" --json | jq -er '.machines[] | select(.labels["vxlet.dev/pod"] == "again") | .id')
  vx machine stop "$machine" --wait >/dev/null
  eventually 60 sh -c "now=\$(kubectl -n $NS exec again -- cat /proc/sys/kernel/random/boot_id 2>/dev/null) && [ -n \"\$now\" ] && [ \"\$now\" != $boot ]"
  same "20000 30000" "$(sysctl again main net.ipv4.ip_local_port_range)" "the range after the machine was started again"
}

case_sysctls_fork() {
  yaml <<YAML
apiVersion: apps/v1
kind: Deployment
metadata: {name: forked}
spec:
  replicas: 1
  selector: {matchLabels: {app: forked}}
  template:
    metadata: {labels: {app: forked}, annotations: {vxlet.dev/scale: fork}}
    spec:
      automountServiceAccountToken: false
      enableServiceLinks: false
      terminationGracePeriodSeconds: 1
      securityContext: {sysctls: [{name: net.ipv4.ip_local_port_range, value: "20000 30000"}]}
      containers: [{name: main, image: $BUSYBOX, command: [sh, -c, 'cat /proc/sys/kernel/random/uuid >/tmp/number; exec sleep infinity']}]
YAML
  rolled forked
  eventually 60 sh -c "kubectl vxlet points -n $NS -o json | jq -e '.items | any((.replicaSet | startswith(\"forked-\")) and .state == \"pinned\")' >/dev/null"
  k scale deployment/forked --replicas=2 >/dev/null
  rolled forked
  local pod numbers=()
  for pod in $(k get pods -l app=forked -o jsonpath='{.items[*].metadata.name}'); do
    same "20000 30000" "$(sysctl "$pod" main net.ipv4.ip_local_port_range)" "the range in $pod"
    numbers+=("$(k exec "$pod" -- cat /tmp/number)")
  done
  same 1 "$(printf '%s\n' "${numbers[@]}" | sort -u | wc -l | tr -d ' ')" "how many different memories the replicas have"
}

case_sysctls_unsafe() {
  yaml <<YAML
apiVersion: v1
kind: Pod
metadata: {name: unsafe}
spec:
  securityContext: {sysctls: [{name: kernel.msgmax, value: "65536"}]}
  containers: [{name: main, image: $BUSYBOX, command: [sleep, infinity]}]
YAML
  k wait --for=jsonpath='{.status.phase}'=Failed pod/unsafe --timeout=60s >/dev/null || fail "it is not Failed: $(of unsafe '{.status}')"
  same SysctlForbidden "$(of unsafe '{.status.reason}')" "the reason"
}

suite sysctls sysctls_machine_again sysctls_fork sysctls_unsafe
