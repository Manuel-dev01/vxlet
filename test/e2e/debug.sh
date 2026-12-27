#!/usr/bin/env bash
# What kubectl debug, attach and run -i do, and what a pod asks of its kernel (sysctls).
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

# ephemeral POD CONTAINER JSONPATH: of its status.
ephemeral() { of "$1" "{.status.ephemeralContainerStatuses[?(@.name==\"$2\")]$3}"; }

# debugged POD CONTAINER: waits until it runs.
debugged() {
  eventually 60 sh -c "[ -n \"\$(kubectl -n $NS get pod $1 -o jsonpath='{.status.ephemeralContainerStatuses[?(@.name==\"$2\")].state.running.startedAt}')\" ]"
}

case_debug() {
  yaml <<YAML
apiVersion: v1
kind: Pod
metadata: {name: web}
spec:
  terminationGracePeriodSeconds: 1
  volumes: [{name: cache, emptyDir: {}}]
  containers:
  - {name: main, image: $NGINX, volumeMounts: [{name: cache, mountPath: /cache}]}
YAML
  ready web
  local boot
  boot=$(k exec web -- cat /proc/sys/kernel/random/boot_id)
  k debug web --image="$BUSYBOX" --container=look --target=main -- sh -c 'echo polo; sleep infinity' >/dev/null
  debugged web look
  same polo "$(k logs web -c look)" "its log"
  same marco "$(k exec web -c look -- echo marco)" "what a command in it says"
  same "$boot" "$(k exec web -c look -- cat /proc/sys/kernel/random/boot_id)" "the boot that it is in"
  k exec web -c look -- wget -qO- -T 5 http://127.0.0.1/ | has nginx || fail "it does not reach the main container at 127.0.0.1"
  k exec web -c look -- ps | has 'nginx: master' || fail "it does not see the processes of the main container"
  ! k exec web -c look -- ls /etc/nginx >/dev/null 2>&1 || fail "it has the files of the main container's image"
  same "True 0" "$(of web '{.status.conditions[?(@.type=="Ready")].status} {.status.containerStatuses[0].restartCount}')" "the pod's readiness and its restarts"

  # A second one, with a volume of the pod's, which ends.
  k exec web -- sh -c 'echo kept >/cache/file'
  k get pod web -o json | jq --arg image "$BUSYBOX" '.spec.ephemeralContainers += [{name: "reader", image: $image,
    command: ["sh", "-c", "cat /c/file; exit 3"], volumeMounts: [{name: "cache", mountPath: "/c"}]}]' |
    kubectl replace --raw "/api/v1/namespaces/$NS/pods/web/ephemeralcontainers" -f - >/dev/null
  eventually 60 sh -c "[ \"\$(kubectl -n $NS get pod web -o jsonpath='{.status.ephemeralContainerStatuses[1].state.terminated.exitCode}')\" = 3 ]"
  same kept "$(k logs web -c reader)" "what it read in the volume"
  sleep 3
  same "3 0" "$(ephemeral web reader .state.terminated.exitCode) $(ephemeral web reader .restartCount)" "the exit code and the restarts of the second one"
  [ -n "$(ephemeral web look .state.running.startedAt)" ] || fail "the first one does not run any more"
}

case_debug_machine_again() {
  command -v vx >/dev/null || skip "vx is not installed here"
  sleeper stopped
  ready stopped
  k debug stopped --image="$BUSYBOX" --container=look -- sleep infinity >/dev/null
  debugged stopped look
  local machine boot
  boot=$(k exec stopped -- cat /proc/sys/kernel/random/boot_id)
  machine=$(vx machine list --label "vxlet.dev/namespace=$NS" --json | jq -er '.machines[] | select(.labels["vxlet.dev/pod"] == "stopped") | .id')
  vx machine stop "$machine" --wait >/dev/null
  # The main container must not wait for it.
  eventually 60 sh -c "now=\$(kubectl -n $NS exec stopped -c main -- cat /proc/sys/kernel/random/boot_id 2>/dev/null) && [ -n \"\$now\" ] && [ \"\$now\" != $boot ]"
  ready stopped
  same 137 "$(ephemeral stopped look .state.terminated.exitCode)" "how the ephemeral container ended"
  ! k exec stopped -c look -- true >/dev/null 2>&1 || fail "it was started again"
}

# With an input and no terminal. kubectl attaches once the container runs.
case_debug_input() {
  sleeper asked
  ready asked
  local out
  out=$( (sleep 10; echo 'echo $((40+2))'; sleep 3; echo 'exit 5'; sleep 3) | timeout 90 kubectl -n "$NS" debug asked -i --image="$BUSYBOX" --container=shell -- sh 2>&1) || true
  has -x 42 <<<"$out" || fail "the shell did not answer: $out"
  eventually 30 sh -c "[ \"\$(kubectl -n $NS get pod asked -o jsonpath='{.status.ephemeralContainerStatuses[0].state.terminated.exitCode}')\" = 5 ]"
}

case_debug_terminal() {
  command -v script >/dev/null || skip "script, which makes a terminal, is not installed here"
  sleeper typed
  ready typed
  local out
  out=$( (sleep 10; echo 'tty; echo $((40+2))'; sleep 3; echo 'exit'; sleep 3) | timeout 90 script -qec "kubectl -n $NS debug typed -it --image=$BUSYBOX --container=shell -- sh" /dev/null | tr -d '\r')
  has /dev/pts/ <<<"$out" || fail "the shell has no terminal: $out"
  has -x 42 <<<"$out" || fail "the shell on the terminal did not answer: $out"
}

# kubectl run -i: the input reaches the command whole, ends with the one who gave it, and the pod ends well.
case_run_input() {
  local out
  out=$(seq 1 20000 | timeout 120 kubectl -n "$NS" run once -i --quiet --restart=Never --image="$BUSYBOX" --command -- sh -c 'sort -n | tail -n 1; echo done') || fail "kubectl run ended with $?: $out"
  same "20000 done" "$(xargs <<<"$out")" "what the command wrote"
  k wait --for=jsonpath='{.status.phase}'=Succeeded pod/once --timeout=60s >/dev/null || fail "it is $(of once '{.status.phase}')"
}

# attach to a container without an input: what it writes from then on.
case_attach() {
  yaml <<YAML
apiVersion: v1
kind: Pod
metadata: {name: talks}
spec:
  terminationGracePeriodSeconds: 1
  containers:
  - {name: main, image: $BUSYBOX, command: [sh, -c, 'echo first; i=0; while :; do i=\$((i+1)); echo "main \$i"; sleep 1; done']}
  - {name: other, image: $BUSYBOX, command: [sh, -c, 'echo first; i=0; while :; do i=\$((i+1)); echo "other \$i"; sleep 1; done']}
YAML
  ready talks
  sleep 2
  local name out
  for name in main other; do
    out=$(timeout 8 kubectl -n "$NS" attach talks -c $name 2>/dev/null || true)
    has "^$name " <<<"$out" || fail "nothing came from $name"
    ! has first <<<"$out" || fail "attach to $name gave what was written before"
  done
}

suite debug debug_machine_again debug_input debug_terminal run_input attach sysctls sysctls_machine_again sysctls_fork sysctls_unsafe
