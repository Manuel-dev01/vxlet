#!/usr/bin/env bash
# A container is started again inside its machine, as a kubelet starts a container again and not its pod: what is the
# pod's stays, such as a volume in memory and the address, and what was the container's own in memory is gone.
#
#   test/e2e/restart.sh            ONLY="probe" test/e2e/restart.sh
# shellcheck disable=SC2016 # the scripts in quotes are for the pods
source "$(dirname "$0")/lib.sh"

# script NAME POLICY SCRIPT [MORE]: a pod whose container runs a script. /cache is a volume in memory, and /tmp/kept one
# inside of the container's own /tmp. MORE is YAML for the container, two spaces deep.
script() {
  k apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata: {name: $1}
spec:
  restartPolicy: $2
  terminationGracePeriodSeconds: 5
  volumes:
  - {name: cache, emptyDir: {medium: Memory}}
  - {name: kept, emptyDir: {}}
  containers:
  - name: main
    image: $BUSYBOX
    command: [sh, -c, '$3']
    volumeMounts: [{name: cache, mountPath: /cache}, {name: kept, mountPath: /tmp/kept}]
${4:-}
YAML
}

restarted() { [ "$(of "$1" '{.status.containerStatuses[0].restartCount}')" = "$2" ]; }
phase() { eventually 90 sh -c '[ "$(kubectl -n "$NS" get pod "$0" -o "jsonpath={.status.phase}")" = "$1" ]' "$1" "$2"; }

# what a machine that was started again would have others of
machine() { echo "$(of "$1" '{.status.containerStatuses[0].containerID} {.status.podIP}') $(k exec "$1" -- cat /proc/sys/kernel/random/boot_id)"; }

# Each run says which one it is, and what it finds of the one before. It leaves files and a process that nobody waits for.
RUNS='echo run >>/cache/runs; n=$(wc -l </cache/runs); echo "run" $n "sees" $(ls -d /tmp/mine /run/mine /tmp/kept/x /dev/shm/x 2>/dev/null);
  touch /tmp/mine /run/mine /tmp/kept/x /dev/shm/x; setsid sleep 4242 & '

# The policy is OnFailure and the command ends well when it is told to: after a probe it is started again all the same.
case_probe() {
  script probed OnFailure "$RUNS trap \"exit 0\" TERM; while :; do sleep 0.2; done" \
    "    livenessProbe: {exec: {command: [test, '!', -e, /tmp/dead]}, periodSeconds: 1, failureThreshold: 1}"
  ready probed
  local before
  before=$(machine probed)
  k exec probed -- touch /tmp/dead || true
  eventually 60 restarted probed 1
  ready probed
  same "$before" "$(machine probed)" "the machine, its address and its boot"
  same "run 2 sees /dev/shm/x /tmp/kept/x" "$(k logs probed | tail -n 1)" "the log of the second run"
  same "run 1 sees" "$(k logs probed --previous | xargs)" "the log of the run before"
  same 1 "$(k exec probed -- sh -c 'ps | grep -c "[s]leep 4242$"')" "the number of processes that were left running"
  same "0 Completed" "$(of probed '{.status.containerStatuses[0].lastState.terminated.exitCode} {.status.containerStatuses[0].lastState.terminated.reason}')" "the end of the run before"
  has_event Pod/probed Killing || fail "no event says that it was killed"
  sleep 5
  same 1 "$(of probed '{.status.containerStatuses[0].restartCount}')" "the restarts a while later"
}

# It takes no notice of TERM, so it is killed, and waits before its second restart.
case_probe_kills() {
  script deaf Always 'echo run >>/cache/runs; trap "" TERM; while :; do sleep 0.2; done' \
    "    livenessProbe: {exec: {command: [test, '!', -e, /tmp/dead]}, periodSeconds: 1, failureThreshold: 1, terminationGracePeriodSeconds: 2}"
  ready deaf
  local before
  before=$(machine deaf)
  k exec deaf -- touch /tmp/dead || true
  eventually 60 restarted deaf 1
  same 137 "$(of deaf '{.status.containerStatuses[0].lastState.terminated.exitCode}')" "the exit code"
  ready deaf
  k exec deaf -- touch /tmp/dead || true
  eventually 30 sh -c '[ "$(kubectl -n "$NS" get pod deaf -o "jsonpath={.status.containerStatuses[0].state.waiting.reason}")" = CrashLoopBackOff ]'
  same False "$(of deaf '{.status.conditions[?(@.type=="Ready")].status}')" "Ready while it waits"
  eventually 60 restarted deaf 2
  ready deaf
  same "$before" "$(machine deaf)" "the machine, its address and its boot"
}

case_exit() {
  script ends OnFailure "$RUNS"' [ $n = 2 ] || exit 3; ps | grep -c "[s]leep 4242$"'
  phase ends Succeeded
  same 1 "$(of ends '{.status.containerStatuses[0].restartCount}')" "the restarts"
  same "run 2 sees /dev/shm/x /tmp/kept/x 1" "$(k logs ends | tail -n 2 | xargs)" "the log of the second run, with the number of processes left running"
  same "3 Error" "$(of ends '{.status.containerStatuses[0].lastState.terminated.exitCode} {.status.containerStatuses[0].lastState.terminated.reason}')" "the end of the run before"
}

case_post_start() {
  script greets Always 'echo run >>/cache/runs; exec sleep infinity' \
    "    lifecycle: {postStart: {exec: {command: [sh, -c, 'test -e /cache/greeted || { touch /cache/greeted; exit 1; }']}}}"
  eventually 90 restarted greets 1
  ready greets
  same 2 "$(k exec greets -- sh -c 'wc -l </cache/runs')" "the runs that the volume in memory knows of"
}

case_never() {
  script once Never 'touch /tmp/dead; exec sleep infinity' \
    "    livenessProbe: {exec: {command: [test, '!', -e, /tmp/dead]}, periodSeconds: 1, failureThreshold: 1}"
  phase once Failed
  same 0 "$(of once '{.status.containerStatuses[0].restartCount}')" "the restarts"
}

EACH_ALONE=1 # no case needs the pods of another
suite probe probe_kills exit post_start never
