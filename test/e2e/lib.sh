# Shared by the scripts beside it, which source it. It runs nothing by itself.
# shellcheck shell=bash
#
# A test is a function case_<name>. It runs in a shell of its own that ends at the first command that fails, and
# then the test has failed. Every script works in a namespace of its own and removes it at the end.

set -euo pipefail

SUITE=$(basename "$0" .sh)
RUN=${RUN:-$(date +%m%d-%H%M%S)}
NS=vxlet-e2e-$SUITE-$RUN
CLUSTER=${CLUSTER:-dev}
NODE=${NODE:-virtax-amd64}
BUSYBOX=${BUSYBOX:-docker.io/library/busybox:1.37}
NGINX=${NGINX:-docker.io/library/nginx:1.29-alpine}
CURL=${CURL:-docker.io/curlimages/curl:8.16.0}
RESULTS=${RESULTS:-results/e2e/$RUN}
WORK=$(mktemp -d)
FAILED=0
export NS BUSYBOX NGINX CURL WORK

k() { kubectl -n "$NS" "$@"; }

# fail WHY: ends the test. The last line that a test writes is the reason that is shown.
fail() { echo "$*"; exit 1; }

# has PATTERN: as grep -q, but it reads to the end, so that what writes to it is not cut off and fails.
has() { grep "$@" >/dev/null; }

# eventually SECONDS COMMAND...: runs the command until it succeeds, once a half second.
eventually() {
  local seconds=$1 end=$((SECONDS + $1))
  shift
  until "$@"; do
    [ $SECONDS -lt $end ] || fail "not within $seconds s: $*"
    sleep 0.5
  done
}

# says TEXT POD [CONTAINER]: waits until the log is TEXT, with its lines joined by spaces. A container runs before its first
# command has written anything, so a log that is read at once can be empty.
says() {
  local want=$1 end=$((SECONDS + 15)) got
  shift
  until got=$(k logs "$1" ${2:+-c "$2"} | xargs) && [ "$got" = "$want" ]; do
    [ $SECONDS -lt $end ] || fail "the log of $* is \"$got\", want \"$want\""
    sleep 0.5
  done
}

# same WANT GOT WHAT
same() { [ "$1" = "$2" ] || fail "$3 is \"$2\", want \"$1\""; }

# ready NAME [SECONDS]: waits for a pod.
ready() { k wait --for=condition=Ready "pod/$1" --timeout="${2:-120}s" >/dev/null || fail "$1 is not ready: $(k get pod "$1" -o jsonpath='{.status}')"; }

# rolled DEPLOYMENT [SECONDS]
rolled() { k rollout status "deployment/$1" --timeout="${2:-180}s" >/dev/null || fail "$1 is not rolled out: $(k get pods -l "app=$1" -o wide)"; }

# of POD JSONPATH
of() { k get pod "$1" -o "jsonpath=$2"; }

# sleeper NAME [MORE]: a pod that does nothing. MORE is YAML for its container, two spaces deep.
sleeper() {
  k apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata: {name: $1, labels: {app: $1}}
spec:
  terminationGracePeriodSeconds: 1
  containers:
  - name: main
    image: $BUSYBOX
    command: [sleep, infinity]
${2:-}
YAML
}

# has_event KIND/NAME REASON
has_event() {
  k get events --field-selector "involvedObject.kind=${1%%/*},involvedObject.name=${1#*/},reason=$2" -o name | has .
}

gone() { ! k get "$1" >/dev/null 2>&1; }

# leaks: what virtax still has of the namespace. Without vx nobody can say.
leaks() {
  local kind answer
  for kind in machine disk point port; do
    answer=$(vx "$kind" list --label "vxlet.dev/namespace=$NS" --json) || return 1
    jq -r --arg kind "$kind" --arg ns "$NS" '.[$kind + "s"][] | select(.labels["vxlet.dev/namespace"] == $ns) | "\($kind) \(.name) \(.id)"' <<<"$answer" || return 1
  done
}

# A ready-point stays on purpose until its ReplicaSet has been missing for five minutes, and a sweep
# comes once a minute. All else has to be gone in 90 s.
case_nothing_left() {
  kubectl delete namespace "$NS" --timeout=180s >/dev/null || fail "the namespace does not go: $(k get pods -o name | xargs)"
  local left soon=$((SECONDS + 90)) late=$((SECONDS + 450))
  while left=$(leaks) || fail "vx does not answer"; [ -n "$left" ]; do
    [ $SECONDS -lt $late ] || fail "450 s after the namespace virtax still has: $(xargs <<<"$left")"
    if [ $SECONDS -ge $soon ] && grep -qv '^point rp-' <<<"$left"; then
      fail "90 s after the namespace virtax still has: $(grep -v '^point rp-' <<<"$left" | xargs)"
    fi
    sleep 2
  done
}

# try NAME: runs one test and says how it went.
try() {
  local name=$1 log=$WORK/$1.log began=$SECONDS code=0
  set +e
  (set -Eeuo pipefail; trap 'echo "this failed: $BASH_COMMAND" >&2' ERR; "case_$name") >"$log" 2>&1
  code=$?
  set -e
  if [ $code -eq 0 ]; then
    result "ok $name $((SECONDS - began))"
  elif [ $code -eq 77 ]; then
    result "skip $name $(tail -n 1 "$log")"
  else
    FAILED=$((FAILED + 1))
    result "FAIL $name $(tail -n 1 "$log")"
    mkdir -p "$RESULTS"
    { cat "$log"; echo; k get pods -o wide; k get events --sort-by=.lastTimestamp | tail -n 40; } >"$RESULTS/$SUITE-$name.log" 2>&1 || true
  fi
}

# skip WHY: ends a test that cannot be made here.
skip() { echo "$*"; exit 77; }

result() {
  mkdir -p "$RESULTS"
  printf '%s\n' "$1" | tee -a "$RESULTS/$SUITE.txt"
}

# suite NAME...: runs these tests, or those of them that ONLY names.
suite() {
  local tool name
  for tool in kubectl jq curl; do command -v "$tool" >/dev/null || { echo "$tool is not installed" >&2; exit 2; }; done
  kubectl get node "$NODE" >/dev/null || exit 2
  trap 'rm -rf "$WORK"' EXIT
  kubectl create namespace "$NS" >/dev/null
  trap 'kubectl delete namespace "$NS" --wait=false --ignore-not-found >/dev/null 2>&1; rm -rf "$WORK"' EXIT
  eventually 30 k get serviceaccount default >/dev/null 2>&1
  for name in "$@"; do
    [ -z "${ONLY:-}" ] || [[ " $ONLY " == *" $name "* ]] || continue
    try "$name"
    # Each pod holds a machine's memory. A small server has no room for those of all cases at once.
    [ -z "${EACH_ALONE:-}" ] || k delete deployments,statefulsets,jobs,pods --all --wait=false >/dev/null 2>&1
  done
  if command -v vx >/dev/null; then try nothing_left; else result "skip nothing_left vx is not installed here"; fi
  [ $FAILED -eq 0 ] || { echo "$FAILED failed; more in $RESULTS" >&2; exit 1; }
}
