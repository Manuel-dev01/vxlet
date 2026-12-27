#!/usr/bin/env bash
# The part of Kubernetes' own conformance tests that is about pods, Services, DNS, ConfigMaps, Secrets and volumes that
# hold them. Three areas run side by side, in about half an hour on a small server.
#   KUBECONFIG=~/.kube/config-vxlet-dev E2E_TEST=~/e2e.test test/e2e/conformance.sh [AREA ...]
# AREA is node, network or storage. FOCUS, a regular expression, runs the tests that it matches in place of the areas.
# e2e.test is in https://dl.k8s.io/v1.37.4/kubernetes-test-linux-amd64.tar.gz; take the version of the cluster.
# The reports are in $RESULTS/conformance. The exit code is 1 when a test failed.
set -euo pipefail
tests=${E2E_TEST:?where e2e.test is}
out=$(realpath -m "${RESULTS:-results/e2e}/conformance")
[ -x "$tests" ] || { echo "$tests is not a program" >&2; exit 2; }
mkdir -p "$out"

# Left out: tests that disturb others or the node, the slow ones, and what vxlet refuses by design (docs/mapping.md).
skip='\[Serial\]|\[Disruptive\]|\[Slow\]|NodePort|LoadBalancer|HostPort|hostNetwork|privileged|\[Feature:'

run() { # NAME PATTERN
  local code=0
  "$tests" --provider=skeleton --ginkgo.v --ginkgo.no-color --ginkgo.timeout=3h --ginkgo.focus="$2" --ginkgo.skip="$skip" \
    --report-dir="$out/$1" >"$out/$1.log" 2>&1 || code=$?
  # All in one write, since others print too.
  printf '%s\n' "== $1 (exit code $code)
$(grep -E '^Ran |^ *\[FAIL\]' "$out/$1.log" | sort -u | cut -c1-240)"
  return $code
}

if [ -n "${FOCUS:-}" ]; then
  run focus "$FOCUS"
  exit
fi
[ $# -gt 0 ] || set -- node network storage
runs=() failed=0
for area in "$@"; do
  case $area in
    node) of='sig-node\] (Pods|Container|Downward API|ConfigMap|Secrets|Variable Expansion|Probing|Kubelet|Sysctls|Ephemeral Containers)' ;;
    network) of='sig-network\] (Services|DNS)' ;;
    storage) of='sig-storage\] (ConfigMap|Secrets|Projected|Downward API|EmptyDir)' ;;
    *) echo "unknown area: $area" >&2; exit 2 ;;
  esac
  run "$area" "\\[$of.*\\[Conformance\\]" &
  runs+=($!)
done
for one in "${runs[@]}"; do wait "$one" || failed=1; done
exit $failed
