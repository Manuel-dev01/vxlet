#!/usr/bin/env bash
# points.sh POINTS OUT [SIZE...]: the scale figures by fork over many ready-points. Each point comes of a new first replica
# of the model server, and has one run of each size (2, 10 and 50 when none is given).
#
#   bench/points.sh 8 bench/results/$RUN
#
# With PRIME=before-ready or PRIME=after-ready each fork answers a request of its own first: vxlet.dev/prime, as in
# demo/model-server/deploy.yaml.
set -euo pipefail
[ $# -ge 2 ] || { sed -n '2,8s/^# \{0,1\}//p' "$0"; exit 2; }
cd "$(dirname "$0")/.."
points=$1 out=$2
shift 2
[ $# -gt 0 ] || set -- 2 10 50
name=model-points
as=(-e "s/model-server\$/$name/")
[ -z "${PRIME:-}" ] || as+=(-e "s|^\( *\)# vxlet.dev/prime: |\1vxlet.dev/prime-when: $PRIME\n&|" -e "s|# vxlet.dev/prime: |vxlet.dev/prime: |")
kubectl get deployment "$name" >/dev/null 2>&1 && { echo "there is a Deployment $name already" >&2; exit 1; }
bench=$(mktemp)
clean() { kubectl delete deployment,service "$name" --ignore-not-found >/dev/null; kubectl wait --for=delete pod -l "app=$name" --timeout=120s >/dev/null 2>&1 || true; }
trap 'clean; rm -f "$bench"' EXIT
go build -o "$bench" ./bench
for ((point = 1; point <= points; point++)); do
  sed "${as[@]}" demo/model-server/deploy.yaml | kubectl apply -f - >/dev/null
  kubectl rollout status "deployment/$name" --timeout=600s >/dev/null
  for to in "$@"; do "$bench" scale --deploy "$name" --to "$to" --runs 1 --out "$out" >/dev/null; done
  echo "point $point of $points is measured"
  clean
done
"$bench" figures "$out"
