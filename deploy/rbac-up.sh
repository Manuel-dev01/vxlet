#!/usr/bin/env bash
# Gives vxlet an account of its own in Kubernetes, with the rights in rbac.yaml and no
# more, and writes a kubeconfig for it.
#
#   deploy/rbac-up.sh [--cluster dev] [--kubeconfig FILE] [--to FILE] [--renew]
#
# --kubeconfig is the admin's ($KUBECONFIG, or what k3s-up.sh wrote). --to is what this
# writes: ~/.kube/config-vxlet-<cluster>-service, with mode 600. It holds a token that
# does not run out, so it is never printed, and never written into a git repository.
# --renew makes a new token. The old one is good for nothing from then on, so restart
# vxlet with the new file.
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=lib.sh
. "$here/lib.sh"

cluster=dev admin="" to="" renew=no
while [ $# -gt 0 ]; do
  case $1 in
    --cluster) need_value "$1" "$@"; cluster=$2; shift 2 ;;
    --kubeconfig) need_value "$1" "$@"; admin=$2; shift 2 ;;
    --to) need_value "$1" "$@"; to=$2; shift 2 ;;
    --renew) renew=yes; shift ;;
    -h | --help) sed -n '2,/^set /{/^set /d;s/^# \{0,1\}//;p}' "$0"; exit 0 ;;
    *) die "unknown word: $1 (see --help)" ;;
  esac
done
need_name "$cluster"
need_tools kubectl jq
admin=${admin:-${KUBECONFIG:-$HOME/.kube/config-vxlet-$cluster}}
[ -r "$admin" ] || die "cannot read the admin's kubeconfig $admin: give --kubeconfig"
to=${to:-$HOME/.kube/config-vxlet-$cluster-service}

mkdir -p "$(dirname "$to")"
folder=$(cd "$(dirname "$to")" && pwd)
to=$folder/$(basename "$to")
if git -C "$folder" rev-parse --is-inside-work-tree >/dev/null 2>&1; then
  die "$folder is inside a git repository: give --to a place outside it"
fi
[ ! "$to" -ef "$admin" ] || die "$to is the admin's kubeconfig: give --to another file"

as_admin() { kubectl --kubeconfig "$admin" --request-timeout=20s "$@"; }

as_admin apply -f "$here/rbac.yaml" >&2

[ $renew = no ] || as_admin --namespace vxlet-system delete secret vxlet-token --ignore-not-found >&2
# A token of this kind is good until its Secret is deleted. One with an end would need
# somebody to renew it, or vxlet would stand still one day.
as_admin apply -f - >&2 <<'END'
apiVersion: v1
kind: Secret
metadata:
  name: vxlet-token
  namespace: vxlet-system
  annotations: {kubernetes.io/service-account.name: vxlet}
type: kubernetes.io/service-account-token
END
deadline=$((SECONDS + 30))
until as_admin --namespace vxlet-system get secret vxlet-token -o json | jq -e '.data.token' >/dev/null; do
  [ $SECONDS -lt $deadline ] ||
    die "Kubernetes put no token into the Secret vxlet-system/vxlet-token in 30 s: does its controller manager run?"
  sleep 1
done

# The token goes through pipes alone: an argument could be seen by every user of this host.
umask 077
draft=$(mktemp "$to.XXXXXX")
trap 'rm -f "$draft"' EXIT
{
  as_admin config view --raw --minify --flatten -o json | jq '{cluster: .clusters[0].cluster}'
  as_admin --namespace vxlet-system get secret vxlet-token -o json | jq '{token: (.data.token | @base64d)}'
} | jq -s 'add | if .cluster.server == null or (.token // "") == "" then error("no server or no token") else {
    apiVersion: "v1", kind: "Config", "current-context": "vxlet",
    clusters: [{name: "vxlet", cluster: .cluster}],
    users: [{name: "vxlet", user: {token: .token}}],
    contexts: [{name: "vxlet", context: {cluster: "vxlet", user: "vxlet"}}]
  } end' >"$draft"
chmod 600 "$draft"

# A new token can take a moment until the API server knows it.
deadline=$((SECONDS + 30))
until [ "$(kubectl --kubeconfig "$draft" --request-timeout=5s auth can-i patch pods --subresource=status --all-namespaces 2>/dev/null)" = yes ]; do
  [ $SECONDS -lt $deadline ] || die "the new account may not write the status of pods: see kubectl describe clusterrole vxlet"
  sleep 1
done
mv -f "$draft" "$to"

say "the kubeconfig for vxlet is $to (mode 600)"
say "put it into /etc/vxlet/env as KUBECONFIG and restart vxlet. Keep the admin's for yourself"
