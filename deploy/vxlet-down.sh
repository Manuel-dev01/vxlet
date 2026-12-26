#!/usr/bin/env bash
# Removes all that vxlet and k3s-up.sh made on virtax for one cluster: machines,
# ready-points, disks (images, volumes, snapshots, k3s), secrets, ports, the network.
#
#   deploy/vxlet-down.sh [--cluster dev] [--yes]
#
# It touches only objects labelled vxlet.dev/cluster=<cluster>, lists them, and asks
# first unless --yes is given. Stop vxlet before: it would make some of them again.
# virtax itself stays, with the two services of cluster.toml.
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=lib.sh
. "$here/lib.sh"

cluster=dev yes=no
while [ $# -gt 0 ]; do
  case $1 in
    --cluster) need_value "$1" "$@"; cluster=$2; shift 2 ;;
    --yes) yes=yes; shift ;;
    -h | --help) sed -n '2,/^set /{/^set /d;s/^# \{0,1\}//;p}' "$0"; exit 0 ;;
    *) die "unknown word: $1 (see --help)" ;;
  esac
done
need_name "$cluster"
need_tools vx jq timeout pgrep
need_virtax
if pgrep -f '(^|/)vxlet up( |$)' >/dev/null; then
  die "vxlet still runs here: stop it first (sudo systemctl disable --now vxlet)"
fi

ports=$(ours port "$cluster" "")
machines=$(ours machine "$cluster" "")
points=$(ours point "$cluster" "")
disks=$(ours disk "$cluster" "")
stores=$(ours "secret store" "$cluster" "")
networks=$(ours network "$cluster" "")

listed=$(for kind in port machine point disk store network; do
  objects=${kind}s
  jq -r --arg kind "$kind" '.[] | "\($kind)\t\(.id)\t\(.name // "-")\t\(.labels["vxlet.dev/role"] // "-")"' <<<"${!objects}"
done)
if [ -z "$listed" ]; then
  say "nothing to remove: no object of the cluster $cluster"
  exit 0
fi
say "to remove, for the cluster $cluster:"
say "$listed"
if [ $yes = no ]; then
  [ -t 0 ] || die "nobody is there to ask: give --yes to remove them"
  say "volumes, their snapshots and all of the Kubernetes state go with them"
  read -r -p "Remove them for good? [y/N] " answer
  case $answer in y | Y | yes) ;; *) die "nothing was removed" ;; esac
fi

remove_ports "$ports"
remove_machines "$machines"
for id in $(jq -r '.[].id' <<<"$points"); do vx point remove "$id" >&2; done
remove_disks "$disks"
for id in $(jq -r '.[].id' <<<"$stores"); do vx secret store remove "$id" >&2; done
for id in $(jq -r '.[].id' <<<"$networks"); do vx network remove "$id" >&2; done
say "removed. The kubeconfig that k3s-up.sh wrote is still there and reaches nothing now"
