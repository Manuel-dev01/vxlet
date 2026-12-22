#!/usr/bin/env bash
# Removes the k3s server that k3s-up.sh made: its public port, machine and disks.
#
#   deploy/k3s-down.sh [--cluster dev] [--keep-data] [--yes]
#
# It touches only objects labelled vxlet.dev/cluster=<cluster> and
# vxlet.dev/role=k3s, lists them, and asks first unless --yes is given.
# --keep-data leaves the data disk, so that the next k3s-up.sh carries on with the
# same Kubernetes state. The pod network stays either way: pods are on it too.
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=lib.sh
. "$here/lib.sh"

cluster=dev keep_data=no yes=no
while [ $# -gt 0 ]; do
  case $1 in
    --cluster) need_value "$1" "$@"; cluster=$2; shift 2 ;;
    --keep-data) keep_data=yes; shift ;;
    --yes) yes=yes; shift ;;
    -h | --help) sed -n '2,/^set /{/^set /d;s/^# \{0,1\}//;p}' "$0"; exit 0 ;;
    *) die "unknown word: $1 (see --help)" ;;
  esac
done
need_name "$cluster"
need_tools vx jq timeout
need_virtax

ports=$(ours port "$cluster" k3s)
machines=$(ours machine "$cluster" k3s)
disks=$(ours disk "$cluster" k3s)
if [ $keep_data = yes ]; then
  disks=$(jq -c --arg name "k3s-data-$cluster" 'map(select(.name != $name))' <<<"$disks")
fi

listed=$(jq -rn --argjson ports "$ports" --argjson machines "$machines" --argjson disks "$disks" '
  ($ports[] | "port     \(.id)  \(.name // "-")  \(.address):\(.port)"),
  ($machines[] | "machine  \(.id)  \(.name // "-")  \(.phase)"),
  ($disks[] | "disk     \(.id)  \(.name // "-")")')
if [ -z "$listed" ]; then
  say "nothing to remove: no k3s object of the cluster $cluster"
  exit 0
fi
say "to remove, for the cluster $cluster:"
say "$listed"
if [ $yes = no ]; then
  [ -t 0 ] || die "nobody is there to ask: give --yes to remove them"
  [ $keep_data = yes ] || say "the data disk holds all of the Kubernetes state (--keep-data leaves it)"
  read -r -p "Remove them for good? [y/N] " answer
  case $answer in y | Y | yes) ;; *) die "nothing was removed" ;; esac
fi

for id in $(jq -r '.[].id' <<<"$ports"); do
  vx port release "$id" >&2
done
for id in $(jq -r '.[].id' <<<"$machines"); do
  # A machine that is stopped already refuses to stop, and that is fine. Any other
  # reason shows at the remove, which takes no running machine.
  timeout 120 vx machine stop "$id" --wait >&2 || true
  vx machine remove "$id" >&2
done
for id in $(jq -r '.[].id' <<<"$disks"); do
  # The worker lets a disk go a moment after its machine is gone.
  tries=0
  until vx disk remove "$id" >&2; do
    tries=$((tries + 1))
    [ $tries -lt 15 ] || die "the disk $id could not be removed: see above, then run this again"
    sleep 2
  done
done
say "removed. A kubeconfig that k3s-up.sh wrote is still there and reaches nothing now"
