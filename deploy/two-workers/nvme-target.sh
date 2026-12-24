#!/usr/bin/env bash
# Shares a file of this server as an NVMe over TCP volume, with the kernel's own target (nvmet). Two or more virtax
# workers can then have it as their pool, which live moves need. For trials: the volume is on one disk of one server,
# nothing is encrypted, and the sharing ends with a reboot (the file stays; run this again).
#
#   deploy/two-workers/nvme-target.sh up --at ADDRESS --host NQN [--host NQN ...]
#                                        [--size 200G] [--file /var/lib/vxlet-pool.img] [--port 4420]
#   deploy/two-workers/nvme-target.sh down [--file FILE --remove-file]
#
# The file is sparse. Each worker takes pieces of 64 GiB of the volume, so two need 128 GiB or more.
# ADDRESS is this server's on the private network, and each NQN is a worker's host_nqn in cluster.toml: no other
# host is let in. `up` prints the subsystem and the nguid that cluster.toml asks for.
set -euo pipefail
. "$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/lib.sh"

nqn=nqn.2026-12.dev.vxlet:pool
root=${NVMET_ROOT:-/sys/kernel/config/nvmet}
do=${1:-} at="" size=200G file=/var/lib/vxlet-pool.img port=4420 remove="" hosts=()
[ $# -eq 0 ] || shift
while [ $# -gt 0 ]; do
  case $1 in
    --at) need_value "$1" "$@"; at=$2; shift 2 ;;
    --host) need_value "$1" "$@"; hosts+=("$2"); shift 2 ;;
    --size) need_value "$1" "$@"; size=$2; shift 2 ;;
    --file) need_value "$1" "$@"; file=$2; shift 2 ;;
    --port) need_value "$1" "$@"; port=$2; shift 2 ;;
    --remove-file) remove=yes; shift ;;
    *) die "unknown word: $1" ;;
  esac
done
subsystem=$root/subsystems/$nqn
space=$subsystem/namespaces/1
portal=$root/ports/$port

put() { sudo tee "$2" >/dev/null <<<"$1" || die "the kernel does not take \"$1\" for $2"; }

down() {
  sudo test -d "$root" || return 0
  local link
  # Whichever port an earlier run was given.
  for link in $(sudo find "$root/ports" -name "$nqn" -type l); do
    sudo rm "$link"
    sudo rmdir "${link%/subsystems/*}"
  done
  if sudo test -d "$subsystem"; then
    sudo find "$subsystem/allowed_hosts" -type l -delete
    if sudo test -d "$space"; then put 0 "$space/enable"; sudo rmdir "$space"; fi
    sudo rmdir "$subsystem"
  fi
}

case $do in
  up)
    [[ $at =~ ^[0-9]+(\.[0-9]+){3}$ ]] || die "--at needs this server's address on the private network"
    [ ${#hosts[@]} -gt 0 ] || die "give each worker's host_nqn with --host"
    sudo modprobe -a nvmet nvmet-tcp
    down
    sudo test -e "$file" || { sudo truncate -s "$size" "$file" && sudo chmod 600 "$file"; }
    # The same file has the same nguid each time, so that the workers know it again.
    nguid=$(printf 'vxlet %s %s' "$(cat /etc/machine-id)" "$file" | sha256sum | cut -c1-32)
    nguid=$(sed 's/^\(.\{8\}\)\(.\{4\}\)\(.\{4\}\)\(.\{4\}\)/\1-\2-\3-\4-/' <<<"$nguid")
    sudo mkdir "$subsystem"
    put 0 "$subsystem/attr_allow_any_host"
    for host in "${hosts[@]}"; do
      sudo mkdir -p "$root/hosts/$host"
      sudo ln -s "$root/hosts/$host" "$subsystem/allowed_hosts/$host"
    done
    sudo mkdir "$space"
    put "$file" "$space/device_path"
    put "$nguid" "$space/device_nguid"
    if sudo test -e "$space/resv_enable"; then put 1 "$space/resv_enable"; fi
    put 1 "$space/enable"
    sudo mkdir "$portal"
    put tcp "$portal/addr_trtype"
    put ipv4 "$portal/addr_adrfam"
    put "$at" "$portal/addr_traddr"
    put "$port" "$portal/addr_trsvcid"
    sudo ln -s "$subsystem" "$portal/subsystems/$nqn"
    printf 'paths = ["%s:%s"]\nsubsystem = "%s"\nnguid = "%s"\n' "$at" "$port" "$nqn" "$nguid"
    ;;
  down)
    down
    if [ -n "$remove" ]; then sudo rm -f "$file"; fi
    ;;
  *) sed -n '2,/^set /{/^set /d;s/^# \{0,1\}//;p}' "$0"; [ "$do" = --help ] || [ "$do" = -h ] || exit 2 ;;
esac
