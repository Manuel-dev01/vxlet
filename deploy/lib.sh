# Shared by the scripts beside it, which source it. It runs nothing by itself.
# shellcheck shell=bash

say() { printf '%s\n' "$*" >&2; }
die() { printf '%s: %s\n' "${0##*/}" "$*" >&2; exit 1; }

need_tools() {
  local tool missing=()
  for tool in "$@"; do command -v "$tool" >/dev/null || missing+=("$tool"); done
  [ ${#missing[@]} -eq 0 ] || die "not installed: ${missing[*]} (deploy/README.md, step 1)"
}

# need_value FLAG "$@": stops when a flag is the last word and its value is missing.
need_value() { [ $# -ge 3 ] || die "$1 needs a value"; }

# A name goes into labels and names, so it is kept to what both surely take.
need_name() {
  [[ $1 =~ ^[a-z0-9]([a-z0-9-]{0,38}[a-z0-9])?$ ]] ||
    die "\"$1\" is no cluster name: use small letters, digits and dashes, 40 at most"
}

need_virtax() {
  [ -n "${VIRTAX_API:-}" ] || die "VIRTAX_API is not set: export VIRTAX_API=<server address>"
  [ -n "${VIRTAX_API_KEY:-}" ] ||
    die "VIRTAX_API_KEY is not set: it is in .virtax-state/api-key beside cluster.toml"
  local why
  why=$(vx cluster version --json 2>&1 >/dev/null) ||
    die "virtax does not answer at VIRTAX_API=$VIRTAX_API: ${why:-no reason given}"
}

# The address of the card the server's own traffic leaves by.
server_address() { ip -4 route get 1.1.1.1 2>/dev/null | sed -n 's/.* src \([0-9.]*\).*/\1/p'; }

# ours KIND CLUSTER ROLE: the objects of a kind (machine, disk, port, point, network,
# "secret store") with both labels, as a JSON array. An empty role takes any. The labels are read again from
# the answer, so nothing rests on how vx joins two --label flags.
ours() {
  local kind=$1 cluster=$2 role=$3 answer command
  read -ra command <<<"$kind"
  local filter=(--label "vxlet.dev/cluster=$cluster")
  [ -z "$role" ] || filter+=(--label "vxlet.dev/role=$role")
  answer=$(vx "${command[@]}" list "${filter[@]}" --json) || die "vx $kind list failed"
  jq -ce --arg kind "${kind##* }s" --arg cluster "$cluster" --arg role "$role" '
    if (.[$kind] | type) != "array" then error("vx \($kind): no list under .\($kind) in the answer") else .[$kind] end
    | map(select(.labels["vxlet.dev/cluster"] == $cluster
                 and ($role == "" or .labels["vxlet.dev/role"] == $role)))' <<<"$answer" ||
    die "cannot read the answer of vx $kind list --json: this vx prints another shape than the 0.1.18 docs"
}

# one_id NAME: reads such an array and prints the id of the object of that name, or
# nothing. Names are not unique in virtax, so two are an error and not a guess.
one_id() {
  local found
  found=$(jq -r --arg name "$1" '.[] | select(.name == $name) | .id')
  [ "$(grep -c . <<<"$found")" -le 1 ] || die "more than one object is named $1: remove the extra one"
  printf '%s' "$found"
}

# made ID WHAT: stops unless ID looks like something virtax made.
made() { [[ $1 =~ ^[a-z]{3}_[A-Za-z0-9]+$ ]] || die "no id came back for $2"; }

wait_disk() { # ID NAME
  timeout 600 vx disk wait "$1" >&2 ||
    die "the disk $2 is not ready. vx disk get $1 says why. If it failed, remove it (vx disk remove $1) and run this again"
}

# Each of these takes an array from ours, and removes what is in it.
remove_ports() {
  local id
  for id in $(jq -r '.[].id' <<<"$1"); do vx port release "$id" >&2; done
}

remove_machines() {
  local id
  for id in $(jq -r '.[].id' <<<"$1"); do
    # A machine that is stopped already refuses to stop, and that is fine. Any other
    # reason shows at the remove, which takes no running machine.
    timeout 120 vx machine stop "$id" --wait >&2 || true
    vx machine remove "$id" >&2
  done
}

remove_disks() {
  local id tries
  for id in $(jq -r '.[].id' <<<"$1"); do
    # The worker lets a disk go a moment after its machine is gone.
    tries=0
    until vx disk remove "$id" >&2; do
      tries=$((tries + 1))
      [ $tries -lt 15 ] || die "the disk $id could not be removed: see above, then run this again"
      sleep 2
    done
  done
}
