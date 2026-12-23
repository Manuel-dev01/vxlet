#!/usr/bin/env bash
# Makes the model server's boot disk without a registry: it follows demo/model-server/Containerfile inside a virtax
# machine, stops it, and prints the id of its boot disk. A worker fetches only published images, so this is the way
# to measure before the image is published.
#
#   RUN=s2-1223 bench/s2/build-disk.sh
#   npx tsx s2.ts prepare --image-disk dsk_... --command "python /app/server.py"
#
# The disk carries the labels vxlet.dev/s2-build and vxlet.dev/cluster and not the run's, so `s2.ts clean` leaves it.
set -euo pipefail
case ${1:-} in -h | --help) sed -n '2,/^set /{/^set /d;s/^# \{0,1\}//;p}' "$0"; exit 0 ;; esac
app=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../demo/model-server" && pwd)
exec </dev/null
say() { echo "$*" >&2; }
labels=(--label vxlet.dev/cluster=dev --label "vxlet.dev/s2-build=${RUN:?a run id}")

base=$(sed -n 's/^FROM //p' "$app/Containerfile")
net=$(vx network list --json | jq -r '.networks[] | select(.name == "vxlet-dev").id')
disk=$(vx disk from-image "$base" --name "model-$RUN" "${labels[@]}" --json | jq -r .id)
vx disk wait "$disk" >&2
m=$(vx machine create "$disk" --name "build-$RUN" "${labels[@]}" --cpus 4 --memory 3G --net "eth0=$net" --json \
  --command sleep -- infinity | jq -r .id)
vx machine wait "$m" running >/dev/null
# The disk is kept for a look when a step fails. The machine is not.
trap 'vx machine stop "$m" --force --wait >/dev/null 2>&1; vx machine remove "$m" >/dev/null 2>&1' EXIT
run() { say "+ ${1:0:90}"; vx machine exec "$m" --cwd /app -- sh -ec "$1" >&2; }

vx machine exec "$m" -- mkdir -p /app
vx machine fs write "$m" /app/requirements.txt --input "$app/requirements.txt" >&2
vx machine fs write "$m" /app/server.py --input "$app/server.py" >&2
# The steps are the Containerfile's own, read from it, so that the two cannot differ.
python3 - "$app/Containerfile" <<'PY' >"${TMPDIR:-/tmp}/s2-steps-$RUN"
import re, sys
text = re.sub(r"\\\n", "", open(sys.argv[1]).read())
env = {}
for line in text.splitlines():
    if line.startswith("ENV "):
        env.update(p.split("=", 1) for p in line[4:].split())
    elif line.startswith("RUN "):
        print(" ".join(f"{k}={v}" for k, v in env.items()) and "export " + " ".join(f"{k}={v}" for k, v in env.items()) + "; " or "", line[4:], sep="")
PY
while IFS= read -r step <&3; do run "$step"; done 3<"${TMPDIR:-/tmp}/s2-steps-$RUN"
rm -f "${TMPDIR:-/tmp}/s2-steps-$RUN"
vx machine exec "$m" -- sync
vx machine stop "$m" --wait >&2
vx machine remove "$m" >&2
trap - EXIT
echo "$disk"
