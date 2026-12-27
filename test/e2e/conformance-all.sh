#!/usr/bin/env bash
# All of Kubernetes' own conformance tests, each once: those that can share a cluster side by side, one run for each
# area, and then the serial ones by themselves. About an hour and a quarter with 16 processors and 32 GB.
#   KUBECONFIG=~/.kube/config-two E2E_TEST=~/e2e.test test/e2e/conformance-all.sh
# DRY=1 only lists how many tests each run has. e2e.test: see conformance.sh. Needs python3.
# The reports are in $RESULTS/conformance-all. The exit code is 1 when a test failed: docs/testing.md says which do.
set -euo pipefail
tests=${E2E_TEST:?where e2e.test is}
out=$(realpath -m "${RESULTS:-results/e2e}/conformance-all")
[ -x "$tests" ] || { echo "$tests is not a program" >&2; exit 2; }
[ ! -e "$out" ] || { echo "$out is there already" >&2; exit 2; }
mkdir -p "$out"

run() { # NAME ARGUMENT...
  local name=$1
  shift
  "$tests" --provider=skeleton --ginkgo.v --ginkgo.no-color --ginkgo.timeout=3h --ginkgo.label-filter=Conformance \
    --report-dir="$out/$name" "$@" >"$out/$name.log" 2>&1
}

run plan --ginkgo.dry-run || { tail -n 20 "$out/plan.log" >&2; exit 2; }
python3 - "$out" <<'PYTHON'
import glob, re, sys, xml.etree.ElementTree as xml

out, areas = sys.argv[1], {}


def area(name):
    if re.search(r"\[(Serial|Disruptive)\]", name):
        return "serial"
    for part, found in {"jobs": r"\[sig-apps\] (Cron)?Job", "resize": "Pod InPlace Resize",
                        "ports": "NodePort|HostPort|Granular Checks"}.items():  # the slow ones of the large areas
        if re.search(found, name):
            return part
    return re.match(r"\[sig-([a-z-]+)\]", name)[1]


for case in xml.parse(glob.glob(out + "/plan/*.xml")[0]).getroot().iter("testcase"):
    name = case.get("name")
    if name.startswith("[It] ") and case.get("status") != "skipped":
        areas.setdefault(area(name[5:]), []).append(name[5:])
for part, names in sorted(areas.items()):
    with open(f"{out}/{part}.args", "w") as file:
        for name in names:
            file.write("--ginkgo.focus=" + re.sub(r"\\ ", " ", re.escape(name.split(" [Conformance]")[0])) + "\n")
    print(part, len(names))
print(sum(map(len, areas.values())), "in all")
PYTHON
[ -z "${DRY:-}" ] || exit 0

failed=0
part() { # NAME
  local code=0 focus
  mapfile -t focus <"$out/$1.args"
  run "$1" "${focus[@]}" || code=$?
  # All in one write, since others print too.
  printf '%s\n' "== $1 (exit code $code)
$(grep -E '^Ran |^ *\[FAIL\]' "$out/$1.log" | sort -u | cut -c1-240)"
  return $code
}
runs=()
for file in "$out"/*.args; do
  name=$(basename "$file" .args)
  [ "$name" != serial ] || continue
  part "$name" &
  runs+=($!)
done
for one in "${runs[@]}"; do wait "$one" || failed=1; done
part serial || failed=1

# The report of the dry run is left out: it calls each test passed.
python3 - "$out" <<'PYTHON'
import glob, sys, xml.etree.ElementTree as xml

passed = {}
for file in glob.glob(sys.argv[1] + "/*/*.xml"):
    if "/plan/" not in file.replace("\\", "/"):
        for case in xml.parse(file).getroot().iter("testcase"):
            if case.get("name").startswith("[It] ") and case.get("status") != "skipped":
                passed[case.get("name")] = case.get("status") == "passed"
print(sum(passed.values()), "of", len(passed), "passed")
PYTHON
exit $failed
