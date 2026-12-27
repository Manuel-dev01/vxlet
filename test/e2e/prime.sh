#!/usr/bin/env bash
# A command that runs in each fork before it is Ready, or behind that, and what becomes of one that fails or takes long.
# Then the random values of forks: the same without the recipe of docs/architecture.md, and different with it.
#   KUBECONFIG=~/.kube/config-vxlet-dev REPLICAS=5 test/e2e/prime.sh
cd "$(dirname "$0")/../.."
source test/e2e/lib.sh
REPLICAS=${REPLICAS:-5}
PYTHON=${PYTHON:-docker.io/library/python:3.12.16-slim-trixie@sha256:d348349087e79cfc52b4a3eda389c62ff9cee8f71f01cafb9e0f4e3e7eb70c14} # that of the model server

# quoted TEXT: as YAML takes it, whatever is in it.
quoted() { jq -n --arg text "$1" '$text'; }

# app NAME ANNOTATIONS: a Deployment with one replica, whose point is there. Its page has a random number that only a copy
# of its memory has as well.
app() {
  k apply -f - >/dev/null <<YAML
apiVersion: apps/v1
kind: Deployment
metadata: {name: $1}
spec:
  replicas: 1
  selector: {matchLabels: {app: $1}}
  template:
    metadata: {labels: {app: $1}, annotations: {vxlet.dev/scale: fork, $2}}
    spec:
      automountServiceAccountToken: false
      enableServiceLinks: false
      terminationGracePeriodSeconds: 1
      containers:
      - name: main
        image: $BUSYBOX
        command:
        - sh
        - -c
        - |
          number=\$(cat /proc/sys/kernel/random/uuid)
          while :; do
            echo "\$number" >/tmp/next && mv /tmp/next /tmp/page
            sleep 0.5
          done
        readinessProbe: {exec: {command: [test, -e, /tmp/page]}, periodSeconds: 1}
YAML
  rolled "$1"
  eventually 60 has_point "$1-"
}

has_point() { kubectl vxlet points -n "$NS" -o json | jq -e --arg rs "$1" '.items | any((.replicaSet | startswith($rs)) and .state == "pinned")' >/dev/null; }

# to NAME COUNT: scales, and waits until just that many are there and ready.
to() { k scale "deployment/$1" --replicas="$2" >/dev/null; rolled "$1" 300; eventually 60 are "$1" "$2"; }
are() {
  k get pods -l "app=$1" -o json | jq -e --argjson want "$2" '[.items[] | select(.metadata.deletionTimestamp == null)] |
    length == $want and all(any(.status.conditions[]?; .type == "Ready" and .status == "True"))' >/dev/null
}

# forks NAME: the replicas that started from the memory of another, which are those with the condition.
forks() { k get pods -l "app=$1" -o json | jq -r '.items[] | select(any(.status.conditions[]?; .type == "vxlet.dev/Primed")) | .metadata.name'; }

# primed POD FIELD: a field of the condition, such as status.
primed() { k get pod "$1" -o json | jq -r --arg field "$2" '.status.conditions[] | select(.type == "vxlet.dev/Primed") | .[$field] // ""'; }
primed_is() { [ "$(primed "$1" status)" = "$2" ]; }

# one_memory NAME: every replica has the memory of the first, so none was given up and started from its image.
one_memory() {
  local pod
  same 1 "$(for pod in $(k get pods -l "app=$1" -o name); do k exec "$pod" -- cat /tmp/page; done | sort -u | wc -l | tr -d ' ')" "how many different memories the replicas have"
  same 0 "$(k get pods -l "app=$1" -o json | jq '[.items[].status.containerStatuses[0].restartCount] | add')" "the number of restarts"
}

# The command takes 3 s and writes its line at the end. Kubernetes is asked all the time meanwhile: no fork is ever Ready
# whose command has not ended.
case_before_ready() {
  app before "vxlet.dev/prime: $(quoted 'sleep 3; hostname >>/tmp/primed')"
  k scale deployment/before --replicas="$REPLICAS" >/dev/null
  local all end=$((SECONDS + 300)) seen=0 early pod first
  while :; do
    all=$(k get pods -l app=before -o json)
    early=$(jq -r '.items[] | select(any(.status.conditions[]?; .type == "vxlet.dev/Primed")) |
      select(any(.status.conditions[]; .type == "Ready" and .status == "True") and all(.status.conditions[]; .type != "vxlet.dev/Primed" or .status != "True")) |
      .metadata.name' <<<"$all")
    [ -z "$early" ] || fail "Ready and not primed: $early"
    seen=$((seen + $(jq '[.items[].status.conditions[]? | select(.type == "vxlet.dev/Primed" and .status == "Unknown")] | length' <<<"$all")))
    ! are before "$REPLICAS" || break
    [ $SECONDS -lt $end ] || fail "not ready within 300 s"
    sleep 0.3
  done
  [ "$seen" -gt 0 ] || fail "no fork was seen while its command ran, so this shows nothing"
  same $((REPLICAS - 1)) "$(forks before | wc -l | tr -d ' ')" "the number of forks"
  for pod in $(forks before); do
    same True "$(primed "$pod" status)" "whether $pod is primed"
    same "$pod" "$(k exec "$pod" -- cat /tmp/primed)" "what the command wrote in $pod"
  done
  first=$(k get pods -l app=before -o json | jq -r '.items[] | select(all(.status.conditions[]; .type != "vxlet.dev/Primed")) | .metadata.name')
  k exec "$first" -- test ! -e /tmp/primed || fail "the command ran in the first replica too"
  one_memory before
}

# told_primes NAME: how many pods kubectl vxlet status says are primed. It is written every 5 s.
told_primes() { kubectl vxlet status -n "$NS" -o json | jq --arg of "$1-" '[.nodes[].pods[]? | select((.name | startswith($of)) and .prime == "ok" and .primeAt != null)] | length'; }
tells_primes() { [ "$(told_primes "$1")" = "$2" ]; }
case_status_tells() {
  eventually 30 tells_primes before $((REPLICAS - 1))
  kubectl vxlet status -n "$NS" | has PRIMED
}

case_fails() {
  app fails "vxlet.dev/prime: $(quoted 'exit 3')"
  to fails 3
  local pod
  for pod in $(forks fails); do
    same "False CommandFailed" "$(primed "$pod" status) $(primed "$pod" reason)" "the condition of $pod"
    eventually 10 has_event "Pod/$pod" PrimeFailed
  done
  same 2 "$(forks fails | wc -l | tr -d ' ')" "the number of forks"
  one_memory fails
}

# A command that does not end in 30 s is given up, and the pod is Ready then.
case_slow() {
  app slow "vxlet.dev/prime: $(quoted 'sleep 120')"
  local began=$SECONDS took pod
  to slow 2
  took=$((SECONDS - began))
  [ $took -ge 29 ] && [ $took -le 60 ] || fail "it was ready after $took s"
  pod=$(forks slow)
  same "False CommandTooSlow" "$(primed "$pod" status) $(primed "$pod" reason)" "the condition"
  eventually 10 has_event "Pod/$pod" PrimeFailed
  one_memory slow
}

ready_since() { k get pod "$1" -o json | jq -r '.status.conditions[] | select(.type == "Ready") | "\(.status) \(.lastTransitionTime)"'; }
case_after_ready() {
  app after "vxlet.dev/prime-when: after-ready, vxlet.dev/prime: $(quoted 'sleep 20; hostname >>/tmp/primed')"
  to after 2
  local pod since
  pod=$(forks after)
  same Unknown "$(primed "$pod" status)" "whether it is primed"
  k exec "$pod" -- test ! -e /tmp/primed || fail "the command had ended before the pod was Ready"
  since=$(ready_since "$pod")
  eventually 45 primed_is "$pod" True
  same "$pod" "$(k exec "$pod" -- cat /tmp/primed)" "what the command wrote"
  same "$since" "$(ready_since "$pod")" "since when it is Ready"
  one_memory after
}

# Another word than the two is told of, and taken for before-ready. So is a prime on a pod that is no fork.
case_told() {
  app word "vxlet.dev/prime-when: later, vxlet.dev/prime: $(quoted 'true')"
  eventually 10 has_event "Pod/$(k get pods -l app=word -o 'jsonpath={.items[0].metadata.name}')" UnknownPrimeWhen
  to word 2
  same True "$(primed "$(forks word)" status)" "whether it is primed"
  k run alone --image="$BUSYBOX" --annotations="vxlet.dev/prime=touch /tmp/primed" --command -- sleep infinity >/dev/null
  ready alone
  eventually 10 has_event Pod/alone PrimeIgnored
  k exec alone -- test ! -e /tmp/primed || fail "the command ran in a pod that is no fork"
}

# draws NAME [ANNOTATION]: an application with two generators in its memory, Python's and OpenSSL's, which it has used before
# its capture. /draw gives the next value of each, and /reseed or SIGHUP has it seed both anew.
draws() {
  k apply -f - >/dev/null <<YAML
apiVersion: apps/v1
kind: Deployment
metadata: {name: $1}
spec:
  replicas: 1
  selector: {matchLabels: {app: $1}}
  template:
    metadata: {labels: {app: $1}, annotations: {vxlet.dev/scale: fork${2:+, $2}}}
    spec:
      automountServiceAccountToken: false
      enableServiceLinks: false
      terminationGracePeriodSeconds: 1
      containers:
      - name: main
        image: $PYTHON
        command:
        - python3
        - -c
        - |
          import os, random, signal, ssl
          from http.server import BaseHTTPRequestHandler, HTTPServer

          def reseed(*_):
              random.seed()                       # from the kernel, which gives each fork its own
              ssl.RAND_add(os.urandom(32), 32.0)  # has OpenSSL seed its generators anew

          class Handler(BaseHTTPRequestHandler):
              def answer(self, text):
                  self.send_response(200)
                  self.end_headers()
                  self.wfile.write(text.encode())
              def do_GET(self):
                  draw = self.path == "/draw"
                  self.answer(f"{random.getrandbits(64):016x} {ssl.RAND_bytes(8).hex()} {os.urandom(8).hex()}" if draw else "ok")
              def do_POST(self):
                  reseed()
                  self.answer("ok")
              def log_message(self, *_):
                  pass

          random.random(), ssl.RAND_bytes(8)      # both are seeded now
          signal.signal(signal.SIGHUP, reseed)
          with open("/tmp/app.pid", "w") as file:
              file.write(str(os.getpid()))
          HTTPServer(("", 8080), Handler).serve_forever()
        readinessProbe: {httpGet: {path: /, port: 8080}, periodSeconds: 1}
YAML
  rolled "$1"
  eventually 60 has_point "$1-"
  to "$1" 3
}

# differ NAME: how many different values the three replicas drew, of Python's, OpenSSL's and the kernel's generator.
differ() {
  local pod all="" column
  for pod in $(k get pods -l "app=$1" -o name); do
    all+=$(k exec "$pod" -- python3 -c 'from urllib.request import urlopen; print(urlopen("http://127.0.0.1:8080/draw").read().decode())')$'\n'
  done
  for column in 1 2 3; do cut -d ' ' -f $column <<<"$all" | grep . | sort -u | wc -l; done | xargs
}

# This is what the recipe is for. Only the kernel's values differ.
case_random_repeats() {
  draws same
  same "1 1 3" "$(differ same)" "how many different values 3 replicas have of Python, OpenSSL and the kernel"
}

case_random_by_request() {
  draws request "vxlet.dev/on-fork: $(quoted "python3 -c 'from urllib.request import urlopen; urlopen(\"http://127.0.0.1:8080/reseed\", data=b\"\", timeout=5)'")"
  same "3 3 3" "$(differ request)" "how many different values 3 replicas have of Python, OpenSSL and the kernel"
}

case_random_by_signal() {
  draws signal "vxlet.dev/on-fork: $(quoted 'kill -HUP $(cat /tmp/app.pid)')"
  same "3 3 3" "$(differ signal)" "how many different values 3 replicas have of Python, OpenSSL and the kernel"
}

command -v kubectl-vxlet >/dev/null || { echo "kubectl-vxlet is not on the PATH: make build, and put bin/ there" >&2; exit 2; }
suite before_ready status_tells fails slow after_ready told random_repeats random_by_request random_by_signal
