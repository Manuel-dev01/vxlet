#!/usr/bin/env bash
# From an empty Ubuntu server to vxlet on a real virtax, and the end-to-end suites on it.
#
#   hack/ci-real.sh [--no-tests] [--suites "parity restart"]
#
# For Ubuntu 24.04 or 26.04 on x86-64 with KVM, a kernel of 6.17 or later, passwordless sudo, 2 processors, 8 GB of
# memory and 40 GB of free disk. .github/workflows/real.yml runs it on GitHub's runners. Take a server that you can
# throw away: it installs virtax, for which there is no uninstaller, and packages, and lets the server log in to itself
# over SSH.
#
# It builds vxlet and its two images from this tree, and pushes nothing: the worker fetches them from a registry on the
# server's loopback. Everything else is in ~/vxlet-trial. Run it again after a failure: what is done is kept.
#
#   --no-tests         stop when the first pod has run, and say how to go on by hand
#   --suites "A B"     the scripts of test/e2e to run, instead of the usual ones
#
#   VIRTAX_VERSION     the release of virtax (0.1.22)
#   VXLET_TRIAL        the directory for keys, tools and logs (~/vxlet-trial)
#   LOGS               the directory for the logs, which have no keys in them (~/vxlet-trial/logs)
#   POOL               the size of virtax's pool, such as 64GiB (what the disk has room for)
#   BUDGET             after so many minutes no further suite is started (60)
#   GH_TOKEN           when it is set, gh checks as well that virtax's own workflow built the files
#   BUSYBOX, NGINX     other places for the images of the suites, when Docker Hub refuses with TOOMANYREQUESTS
set -euo pipefail

repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
# shellcheck source=../deploy/lib.sh
. "$repo/deploy/lib.sh"

VIRTAX_VERSION=${VIRTAX_VERSION:-0.1.22}
TRIAL=${VXLET_TRIAL:-$HOME/vxlet-trial}
LOGS=${LOGS:-$TRIAL/logs}
BUDGET=${BUDGET:-60}
KUBECTL_VERSION=v1.37.4
REGISTRY=127.0.0.1:5000
STATE=$TRIAL/.virtax-state
NODE=virtax-amd64

# These always run. The others are run too while there is time.
CORE="forkscale parity containers restart"
MORE="net relay guestbook"

# For gh alone, and only while the files of virtax are fetched.
github_token=${GH_TOKEN:-}
unset GH_TOKEN GITHUB_TOKEN

me=$(id -un)
export PATH=$repo/bin:$TRIAL/bin:$TRIAL/go/bin:$PATH
export KUBECONFIG=$HOME/.kube/config-vxlet-dev

# ---- steps ----

# Each step is a function that runs in a shell of its own. Its output is shown and kept in a file. The first that fails
# ends the run, and the last lines say which it was.
rows=() failed=""

step() { # NAME MINUTES FUNCTION
  local name=$1 minutes=$2 function=$3 log=$LOGS/$3.log began=$SECONDS code
  [ -z "${GITHUB_ACTIONS:-}" ] || echo "::group::$name"
  echo "== $(date -u +%T) $name"
  set +e
  # The step runs in this script, started anew, so that timeout can end it with all that it started.
  (
    [ "$function" != virtax_files ] || [ -z "$github_token" ] || export GH_TOKEN=$github_token
    exec timeout --kill-after=20 "${minutes}m" bash "$repo/hack/ci-real.sh" --step "$function"
  ) </dev/null 2>&1 | tee "$log"
  code=${PIPESTATUS[0]}
  set -e
  [ -z "${GITHUB_ACTIONS:-}" ] || echo "::endgroup::"
  if [ "$code" = 0 ]; then
    rows+=("| $name | ok | $((SECONDS - began)) |")
    return 0
  fi
  [ "$code" != 124 ] || echo "it took more than $minutes minutes, and was ended" | tee -a "$log"
  rows+=("| $name | **failed** | $((SECONDS - began)) |")
  failed="the step \"$name\" (exit code $code): $(grep -v '^[[:space:]]*$' "$log" | tail -n 1)"
  return 1
}

# need_key puts the address and the key of virtax into the environment. The key is never printed.
need_key() {
  [ -s "$STATE/api-key" ] || die "there is no key of virtax in $STATE: the step that installs it did not finish"
  VIRTAX_API=$(server_address)
  VIRTAX_API_KEY=$(cat "$STATE/api-key")
  export VIRTAX_API VIRTAX_API_KEY
}

at_least() { [ "$(printf '%s\n%s\n' "$2" "$1" | sort -V | head -n 1)" = "$2" ]; }
memory_gib() { awk '/^MemTotal/ {printf "%d", $2 / 1048576 + 0.5}' /proc/meminfo; }
free_gib() {
  local at=/var/lib
  [ ! -d /var/lib/virtax ] || at=/var/lib/virtax
  df -BG --output=avail "$at" | tail -n 1 | tr -dc 0-9
}
# image_tag: the commit, and a word for what is changed since: the worker tells images apart by their tag.
image_tag() {
  local changed
  changed=$(git -C "$repo" diff HEAD 2>/dev/null) || true
  echo "ci-$(git -C "$repo" rev-parse --short=12 HEAD 2>/dev/null || echo tree)${changed:+-$(sha256sum <<<"$changed" | cut -c1-8)}"
}

# What no later step could put right. The rest of what is needed is looked at once the tools are there.
server() {
  local kernel cores memory free address
  # shellcheck source=/dev/null
  (. /etc/os-release && echo "$PRETTY_NAME, kernel $(uname -r), $(systemd-detect-virt || true)")
  lscpu | grep -E '^(Model name|CPU\(s\)|Virtualization)' || true
  free -h
  df -h / /var/lib

  [ "$(uname -m)" = x86_64 ] || die "this is $(uname -m), and vxlet's images are built for x86-64 alone"
  command -v apt-get >/dev/null || die "there is no apt-get here: this script is for Ubuntu"
  sudo -n true || die "sudo asks for a password: $me needs passwordless sudo"
  [ -d /run/systemd/system ] || die "systemd does not run here"

  kernel=$(uname -r)
  at_least "$kernel" 6.17 ||
    die "the kernel is $kernel and virtax needs 6.17 or later. On Ubuntu 24.04: sudo apt-get install -y linux-generic-hwe-24.04, restart the server, run this again"
  [ -c /dev/kvm ] || die "there is no /dev/kvm: this server's type has no virtualization to give, or it is off in the BIOS"
  sudo -n bash -c 'exec 3<>/dev/kvm' || die "/dev/kvm does not open for root, whom virtax's worker runs as"

  cores=$(nproc) memory=$(memory_gib) free=$(free_gib)
  [ "$cores" -ge 2 ] || die "there is one processor: the machine of k3s needs two"
  [ "$memory" -ge 7 ] || die "there are $memory GiB of memory: 8 at least"
  if [ -z "$(sudo ls -A /var/lib/virtax 2>/dev/null)" ]; then
    [ "$free" -ge 37 ] || die "$free GiB are free for /var/lib/virtax: 37 at least, of which virtax's worker leaves 20 alone"
  elif [ ! -d "$STATE" ]; then
    die "virtax is installed here, and not by this script ($STATE is missing). This is for an empty server"
  fi

  address=$(server_address)
  [ -n "$address" ] || die "there is no route out, so no address for virtax to use"
  # virtax gives machines addresses of 10.64.0.0/10, which are 10.64 to 10.127.
  if [[ $address =~ ^10\.([0-9]+)\. ]] && [ "${BASH_REMATCH[1]}" -ge 64 ] && [ "${BASH_REMATCH[1]}" -le 127 ]; then
    die "the server's address $address is among those that virtax gives to machines (10.64.0.0/10)"
  fi
  if [ "$(cat /sys/module/module/parameters/sig_enforce 2>/dev/null)" = Y ]; then
    say "warning: this kernel loads signed modules only (secure boot), and virtax's is built here. If the worker does not start, turn secure boot off"
  fi
}

# fetch URL FILE: a download that is tried again, and takes its place only when it is whole.
fetch() { curl -fsSL --retry 5 --retry-all-errors --connect-timeout 20 -o "$2.part" "$1" && mv "$2.part" "$2"; }

tools() {
  sudo DEBIAN_FRONTEND=noninteractive NEEDRESTART_MODE=a apt-get -o DPkg::Lock::Timeout=300 update -q
  sudo DEBIAN_FRONTEND=noninteractive NEEDRESTART_MODE=a apt-get -o DPkg::Lock::Timeout=300 install -y -q \
    git jq curl make openssl python3 podman uidmap iproute2 iptables openssh-server openssh-client
  mkdir -p "$TRIAL/bin" "$TRIAL/downloads"
  cd "$TRIAL/downloads"

  local wanted version have sum
  wanted=$(awk '$1 == "go" {print $2; exit}' "$repo/go.mod")
  version=$(awk '$1 == "toolchain" {print $2; exit}' "$repo/go.mod")
  have=$(cd / && go env GOVERSION 2>/dev/null) || have=go0
  if ! at_least "${have#go}" "$wanted"; then
    say "fetching $version"
    fetch "https://dl.google.com/go/$version.linux-amd64.tar.gz" go.tar.gz
    sum=$(curl -fsSL --retry 5 "https://dl.google.com/go/$version.linux-amd64.tar.gz.sha256")
    echo "$sum  go.tar.gz" | sha256sum -c -
    rm -rf "$TRIAL/go"
    tar -C "$TRIAL" -xzf go.tar.gz
    rm go.tar.gz
  fi
  (cd / && go version)

  if ! command -v kubectl >/dev/null; then
    say "fetching kubectl $KUBECTL_VERSION"
    fetch "https://dl.k8s.io/release/$KUBECTL_VERSION/bin/linux/amd64/kubectl" kubectl
    sum=$(curl -fsSL --retry 5 "https://dl.k8s.io/release/$KUBECTL_VERSION/bin/linux/amd64/kubectl.sha256")
    echo "$sum  kubectl" | sha256sum -c -
    install -m 755 kubectl "$TRIAL/bin/kubectl"
    rm kubectl
  fi
  kubectl version --client
}

# The files of a release of virtax, held against its SHA256SUMS. virtax's installer for vx names the second check, of
# where they were built. It needs somebody signed in to GitHub.
virtax_files() {
  local from=https://github.com/boxd-sh/virtax/releases/download/v$VIRTAX_VERSION file tries
  mkdir -p "$TRIAL/bin" "$TRIAL/downloads/$VIRTAX_VERSION"
  cd "$TRIAL/downloads/$VIRTAX_VERSION"
  fetch "$from/SHA256SUMS" SHA256SUMS
  for file in virtax-install-linux-x86_64 vx-linux-x86_64.tar.gz; do
    [ -f $file ] || fetch "$from/$file" $file
    awk -v file=$file '$2 == file || $2 == "*" file' SHA256SUMS >$file.sum
    [ -s $file.sum ] || die "SHA256SUMS of virtax $VIRTAX_VERSION does not name $file"
    sha256sum -c $file.sum || { rm -f $file; die "$file is not what SHA256SUMS says. It was removed: run this again"; }
    if [ -n "$github_token" ] && command -v gh >/dev/null; then
      tries=0
      until GH_TOKEN=$github_token timeout 120 gh attestation verify $file --repo boxd-sh/virtax \
        --signer-workflow boxd-sh/virtax/.github/workflows/release.yml --source-ref refs/heads/main; do
        tries=$((tries + 1))
        [ $tries -lt 3 ] || die "GitHub does not confirm that virtax's release workflow built $file"
        sleep 5
      done
      say "ok    virtax's release workflow built $file"
    else
      say "not checked: that virtax's own workflow built $file (needs gh and GH_TOKEN)"
    fi
  done
  install -m 755 virtax-install-linux-x86_64 "$TRIAL/bin/virtax-install"
  tar -xzf vx-linux-x86_64.tar.gz vx
  install -m 755 vx "$TRIAL/bin/vx"
  vx version
}

# virtax-install works over SSH, here to the server itself. The rest is what a server may have in the way of machines.
prepare() {
  local address=$1 filter rule
  mkdir -p ~/.ssh
  chmod 700 ~/.ssh
  chmod go-w ~ # sshd takes no key from a home that others can write to
  [ -f ~/.ssh/id_ed25519 ] || ssh-keygen -q -t ed25519 -N "" -f ~/.ssh/id_ed25519
  touch ~/.ssh/authorized_keys
  chmod 600 ~/.ssh/authorized_keys
  grep -qxFf ~/.ssh/id_ed25519.pub ~/.ssh/authorized_keys || cat ~/.ssh/id_ed25519.pub >>~/.ssh/authorized_keys
  sudo ssh-keygen -A
  sudo systemctl start ssh || die "the SSH server does not start: sudo journalctl -u ssh"
  ssh -n -o BatchMode=yes -o ConnectTimeout=10 -o StrictHostKeyChecking=accept-new "$me@$address" sudo -n true ||
    die "$me cannot log in to $address with ~/.ssh/id_ed25519 and use sudo there, as virtax-install has to: sudo journalctl -u ssh"
  say "ok    SSH to this server, and sudo there"

  filter=$(sysctl -n net.ipv4.conf.all.rp_filter)
  if [ "$filter" = 1 ]; then
    say "net.ipv4.conf.all.rp_filter is 1, with which machines reach nothing outside: setting it to 2"
    echo "net.ipv4.conf.all.rp_filter = 2" | sudo tee /etc/sysctl.d/61-rp-filter.conf >/dev/null
    sudo sysctl -q -p /etc/sysctl.d/61-rp-filter.conf
  fi

  # Docker has the server forward nothing but its own. These are the two rules that virtax-install names. A restart of
  # the server forgets them.
  if sudo iptables -S FORWARD | grep -qx -- '-P FORWARD DROP'; then
    say "the server forwards nothing by itself (Docker sets this): letting the machines' connections through"
    for rule in "-s 10.64.0.0/10" "-d 10.64.0.0/10 -m conntrack --ctstate RELATED,ESTABLISHED"; do
      # shellcheck disable=SC2086 # the words of a rule
      sudo iptables -C FORWARD $rule -j ACCEPT 2>/dev/null || sudo iptables -I FORWARD $rule -j ACCEPT
    done
  fi
  if command -v ufw >/dev/null && sudo ufw status | grep -q '^Status: active'; then
    die "ufw is on, and drops what machines send. Turn it off (sudo ufw disable), or add the rules that virtax's page on one server names and take this check out"
  fi
}
ready_server() {
  prepare "$(server_address)"
  # The disk, the memory and the processors were looked at before: here less is enough than for its density runs.
  local table missing
  table=$("$repo/deploy/preflight.sh") || true
  echo "$table"
  missing=$(grep -F '**missing**' <<<"$table" | grep -vE '^\| (Disk|Memory|Processors) \|' || true)
  [ -z "$missing" ] || die "deploy/preflight.sh finds something missing: $(tr '\n' ' ' <<<"$missing")"
}

build() {
  cd "$repo"
  local tag image
  tag=$(image_tag)
  make build VERSION="$tag"
  make agent-image relay-image VERSION="$tag" REGISTRY=$REGISTRY

  if ! curl -fsS -m 5 "http://$REGISTRY/v2/" >/dev/null 2>&1; then
    say "starting a registry on $REGISTRY"
    sudo podman rm -f vxlet-registry >/dev/null 2>&1 || true
    # shellcheck disable=SC2024 # the file is the user's own
    # On the host's network, it needs none of its own, and no rule of a firewall.
    sudo podman run -d --name vxlet-registry --network host -e REGISTRY_HTTP_ADDR=$REGISTRY docker.io/library/registry:2 >"$TRIAL/registry.out" 2>&1 ||
      die "the registry does not start: $(tail -n 1 "$TRIAL/registry.out")"
    for _ in $(seq 30); do
      ! curl -fsS -m 5 "http://$REGISTRY/v2/" >/dev/null 2>&1 || break
      sleep 1
    done
    curl -fsS -m 5 "http://$REGISTRY/v2/" >/dev/null ||
      die "the registry does not answer on $REGISTRY: $(sudo podman logs --tail 3 vxlet-registry 2>&1 | tr '\n' ' ')"
  fi
  for image in vxlet-agent vxlet-kubelet-relay; do
    podman push --tls-verify=false "$REGISTRY/$image:$tag"
    curl -fsS "http://$REGISTRY/v2/$image/tags/list"
  done
}

# cluster_toml ADDRESS CARD TAG POOL: the example of deploy/, filled in as deploy/README.md does it, with the images of
# this tree.
cluster_toml() {
  sed -e "s/SSH_USER/$me/; s/SERVER_IP/$1/g; s/OUTSIDE_CARD/$2/" \
    -e '/^# \[\[cluster.host_services\]\]/,/^# config/s/^# //; /^# \[\[cluster.guest_services\]\]/,/^# hooks/s/^# //' \
    "$repo/deploy/cluster.toml.example" |
    sed -e "s#^version = .*#version = \"$VIRTAX_VERSION\"#; s#^size = .*#size = \"$4\"#" \
      -e "s#^image = \".*/\(vxlet-[a-z-]*\):.*\"#image = \"$REGISTRY/\1:$3\"#"
}

install_virtax() {
  local card free pool tag line code=0
  card=$(ip -4 route get 1.1.1.1 | sed -n 's/.* dev \([^ ]*\).*/\1/p')
  tag=$(image_tag)
  # The pool's file grows as it is filled. The worker leaves 20 GiB of the disk alone.
  pool=${POOL:-}
  if [ -z "$pool" ] && [ -f "$TRIAL/cluster.toml" ]; then
    pool=$(sed -n 's/^size = "\(.*\)"/\1/p' "$TRIAL/cluster.toml") # it keeps the size that it was made with
  elif [ -z "$pool" ]; then
    free=$(($(free_gib) - 25))
    pool=$((free < 12 ? 12 : free > 100 ? 100 : free))GiB
  fi
  cluster_toml "$(server_address)" "$card" "$tag" "$pool" >"$TRIAL/cluster.toml"
  for line in 'version = "'"$VIRTAX_VERSION"'"' 'size = "'"$pool"'"' \
    'image = "'"$REGISTRY/vxlet-agent:$tag"'"' 'image = "'"$REGISTRY/vxlet-kubelet-relay:$tag"'"'; do
    grep -qxF "$line" "$TRIAL/cluster.toml" || die "deploy/cluster.toml.example has another form than this script knows: no line $line"
  done
  grep -vE '^(#|$)' "$TRIAL/cluster.toml"

  cd "$TRIAL"
  virtax-install up cluster.toml --dry-run
  virtax-install up cluster.toml || code=$?
  [ $code != 4 ] || die "virtax-install would have to change the worker under running machines. To begin again with this tree: sudo systemctl stop vxlet; . $TRIAL/env.sh; deploy/vxlet-down.sh --yes; and run this again"
  [ $code = 0 ] || die "virtax-install ended with $code: its reason is above"
  chmod 700 "$STATE"
  # For the user's own shell. It reads the key when it is sourced, and does not hold it.
  cat >"$TRIAL/env.sh" <<ENV
export PATH=$repo/bin:$TRIAL/bin:$TRIAL/go/bin:\$PATH
export VIRTAX_API=$(server_address)
export VIRTAX_API_KEY="\$(cat $STATE/api-key)"
export KUBECONFIG=$KUBECONFIG
ENV
  need_key
  vx cluster version
  vx node list
  vx host-service list
  vx guest-service list
}

relay_check() {
  need_key
  ! systemctl is-active -q vxlet || sudo systemctl stop vxlet # its port is needed. The next steps start it again
  "$repo/deploy/relay-check.sh"
}

kubernetes() {
  need_key
  local memory=4G
  [ "$(memory_gib)" -ge 15 ] || memory=2G
  "$repo/deploy/k3s-up.sh" --memory $memory
  kubectl version
}

node_ready() { [ "$(kubectl get node $NODE -o 'jsonpath={.status.conditions[?(@.type=="Ready")].status}' 2>/dev/null)" = True ]; }

start_vxlet() {
  need_key
  cd "$repo"
  sudo install -m 755 bin/vxlet /usr/local/bin/vxlet
  sudo install -d -m 755 /etc/vxlet
  sudo install -m 600 /dev/null /etc/vxlet/env
  printf 'VIRTAX_API=%s\nVIRTAX_API_KEY=%s\nKUBECONFIG=%s\n' "$VIRTAX_API" "$VIRTAX_API_KEY" "$KUBECONFIG" | sudo tee /etc/vxlet/env >/dev/null
  sed "s/SSH_USER/$me/" deploy/vxlet.service | sudo tee /etc/systemd/system/vxlet.service >/dev/null
  sudo systemctl daemon-reload
  sudo systemctl enable vxlet
  sudo systemctl restart vxlet
  local end=$((SECONDS + 120))
  until node_ready; do
    if [ $SECONDS -ge $end ]; then
      sudo journalctl -u vxlet --no-pager -n 40
      die "the node $NODE is not Ready 120 s after vxlet was started: its log is above"
    fi
    sleep 1
  done
  kubectl get nodes -o wide
  kubectl apply -f deploy/metrics-server.yaml
}

# One pod, before the suites: when it does not run, none of them can say more.
first_pod() {
  need_key
  local began=$SECONDS
  kubectl delete pod first --ignore-not-found --wait=true >/dev/null
  # shellcheck disable=SC2016 # the script is for the pod
  kubectl run first --image="${BUSYBOX:-docker.io/library/busybox:1.37}" --restart=Never \
    --overrides='{"spec":{"terminationGracePeriodSeconds":1}}' -- sh -c 'echo "this is $(hostname), with a kernel of its own: $(uname -r)"; exec sleep infinity'
  if ! kubectl wait --for=condition=Ready pod/first --timeout=240s; then
    kubectl describe pod first
    vx machine list
    die "the first pod is not Ready after 240 s: its events are above"
  fi
  echo "ready after $((SECONDS - began)) s, with the time to fetch its image"
  kubectl logs first
  kubectl exec first -- uptime
  kubectl delete pod first --wait=true
  # The suites that look at usage are skipped without it.
  kubectl -n kube-system rollout status deployment/metrics-server --timeout=240s
}

# ---- suites ----

suites=() reasons=()

# count WORD FILE: grep fails when there is none, and that is no error here.
count() { grep -c "^$1 " "$2" || true; }

suite() { # NAME
  local name=$1 began=$SECONDS code log=$LOGS/$1.log lines=$LOGS/e2e/$1.txt verdict=pass
  if [ $((SECONDS / 60)) -ge "$BUDGET" ]; then
    # One of the usual ones that did not run is no pass.
    if [[ " $must " == *" $name "* ]]; then
      suites+=("| $name | **not run**: $BUDGET minutes were over | | | | |")
      failed=${failed:-"$name was not run: $BUDGET minutes were over"}
    else suites+=("| $name | not run: no time left | | | | |"); fi
    return
  fi
  [ -z "${GITHUB_ACTIONS:-}" ] || echo "::group::suite $name"
  echo "== $(date -u +%T) suite $name"
  set +e
  timeout --kill-after=30 25m "$repo/test/e2e/$name.sh" </dev/null 2>&1 | tee "$log"
  code=${PIPESTATUS[0]}
  set -e
  [ -z "${GITHUB_ACTIONS:-}" ] || echo "::endgroup::"
  touch "$lines"
  if [ "$code" != 0 ]; then
    verdict="**fail**"
    [ "$code" != 124 ] || verdict="**fail** (ended after 25 minutes)"
    failed=${failed:-"the suite $name: $(grep -m 1 '^FAIL' "$lines" || grep -v '^[[:space:]]*$' "$log" | tail -n 1)"}
    echo "FAILED: $name"
    grep '^FAIL' "$lines" || true
  fi
  suites+=("| $name | $verdict | $(count ok "$lines") | $(count FAIL "$lines") | $(count skip "$lines") | $((SECONDS - began)) |")
  while read -r line; do reasons+=("- \`$name\`: $line"); done < <(grep -E '^(FAIL|skip) ' "$lines" | cut -c1-400 | tr '`' "'")
}

# ---- logs ----

# Nothing here may hold a key. virtax's configuration files, the kubeconfig, Secrets and the JSON of machines, which has
# the agents' tokens, are never read. What is collected is then searched all the same.
collect() {
  local unit
  mkdir -p "$LOGS"
  sudo -n journalctl -u vxlet --no-pager -o short-iso-precise 2>/dev/null | tail -n 50000 >"$LOGS/vxlet.log" || true
  for unit in control worker storage ingress; do
    sudo -n journalctl -u "virtax-$unit" --no-pager -o short-iso-precise 2>/dev/null | tail -n 20000 >"$LOGS/virtax-$unit.log" || true
  done
  sudo -n tail -n 5000 /var/lib/virtax/services/host/vxlet-kubelet/log >"$LOGS/relay.log" 2>/dev/null || true
  sudo -n dmesg 2>/dev/null | tail -n 1000 >"$LOGS/kernel.log" || true
  { df -h; free -m; uptime; ip -br addr; } >"$LOGS/host.txt" 2>&1 || true
  if [ -s "$STATE/api-key" ]; then
    (
      need_key
      for what in "cluster version" "cluster pool" "node list" "machine list" "disk list" "point list" "port list" "network list"; do
        echo "\$ vx $what"
        read -ra words <<<"$what"
        timeout 20 vx "${words[@]}" 2>&1 || true
        echo
      done >"$LOGS/virtax-objects.txt"
      k3s=$(timeout 20 vx machine list --label vxlet.dev/role=k3s --json 2>/dev/null | jq -r '.machines[0].id // empty') || k3s=""
      [ -z "$k3s" ] || timeout 60 vx machine logs "$k3s" --tail 5000 >"$LOGS/k3s.log" 2>&1
    ) || true
  fi
  if [ -s "$KUBECONFIG" ] && timeout 20 kubectl get --raw /readyz >/dev/null 2>&1; then
    mkdir -p "$LOGS/pods"
    {
      timeout 30 kubectl get nodes,pods,deployments,services -A -o wide
      echo
      timeout 30 kubectl get events -A --sort-by=.lastTimestamp
    } >"$LOGS/kubernetes.txt" 2>&1 || true
    timeout 60 kubectl describe pods -A >"$LOGS/pods/describe.txt" 2>&1 || true
    while read -r space pod; do
      timeout 30 kubectl -n "$space" logs "$pod" --all-containers --prefix --tail=2000 >"$LOGS/pods/$space-$pod.log" 2>&1 || true
    done < <(timeout 30 kubectl get pods -A -o 'jsonpath={range .items[*]}{.metadata.namespace} {.metadata.name}{"\n"}{end}' 2>/dev/null)
  fi
}

# Takes out what looks like a key, and says where. A file that still has one is removed.
scrub() {
  python3 - "$LOGS" "$STATE/api-key" <<'PYTHON'
import os, re, sys

folder, key_file = sys.argv[1:]
patterns = [
    rb"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*?(-----END [A-Z0-9 ]*PRIVATE KEY-----|\Z)",
    rb"eyJ[A-Za-z0-9_-]{16,}\.[A-Za-z0-9_-]{16,}(\.[A-Za-z0-9_-]+)?",  # tokens of service accounts
    rb"K10[0-9a-f]{32,}::[^\s\"']+",  # k3s
    rb"((client-key|client-certificate|certificate-authority)-data\"?\s*[:=]\s*)\S+",
    rb"(VIRTAX_API_KEY=)[^\s$\"]\S*",
]
try:
    key = open(key_file, "rb").read().strip()
except OSError:
    key = b""
if len(key) >= 8:
    patterns.append(re.escape(key))
patterns = [re.compile(p, re.S) for p in patterns]
for at, _, names in os.walk(folder):
    for name in names:
        path = os.path.join(at, name)
        if os.path.islink(path):
            os.remove(path)
            continue
        text = open(path, "rb").read()
        clean = text
        for p in patterns:
            clean = p.sub(b"(taken out)", clean)
        if clean != text:
            print("a key was taken out of", os.path.relpath(path, folder))
            open(path, "wb").write(clean)
        if key and key in clean:
            os.remove(path)
PYTHON
}

summary() {
  {
    if [ -z "$failed" ]; then echo "## vxlet on a real virtax: passed"; else echo "## vxlet on a real virtax: failed"; fi
    echo
    [ -z "$failed" ] || printf 'First failure: `%s`\n\n' "$(tr '`\n' "' " <<<"$failed" | cut -c1-600)"
    echo "vxlet \`$(image_tag)\`, virtax $VIRTAX_VERSION, on $(nproc) processors and $(memory_gib) GiB of memory, kernel $(uname -r)."
    echo
    if [ ${#suites[@]} -gt 0 ]; then
      printf '| Suite | Result | Cases passed | Failed | Skipped | Seconds |\n|---|---|---|---|---|---|\n'
      printf '%s\n' "${suites[@]}"
      echo
    fi
    if [ ${#reasons[@]} -gt 0 ]; then
      printf '%s\n' "${reasons[@]}"
      echo
    fi
    printf '| Step | Result | Seconds |\n|---|---|---|\n'
    [ ${#rows[@]} -eq 0 ] || printf '%s\n' "${rows[@]}"
  } >"$LOGS/summary.md"
}

finish() {
  local code=$?
  trap - EXIT
  set +e
  [ $code = 0 ] || failed=${failed:-"the script itself ended with $code"}
  echo "== $(date -u +%T) collecting the logs"
  collect
  summary
  if ! scrub; then
    # Not searched, so nobody gets them.
    find "$LOGS" -mindepth 1 ! -name summary.md -delete
    echo "the logs could not be searched for keys, and were removed"
  fi
  touch "$LOGS/.searched" # the workflow publishes no logs without it
  echo
  cat "$LOGS/summary.md"
  echo
  echo "logs: $LOGS"
  if [ -n "$failed" ]; then
    echo "FAILED: $failed"
    exit 1
  fi
  echo "PASSED"
}

main() {
  local tests=yes chosen="" more=$MORE name
  while [ $# -gt 0 ]; do
    case $1 in
      --no-tests) tests=no; shift ;;
      --suites) need_value "$1" "$@"; chosen=$2; shift 2 ;;
      -h | --help) sed -n '2,/^set /{/^set /d;s/^# \{0,1\}//;p}' "$0"; exit 0 ;;
      *) die "unknown word: $1 (see --help)" ;;
    esac
  done
  must=$CORE
  if [ -n "$chosen" ]; then must=$chosen more=""; fi
  for name in $must $more; do
    [ -x "$repo/test/e2e/$name.sh" ] || die "there is no suite $name in test/e2e"
  done
  [[ $VIRTAX_VERSION =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || die "VIRTAX_VERSION=$VIRTAX_VERSION is no release, such as 0.1.22"
  [[ $BUDGET =~ ^[0-9]+$ ]] || die "BUDGET=$BUDGET is no number of minutes"

  mkdir -p "$TRIAL"
  chmod 700 "$TRIAL"
  # An older run's logs would be taken for this one's.
  [ ! -d "$LOGS" ] || [ -z "$(ls -A "$LOGS")" ] || [ -e "$LOGS/summary.md" ] || [ -e "$LOGS/server.log" ] ||
    die "LOGS=$LOGS has files of something else"
  rm -rf "$LOGS"
  mkdir -p "$LOGS/e2e"
  trap finish EXIT
  trap 'failed=${failed:-interrupted}; exit 130' INT TERM

  step "The server" 2 server || exit 1
  step "Tools" 12 tools || exit 1
  step "virtax's files" 10 virtax_files || exit 1
  step "SSH, firewall, preflight" 5 ready_server || exit 1
  step "Build vxlet and its images" 20 build || exit 1
  step "Install virtax $VIRTAX_VERSION" 20 install_virtax || exit 1
  step "The relay" 8 relay_check || exit 1
  step "Kubernetes (k3s)" 12 kubernetes || exit 1
  step "vxlet up" 5 start_vxlet || exit 1
  step "The first pod" 10 first_pod || exit 1
  if [ $tests = no ]; then
    printf '\nvxlet runs. To go on by hand:\n  . %s/env.sh\n  cd %s && kubectl get nodes\nand then as README.md says under "Try it".\n' "$TRIAL" "$repo"
    exit 0
  fi

  need_key
  export RESULTS=$LOGS/e2e RUN
  RUN=$(date -u +%m%d-%H%M%S)
  # A replica needs its whole memory free when it starts, 1 GiB for each that says nothing.
  if [ "$(memory_gib)" -lt 15 ]; then export REPLICAS=${REPLICAS:-5}; fi
  for name in $must $more; do suite "$name"; done
  [ -z "$failed" ]
}

if [[ ${BASH_SOURCE[0]} == "$0" ]]; then
  if [ "${1:-}" = --step ]; then "$2"; else main "$@"; fi
fi
