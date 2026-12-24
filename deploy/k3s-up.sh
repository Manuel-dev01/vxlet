#!/usr/bin/env bash
# Runs a k3s server in a virtax machine and writes a kubeconfig that reaches it.
#
#   deploy/k3s-up.sh [--cluster dev] [--server-ip ADDRESS] [--public-port 30643|none]
#                    [--k3s-tag v1.37.4-k3s1] [--memory 4G] [--kubeconfig FILE]
#
# Every object is looked up by its labels before it is made, so a run that stopped
# half-way is finished by the next one. A k3s machine that exists is kept as it
# is: to change its version or its flags, run k3s-down.sh --keep-data first.
#
# The API is open to whoever reaches the server, and k3s lets in only callers with
# a certificate or a token. `vx port allow` narrows it to given addresses. With --public-port none, as in a cluster
# without an ingress node, only the workers' own hosts reach it, at the machine's address.
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=lib.sh
. "$here/lib.sh"

cluster=dev server_ip="" public_port=30643 k3s_tag=v1.37.4-k3s1 memory=4G kubeconfig=""
while [ $# -gt 0 ]; do
  case $1 in
    --cluster) need_value "$1" "$@"; cluster=$2; shift 2 ;;
    --server-ip) need_value "$1" "$@"; server_ip=$2; shift 2 ;;
    --public-port) need_value "$1" "$@"; public_port=$2; shift 2 ;;
    --k3s-tag) need_value "$1" "$@"; k3s_tag=$2; shift 2 ;;
    --memory) need_value "$1" "$@"; memory=$2; shift 2 ;;
    --kubeconfig) need_value "$1" "$@"; kubeconfig=$2; shift 2 ;;
    -h | --help) sed -n '2,/^set /{/^set /d;s/^# \{0,1\}//;p}' "$0"; exit 0 ;;
    *) die "unknown word: $1 (see --help)" ;;
  esac
done
need_name "$cluster"
need_tools vx jq kubectl ip timeout
kubeconfig=${kubeconfig:-$HOME/.kube/config-vxlet-$cluster}
server_ip=${server_ip:-$(server_address)}
[ "$public_port" = none ] || [[ $server_ip =~ ^[0-9]+(\.[0-9]+){3}$ ]] || die "cannot tell the server's address: give --server-ip"
[[ $public_port =~ ^([0-9]{1,5}|none)$ ]] || die "--public-port $public_port is no port"
[[ $memory =~ ^[0-9]+[GM]$ ]] || die "--memory $memory is no size, such as 4G"

# It holds the cluster's admin key, so it never goes where git could pick it up.
mkdir -p "$(dirname "$kubeconfig")"
folder=$(cd "$(dirname "$kubeconfig")" && pwd)
kubeconfig=$folder/$(basename "$kubeconfig")
if git -C "$folder" rev-parse --is-inside-work-tree >/dev/null 2>&1; then
  die "$folder is inside a git repository: give --kubeconfig a place outside it"
fi
need_virtax

if [ "$public_port" != none ]; then
  range=$(vx range list --json | jq -r '[.ranges[] | select(.use == "ports") | .name][0] // empty')
  [ -n "$range" ] || die "the cluster has no range for ports: see [[cluster.ranges]] in cluster.toml.example, or give --public-port none"
fi

of_cluster=(--label "vxlet.dev/cluster=$cluster")
of_k3s=("${of_cluster[@]}" --label vxlet.dev/role=k3s)

# The pod network is shared with vxlet's pods, so it has no k3s role and
# k3s-down.sh leaves it.
network=$(ours network "$cluster" "" | one_id "vxlet-$cluster")
if [ -z "$network" ]; then
  say "making the network vxlet-$cluster"
  network=$(vx network create --name "vxlet-$cluster" "${of_cluster[@]}" --json | jq -r .id)
  made "$network" "the network"
fi

machine=$(ours machine "$cluster" k3s | one_id "k3s-$cluster")
if [ -z "$machine" ]; then
  data=$(ours disk "$cluster" k3s | one_id "k3s-data-$cluster")
  if [ -z "$data" ]; then
    say "making the data disk k3s-data-$cluster"
    data=$(vx disk create 20G --name "k3s-data-$cluster" "${of_k3s[@]}" --json | jq -r .id)
    made "$data" "the data disk"
  else
    say "using the data disk k3s-data-$cluster that is there"
  fi
  # The tag is in the name, so another version never boots from an old disk.
  boot_name=k3s-boot-$cluster-$k3s_tag
  boot=$(ours disk "$cluster" k3s | one_id "$boot_name")
  if [ -z "$boot" ]; then
    say "fetching docker.io/rancher/k3s:$k3s_tag"
    boot=$(vx disk from-image "docker.io/rancher/k3s:$k3s_tag" --name "$boot_name" "${of_k3s[@]}" --json | jq -r .id)
    made "$boot" "the boot disk"
  fi
  wait_disk "$data" "k3s-data-$cluster"
  wait_disk "$boot" "$boot_name"

  # The image's entrypoint is /bin/k3s, and the words after -- are its arguments.
  k3s=(
    server
    # The machine is the control plane alone: vxlet's virtual node runs the pods.
    --disable-agent
    --disable=traefik,servicelb,metrics-server,local-storage,gateway-api-crd
    --flannel-backend=none
    --disable-network-policy
    # By default k3s reaches kubelets only through a tunnel its own agent opens,
    # and refuses a node without one. vxlet has no such agent, so logs and exec
    # would fail with "failed to find Session for client".
    --egress-selector-mode=disabled
    # That also turns this off. Without it the API server calls metrics-server at
    # its Service address, which nothing in this machine routes.
    --kube-apiserver-arg=enable-aggregator-routing=true
    # The autoscaler looks every 15 s by default.
    --kube-controller-manager-arg=horizontal-pod-autoscaler-sync-period=5s
    # kubectl checks the certificate against the address in the kubeconfig.
    --tls-san "$server_ip"
    --write-kubeconfig-mode 644
  )
  say "making the machine k3s-$cluster"
  machine=$(vx machine create "$boot" --name "k3s-$cluster" "${of_k3s[@]}" \
    --cpus 2 --memory "$memory" --net "eth0=$network" --block "data=$data:/var/lib/rancher/k3s" \
    --when-it-ends restart --json -- "${k3s[@]}" | jq -r .id)
  made "$machine" "the machine"
else
  phase=$(vx machine get "$machine" --json | jq -r .phase)
  say "the machine k3s-$cluster is there ($phase)"
  case $phase in
    stopped) vx machine start "$machine" >&2 || true ;; # it may be on its way already
    hibernated) vx machine wake "$machine" >&2 || true ;;
    paused) vx machine resume "$machine" >&2 || true ;;
  esac
fi
timeout 180 vx machine wait "$machine" running >/dev/null ||
  die "the machine k3s-$cluster does not run. vx machine get $machine says what it waits for"

public=""
if [ "$public_port" != none ]; then
  port_name=k3s-api-$cluster
  port=$(ours port "$cluster" k3s | one_id "$port_name")
  if [ -z "$port" ]; then
    say "taking the public port $public_port"
    port=$(vx port allocate "$range" tcp --port "$public_port" --to "${machine}:eth0:6443" \
      --name "$port_name" "${of_k3s[@]}" --json | jq -r .id)
    made "$port" "the public port"
  else
    # It points nowhere after its machine was removed.
    vx port route "$port" --to "${machine}:eth0:6443" >/dev/null
  fi
  held=$(vx port get "$port" --json | jq -r .port)
  [ "$held" = "$public_port" ] || say "the API keeps the public port it has, $held"
  public=https://$server_ip:$held
fi
# On a single server, virtax takes in a public port only from outside: the server itself gets no answer there. It
# has a route to the machine's own address, which the machine keeps, and k3s puts that in its certificate as well.
address=$(vx machine get "$machine" --json | jq -r '[.shape.devices[] | select(.name == "eth0") | .address][0] // empty')
direct=${address:+https://$address:6443}
first=${public:-$direct}
[ -n "$first" ] || die "the machine $machine has no address"

# k3s writes the kubeconfig once its certificates are made. It passes through a
# file only this user can read, and takes its place once it is whole.
umask 077
draft=$(mktemp "$kubeconfig.XXXXXX")
trap 'rm -f "$draft"' EXIT
say "waiting for k3s to write its kubeconfig"
deadline=$((SECONDS + 180))
until vx machine fs read "$machine" /etc/rancher/k3s/k3s.yaml 2>/dev/null |
  sed "s#https://127\.0\.0\.1:6443#$first#" >"$draft" && grep -qF "server: $first" "$draft"; do
  [ $SECONDS -lt $deadline ] ||
    die "k3s wrote no kubeconfig in 3 minutes. Its log: vx machine logs $machine --tail 50"
  sleep 2
done
chmod 600 "$draft"

say "waiting for the API at $first${public:+${direct:+ or $direct}}"
deadline=$((SECONDS + 180)) url=""
until [ -n "$url" ]; do
  for at in $public $direct; do
    answer=$(kubectl --kubeconfig "$draft" --server "$at" --request-timeout=5s get --raw /readyz 2>&1) || true
    if [ "$answer" = ok ]; then url=$at; break; fi
  done
  [ -z "$url" ] || break
  if [ $SECONDS -ge $deadline ]; then
    # Asked again from inside, so that a closed port is not taken for a broken k3s.
    if vx machine exec "$machine" -- k3s kubectl get --raw /readyz >/dev/null 2>&1; then
      die "k3s is ready inside its machine, and nothing reaches it at $first${public:+ or ${direct:-its own address}} ($answer). Look at the firewall${public:+, and at vx port get $port}"
    fi
    die "k3s is not ready ($answer). Its log: vx machine logs $machine --tail 50"
  fi
  sleep 2
done
sed -i "s#server: $first#server: $url#" "$draft"
mv -f "$draft" "$kubeconfig"

say "k3s is ready at $url"
say "the kubeconfig is $kubeconfig (mode 600)"
[ -z "$public" ] || [ "$url" = "$public" ] || say "for another computer, copy it and put $public in its server line"
printf 'export KUBECONFIG=%q\n' "$kubeconfig"
