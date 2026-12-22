#!/usr/bin/env bash
# Proves the kubelet path: a machine reaches the host's loopback through the relay,
# and is kept from the host's own address without it.
#
#   deploy/relay-check.sh [--server-ip ADDRESS]
#
# A test HTTPS server takes vxlet's place on 127.0.0.1:10250, so vxlet must not be
# running. What the check makes in virtax has the label
# vxlet.dev/cluster=relay-check, and is removed at the end, as is anything an
# earlier run left.
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=lib.sh
. "$here/lib.sh"

server_ip=""
while [ $# -gt 0 ]; do
  case $1 in
    --server-ip) need_value "$1" "$@"; server_ip=$2; shift 2 ;;
    -h | --help) sed -n '2,/^set /{/^set /d;s/^# \{0,1\}//;p}' "$0"; exit 0 ;;
    *) die "unknown word: $1 (see --help)" ;;
  esac
done
need_tools vx jq curl openssl python3 ip timeout
server_ip=${server_ip:-$(server_address)}
[[ $server_ip =~ ^[0-9]+(\.[0-9]+){3}$ ]] || die "cannot tell the server's address: give --server-ip"
need_virtax

service=vxlet-kubelet
relay=$(vx host-service list --json |
  jq -r --arg name "$service" '.hostServices[]? | select(.name == $name) | .address // .at')
[ -n "$relay" ] || die "the cluster has no host service $service: uncomment it in cluster.toml and run virtax-install up"

# opens ADDRESS PORT: whether the host itself can connect.
opens() { timeout 3 bash -c "exec 3<>/dev/tcp/$1/$2" 2>/dev/null; }
if opens 127.0.0.1 10250; then die "127.0.0.1:10250 is taken: stop vxlet for this check"; fi

check_cluster=relay-check
sweep() {
  local id
  for id in $(ours machine $check_cluster pod | jq -r '.[].id'); do
    timeout 60 vx machine stop "$id" --force --wait >/dev/null 2>&1 || true
    vx machine remove "$id" >/dev/null || say "left behind: the machine $id"
  done
  for id in $(ours disk $check_cluster pod | jq -r '.[].id'); do
    vx disk remove "$id" >/dev/null 2>&1 || { sleep 3; vx disk remove "$id" >/dev/null; } || say "left behind: the disk $id"
  done
  for id in $(ours network $check_cluster pod | jq -r '.[].id'); do
    vx network remove "$id" >/dev/null || say "left behind: the network $id"
  done
}

work=$(mktemp -d)
server=""
finish() {
  [ -z "$server" ] || kill "$server" 2>/dev/null || true
  rm -rf "$work"
  sweep
}
trap finish EXIT
trap 'exit 130' INT TERM
sweep

# The answer is new each time, so it can have come from nowhere else.
word=$(openssl rand -hex 16)
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 1 \
  -subj "/CN=vxlet-relay-check" -addext "subjectAltName=IP:$relay" \
  -keyout "$work/key.pem" -out "$work/cert.pem" 2>/dev/null || die "openssl made no certificate"
cat >"$work/server.py" <<'PYTHON'
import http.server, ssl, sys

folder, word = sys.argv[1:]

class Answer(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Length", str(len(word)))
        self.end_headers()
        self.wfile.write(word.encode())

    def log_message(self, *_):
        pass

server = http.server.ThreadingHTTPServer(("127.0.0.1", 10250), Answer)
context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
context.load_cert_chain(folder + "/cert.pem", folder + "/key.pem")
# The handshake waits for the connection's own thread, so that a caller who says
# nothing holds up nobody else.
server.socket = context.wrap_socket(server.socket, server_side=True, do_handshake_on_connect=False)
server.serve_forever()
PYTHON
python3 "$work/server.py" "$work" "$word" 2>"$work/server.log" &
server=$!
for _ in $(seq 20); do
  got=$(curl -fsk --max-time 2 https://127.0.0.1:10250/ || true)
  [ "$got" != "$word" ] || break
  sleep 0.5
done
[ "$got" = "$word" ] || die "the test server does not answer on the host: $(tail -n 1 "$work/server.log")"
say "ok    the test HTTPS server answers on the host at 127.0.0.1:10250"

mine=(--label "vxlet.dev/cluster=$check_cluster" --label vxlet.dev/role=pod)
network=$(vx network create --name $check_cluster "${mine[@]}" --json | jq -r .id)
made "$network" "the network"
disk=$(vx disk from-image docker.io/library/alpine:3.21 --name $check_cluster "${mine[@]}" --json | jq -r .id)
made "$disk" "the disk"
wait_disk "$disk" $check_cluster
machine=$(vx machine create "$disk" --name $check_cluster "${mine[@]}" --memory 256M \
  --net "eth0=$network" --json -- sleep 3600 | jq -r .id)
made "$machine" "the machine"
timeout 120 vx machine wait "$machine" running >/dev/null || die "the machine does not run: vx machine get $machine"

inside() { timeout 30 vx machine exec "$machine" -- "$@"; }

# Asked a few times: the machine's network comes up a moment after it runs.
got=""
for _ in $(seq 10); do
  got=$(inside wget --no-check-certificate -T 5 -q -O - "https://$relay:10250/" 2>"$work/wget.log" || true)
  [ "$got" != "$word" ] || break
  sleep 2
done
if [ "$got" != "$word" ]; then
  say "FAIL  the machine got no answer through the relay at $relay:10250: $(tail -n 1 "$work/wget.log")"
  say "      The relay's log: sudo tail /var/lib/virtax/services/host/$service/log"
  say "      If it says that the target cannot be reached, the service may have a loopback of its own. These two then differ:"
  say "        sudo readlink /proc/self/ns/net; sudo readlink /proc/\$(pgrep -u virtax-$service | head -n 1)/ns/net"
  exit 1
fi
say "ok    a machine reaches it through the relay at $relay:10250, over TLS"

# seen_from_inside ADDRESS PORT: prints open or closed. It says so in words, since
# an exit code alone could also mean that the command never ran.
seen_from_inside() {
  local seen
  seen=$(inside sh -c "if nc -z -w 3 $1 $2 2>/dev/null; then echo open; else echo closed; fi" </dev/null || true)
  case $seen in open | closed) echo "$seen" ;; *) die "could not look from inside the machine at $1:$2" ;; esac
}

# The control. The same look must find the relay open, or "closed" means nothing.
seen=$(seen_from_inside "$relay" 10250)
[ "$seen" = open ] || die "nc finds the relay $seen, and wget got through it: this check cannot tell"
looked=0
for port in 22 7400; do
  # A port that is closed to the host as well would prove nothing.
  opens "$server_ip" "$port" || { say "skip  $server_ip:$port is not open to the host itself"; continue; }
  looked=$((looked + 1))
  seen=$(seen_from_inside "$server_ip" "$port")
  if [ "$seen" = open ]; then
    say "FAIL  a machine reaches $server_ip:$port: the node guard does not hold, or this address is not the host's own"
    exit 1
  fi
  say "ok    a machine is kept from $server_ip:$port, which is open to the host"
done
[ $looked -gt 0 ] || die "neither 22 nor 7400 of $server_ip is open to the host, so the node guard was not tried"
say "the relay carries connections to the host's loopback, and is needed: the host's own address is closed to machines"
