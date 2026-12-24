#!/usr/bin/env bash
# Links two servers by WireGuard, so that virtax has a private network between them whatever the provider's is like.
# worker-0 has 172.30.0.1 on it and also 172.30.0.11, for the control node; worker-1 has 172.30.0.2.
#
#   deploy/two-workers/link.sh key                                     prints this server's public key
#   deploy/two-workers/link.sh up 0|1 --peer ADDRESS --peer-key KEY    joins as worker-0 or worker-1
#   deploy/two-workers/link.sh down
#
# ADDRESS is where the other server is reached, on UDP port 51820. The private key stays in /etc/wireguard, for root.
set -euo pipefail
. "$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/lib.sh"
name=vxlet0 port=51820 folder=/etc/wireguard

key() {
  command -v wg >/dev/null || die "install wireguard-tools"
  sudo sh -c "umask 077; mkdir -p $folder; [ -s $folder/$name.key ] || wg genkey >$folder/$name.key"
  sudo sh -c "wg pubkey <$folder/$name.key"
}

do=${1:-}
[ $# -eq 0 ] || shift
case $do in
  key) key ;;
  up)
    me=${1:-} peer="" peer_key=""
    [[ $me =~ ^[01]$ ]] || die "say which worker this is: up 0 or up 1"
    shift
    while [ $# -gt 0 ]; do
      case $1 in
        --peer) need_value "$1" "$@"; peer=$2; shift 2 ;;
        --peer-key) need_value "$1" "$@"; peer_key=$2; shift 2 ;;
        *) die "unknown word: $1" ;;
      esac
    done
    [[ $peer =~ ^[0-9]+(\.[0-9]+){3}$ ]] || die "--peer needs the other server's address"
    [[ $peer_key =~ ^[A-Za-z0-9+/]{43}=$ ]] || die "--peer-key needs what \`link.sh key\` prints on the other server"
    key >/dev/null
    if [ "$me" = 0 ]; then mine="172.30.0.1/24, 172.30.0.11/32" theirs="172.30.0.2/32"; else mine="172.30.0.2/24" theirs="172.30.0.1/32, 172.30.0.11/32"; fi
    sudo sh -c "umask 077; cat >$folder/$name.conf" <<CONF
[Interface]
Address = $mine
ListenPort = $port
PostUp = wg set %i private-key $folder/$name.key

[Peer]
PublicKey = $peer_key
Endpoint = $peer:$port
AllowedIPs = $theirs
PersistentKeepalive = 25
CONF
    sudo systemctl enable -q "wg-quick@$name"
    sudo systemctl restart "wg-quick@$name"
    say "this server is worker-$me on the link: $mine"
    ;;
  down)
    sudo systemctl disable -q --now "wg-quick@$name" || true
    sudo rm -f "$folder/$name.conf" "$folder/$name.key"
    ;;
  *) sed -n '2,/^set /{/^set /d;s/^# \{0,1\}//;p}' "$0"; [ -z "$do" ] || exit 1 ;;
esac
