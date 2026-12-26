#!/usr/bin/env bash
# Shares a directory of this server as a bucket, with the small server in bucket/. Two virtax workers can have it as
# their pool where the kernel has no NVMe target for nvme-target.sh. For trials: there is one copy of the data, on one
# disk of one server.
#
#   deploy/two-workers/bucket.sh up --at ADDRESS             on worker-0: serves it on ADDRESS:9443, over TLS
#   deploy/two-workers/bucket.sh ca                          on worker-0: prints the certificate that signs for it
#   deploy/two-workers/bucket.sh trust CA --at ADDRESS       on worker-1: trusts that certificate, kept in the file CA
#   deploy/two-workers/bucket.sh pool                        on worker-0: prints the pool for cluster.toml, KEY INCLUDED
#   deploy/two-workers/bucket.sh down [--remove-data]
#
# ADDRESS is worker-0's on the private network. The certificate signs for one name alone, and its key is thrown away.
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$here/../lib.sh"
name=bucket.vxlet.test etc=/etc/vxlet-bucket data=/var/lib/vxlet-bucket unit=/etc/systemd/system/vxlet-bucket.service
trusted=/usr/local/share/ca-certificates/vxlet-bucket.crt

do=${1:-} at="" ca="" remove=""
[ $# -eq 0 ] || shift
while [ $# -gt 0 ]; do
  case $1 in
    --at) need_value "$1" "$@"; at=$2; shift 2 ;;
    --remove-data) remove=yes; shift ;;
    -*) die "unknown word: $1" ;;
    *) ca=$1; shift ;;
  esac
done
need_at() { [[ $at =~ ^[0-9]+(\.[0-9]+){3}$ ]] || die "--at needs worker-0's address on the private network"; }

# virtax puts the bucket's name in front of the endpoint's, so both names have to be found.
trust() { # CA-FILE
  openssl x509 -in "$1" -noout || die "$1 is no certificate"
  sudo install -m 644 "$1" "$trusted"
  sudo update-ca-certificates >/dev/null 2>&1
  sudo sed -i "/ $name /d" /etc/hosts
  echo "$at $name pool.$name" | sudo tee -a /etc/hosts >/dev/null
}

certificates() {
  local work
  work=$(mktemp -d)
  (
    cd "$work"
    umask 077
    local new=(-newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes)
    openssl req -x509 "${new[@]}" -days 90 -subj "/CN=vxlet trial bucket" -keyout ca.key -out ca.pem \
      -addext "nameConstraints=critical,permitted;DNS:$name"
    openssl req "${new[@]}" -subj "/CN=$name" -keyout key.pem -out request.pem
    printf 'subjectAltName=DNS:%s,DNS:pool.%s\nextendedKeyUsage=serverAuth\n' "$name" "$name" >names
    openssl x509 -req -in request.pem -CA ca.pem -CAkey ca.key -CAcreateserial -days 90 -extfile names -out cert.pem
    echo "BUCKET_KEY=vxlet:$(openssl rand -hex 24)" >env
  ) 2>/dev/null || die "openssl could not make the certificates"
  sudo install -d -m 755 "$etc"
  sudo install -m 600 "$work/key.pem" "$work/env" "$etc/"
  sudo install -m 644 "$work/cert.pem" "$work/ca.pem" "$etc/"
  rm -r "$work"
}

case $do in
  up)
    need_at
    need_tools go openssl curl
    (cd "$here" && CGO_ENABLED=0 go build -trimpath -o /tmp/vxlet-bucket ./bucket)
    sudo install -m 755 /tmp/vxlet-bucket /usr/local/bin/vxlet-bucket
    rm /tmp/vxlet-bucket
    sudo test -f "$etc/env" || certificates
    trust "$etc/ca.pem"
    sudo tee "$unit" >/dev/null <<UNIT
[Unit]
Description=A bucket for a trial of two virtax workers
After=network-online.target wg-quick@vxlet0.service
Wants=network-online.target

[Service]
EnvironmentFile=$etc/env
ExecStart=/usr/local/bin/vxlet-bucket --dir $data --listen $at:9443 --cert $etc/cert.pem --cert-key $etc/key.pem
Restart=always
RestartSec=1

[Install]
WantedBy=multi-user.target
UNIT
    sudo systemctl daemon-reload
    sudo systemctl enable -q vxlet-bucket
    sudo systemctl restart vxlet-bucket
    for _ in $(seq 20); do
      # Without a key it has to refuse.
      [ "$(curl -s -o /dev/null -w '%{http_code}' "https://pool.$name:9443/")" = 403 ] && { say "the bucket is served on $at:9443"; exit 0; }
      sleep 0.5
    done
    die "the bucket does not answer: journalctl -u vxlet-bucket"
    ;;
  ca) cat "$etc/ca.pem" ;;
  trust)
    need_at
    [ -n "$ca" ] || die "say in which file the certificate is"
    trust "$ca"
    ;;
  pool)
    secret=$(sudo sed -n 's/^BUCKET_KEY=vxlet://p' "$etc/env")
    [ -n "$secret" ] || die "run \`bucket.sh up\` first"
    cat <<POOL
[cluster.worker.storage.pools.shared]
store = "s3"
endpoint = "https://$name:9443"
bucket = "pool"
prefix = "vxlet/shared"
region = "trial"
size = "400GiB"
key = { id = "vxlet", secret = "$secret" }
POOL
    ;;
  down)
    sudo systemctl disable -q --now vxlet-bucket 2>/dev/null || true
    sudo rm -f "$unit" /usr/local/bin/vxlet-bucket "$trusted"
    sudo update-ca-certificates --fresh >/dev/null 2>&1
    sudo sed -i "/ $name /d" /etc/hosts
    sudo systemctl daemon-reload
    if [ -n "$remove" ]; then sudo rm -rf "$data" "$etc"; fi
    ;;
  *) sed -n '2,/^set /{/^set /d;s/^# \{0,1\}//;p}' "$0"; [ -z "$do" ] || exit 1 ;;
esac
