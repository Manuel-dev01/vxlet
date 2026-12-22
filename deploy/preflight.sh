#!/usr/bin/env bash
# Checks that this server can take virtax and vxlet, and prints a table for
# PROGRESS.md. It installs and changes nothing.
#
#   deploy/preflight.sh
#
# Exits with 1 when something required is missing. A "warn" row does not stop the
# install, and says what it costs.
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=lib.sh
. "$here/lib.sh"
case ${1:-} in
  "") ;;
  -h | --help) sed -n '2,/^set /{/^set /d;s/^# \{0,1\}//;p}' "$0"; exit 0 ;;
  *) die "unknown word: $1 (it takes none)" ;;
esac

rows=() missing=0 warned=0
row() { rows+=("| $1 | $2 | $3 | $4 |"); }
ok() { row "$1" "$2" "$3" ok; }
warn() { row "$1" "$2" "$3" "**warn**"; warned=$((warned + 1)); }
bad() { row "$1" "$2" "$3" "**missing**"; missing=$((missing + 1)); }

# at_least HAVE WANT: compares versions such as 6.17 and 7.0.0-14-generic.
at_least() { [ "$(printf '%s\n%s\n' "$2" "$1" | sort -V | head -n 1)" = "$2" ]; }

as_root=no
if [ "$(id -u)" = 0 ] || sudo -n true 2>/dev/null; then as_root=yes; fi
root() { if [ "$(id -u)" = 0 ]; then "$@"; else sudo -n "$@"; fi; }

# The server itself.
system=$(. /etc/os-release 2>/dev/null && printf %s "${PRETTY_NAME:-unknown}") || system=unknown
if [[ $system == Ubuntu\ 26.04* ]]; then ok System "$system" "Ubuntu 26.04"
else warn System "$system" "Ubuntu 26.04; virtax also takes other Debian and Fedora kinds, not tried with vxlet"; fi

arch=$(uname -m)
if [ "$arch" = x86_64 ]; then ok Architecture "$arch" x86_64
else bad Architecture "$arch" "x86_64: vxlet's images are built for it alone"; fi

kernel=$(uname -r)
if at_least "$kernel" 6.17; then ok Kernel "$kernel" "6.17 or later"
else bad Kernel "$kernel" "6.17 or later"; fi

if [ -d "/lib/modules/$kernel/build" ]; then ok "Kernel headers" present "for the host module"
else warn "Kernel headers" absent "\`up\` installs linux-headers-$kernel if the archive has it"; fi

libc=$(getconf GNU_LIBC_VERSION 2>/dev/null | cut -d' ' -f2) || libc=""
if [ -n "$libc" ] && at_least "$libc" 2.34; then ok glibc "$libc" "2.34 or later"
else bad glibc "${libc:-none}" "2.34 or later"; fi

if [ -d /run/systemd/system ]; then ok systemd running running; else bad systemd "not running" running; fi

if [ $as_root = yes ]; then ok sudo "without a password" "without a password"
else bad sudo "asks for a password" "without a password: virtax-install needs it over ssh"; fi

# Opened for reading and writing, as a hypervisor does: that it exists is not enough.
opens_kvm='exec 3<>/dev/kvm'
if [ ! -c /dev/kvm ]; then
  bad /dev/kvm absent "present: turn virtualization on in the BIOS, or take another server type"
elif bash -c "$opens_kvm" 2>/dev/null; then ok /dev/kvm "opens" "opens for reading and writing"
elif [ $as_root = yes ] && root bash -c "$opens_kvm" 2>/dev/null; then
  ok /dev/kvm "opens for root" "opens for root, whom the worker runs as"
else bad /dev/kvm "does not open" "opens for reading and writing"; fi

# Size. The floors are what one k3s machine and a few pods need, and the targets
# are what the density runs need.
cores=$(nproc)
if [ "$cores" -ge 8 ]; then ok Processors "$cores" "8 or more"
elif [ "$cores" -ge 4 ]; then warn Processors "$cores" "8 or more for the density runs"
else bad Processors "$cores" "4 at least, 8 or more for the density runs"; fi

memory=$(awk '/^MemTotal/ {printf "%d", $2 / 1048576 + 0.5}' /proc/meminfo)
if [ "$memory" -ge 60 ]; then ok Memory "$memory GiB" "64 GB or more"
elif [ "$memory" -ge 15 ]; then warn Memory "$memory GiB" "64 GB or more for the density runs"
else bad Memory "$memory GiB" "16 GB at least, 64 GB or more for the density runs"; fi

# The pool is one file under /var/lib/virtax, and takes what its size says.
pool_at=/var/lib
free=$(df -BG --output=avail "$pool_at" | tail -n 1 | tr -dc 0-9)
if [ -e /var/lib/virtax ]; then ok Disk "$free GiB free on $pool_at" "virtax is installed: its pool is counted already"
elif [ "$free" -ge 640 ]; then ok Disk "$free GiB free on $pool_at" "640 GiB: the 600GiB pool of cluster.toml.example and 40 beside it"
elif [ "$free" -ge 120 ]; then warn Disk "$free GiB free on $pool_at" "640 GiB. Set the pool's size in cluster.toml to $((free - 40))GiB or less"
else bad Disk "$free GiB free on $pool_at" "120 GiB at least"; fi

# The network.
route=$(ip -4 route get 1.1.1.1 2>/dev/null | head -n 1) || route=""
card=$(sed -n 's/.* dev \([^ ]*\).*/\1/p' <<<"$route")
address=$(server_address) || address=""
if [ -z "$card" ] || [ -z "$address" ]; then
  bad "Outside card" "no route out" "an Ethernet card with the server's address"
elif [ "$(cat "/sys/class/net/$card/type" 2>/dev/null)" != 1 ] || [ -e "/sys/class/net/$card/tun_flags" ]; then
  bad "Outside card" "$card" "an Ethernet card: a tunnel's address cannot be the server's"
else ok "Outside card" "$card, $address" "an Ethernet card with the server's address"; fi

# Ports. The listeners of virtax and vxlet are fine: this may run again after the install.
listeners=""
if command -v ss >/dev/null; then
  if [ $as_root = yes ]; then listeners=$(root ss -Hlntup); else listeners=$(ss -Hlntup); fi
fi
# taken FIRST LAST LOOPBACK: who listens in the span, as "address:port program".
# With LOOPBACK=no, a listener on loopback alone is in nobody's way.
taken() {
  awk -v first="$1" -v last="$2" -v loopback="$3" '
    { at = $5; port = at; sub(/.*:/, "", port); port += 0
      if (port < first || port > last || /"(virtax|vxlet")/) next
      if (loopback == "no" && at ~ /^(127\.|\[::1\])/) next
      who = "?"; if (match($0, /\(\("[^"]+"/)) who = substr($0, RSTART + 3, RLENGTH - 4)
      printf "%s%s by %s", (n++ ? ", " : ""), at, who }' <<<"$listeners"
}
port_row() { # NAME FIRST LAST LOOPBACK WHAT-FOR
  local by
  if [ -z "$listeners" ]; then bad "$1" "ss shows nothing" "$5"; return; fi
  by=$(taken "$2" "$3" "$4")
  if [ -z "$by" ]; then ok "$1" free "$5"; else bad "$1" "$by" "free: $5"; fi
}
port_row "Port 7400" 7400 7400 no "the virtax API"
port_row "Port 80" 80 80 no "virtax hosts"
port_row "Port 443" 443 443 no "virtax hosts"
port_row "Ports 30000-32767" 30000 32767 no "public ports, the k3s API on 30643 among them"
port_row "Port 10250" 10250 10250 yes "vxlet's kubelet server on loopback, and the relay"

# Firewalls. virtax changes none, and names the rules it needs.
if [ $as_root = yes ]; then
  if command -v ufw >/dev/null && root ufw status 2>/dev/null | grep -q '^Status: active'; then
    warn Firewall "ufw is on" "off, or with the rules that \`up\` prints"
  elif command -v iptables >/dev/null && root iptables -S FORWARD 2>/dev/null | grep -qx -- '-P FORWARD DROP'; then
    warn Firewall "FORWARD drops (Docker sets this)" "it accepts, or machines reach nothing outside"
  else ok Firewall "nothing in the way" "ufw off, FORWARD accepts"; fi
fi

# The tools of a developer.
wanted=$(awk '$1 == "go" {print $2; exit}' "$here/../go.mod")
if go=$(cd / && go env GOVERSION 2>/dev/null) && at_least "${go#go}" "$wanted"; then ok Go "${go#go}" "$wanted or later"
else bad Go "${go:-none}" "$wanted or later"; fi

absent=()
for tool in git gh jq curl openssl python3 podman kubectl; do
  command -v "$tool" >/dev/null || absent+=("$tool")
done
if [ ${#absent[@]} -eq 0 ]; then ok Tools "all there" "git gh jq curl openssl python3 podman kubectl"
else bad Tools "without ${absent[*]}" "git gh jq curl openssl python3 podman kubectl"; fi

if handle=$(gh api user -q .login 2>/dev/null) && [ -n "$handle" ]; then ok "GitHub login" "$handle" "gh is signed in"
else bad "GitHub login" none "gh is signed in: gh auth login"; fi

name=$(git config --get user.name 2>/dev/null) || name=""
email=$(git config --get user.email 2>/dev/null) || email=""
# The table may be pasted where others read it, so the address is not in it.
if [ -n "$name" ] && [ -n "$email" ]; then ok "Git identity" set "user.name and user.email"
else bad "Git identity" "not complete" "git config --global user.name and user.email"; fi

printf '| Check | Found | Needed | Result |\n|---|---|---|---|\n'
printf '%s\n' "${rows[@]}"
printf '\nChecked %s: %d missing, %d warnings.\n' "$(date -u +%Y-%m-%dT%H:%MZ)" "$missing" "$warned"
[ $missing -eq 0 ]
