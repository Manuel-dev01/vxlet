#!/bin/sh
# Runs the agent's kernel tests (agent/guest/kernel_linux_test.go) against a real Linux kernel.
#
#   CGO_ENABLED=0 GOOS=linux go build -o DIR/agent ./agent
#   CGO_ENABLED=0 GOOS=linux go test -c -o DIR/guest.test ./agent/guest
#   cp "$(command -v nft)" DIR/nft          # or nft and lib/ as in agent/Containerfile
#   sudo test/netns/agent.sh DIR
#
# The agent writes /etc and the host name, so all of it happens in namespaces of its own, on a root
# whose changes go to memory and are gone at the end. Nothing of the host is changed.
set -eu
if [ "${1:-}" != --inside ]; then
  dir=$(cd "$1" && pwd)
  exec unshare --net --mount --uts --pid --fork --kill-child "$0" --inside "$dir"
fi
dir=$2
mount --make-rprivate /
top=$(mktemp -d)
mount -t tmpfs tmpfs "$top"
mkdir "$top/upper" "$top/work" "$top/root"
mount -t overlay overlay -o "lowerdir=/,upperdir=$top/upper,workdir=$top/work" "$top/root"
mkdir -p "$top/root/vxlet"
cp -r "$dir"/* "$top/root/vxlet/"
mount -t proc proc "$top/root/proc"
mount --rbind /dev "$top/root/dev"
mount -t tmpfs tmpfs "$top/root/run"
mount -t tmpfs tmpfs "$top/root/tmp"
ip link set lo up
exec chroot "$top/root" /usr/bin/env VXLET_AGENT=/vxlet/agent /vxlet/guest.test -test.v -test.run Kernel -test.timeout 60s
