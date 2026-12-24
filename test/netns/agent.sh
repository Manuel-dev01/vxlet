#!/bin/sh
# Runs the agent's kernel tests (agent/guest/*_linux_test.go), and those of its program, against a real Linux kernel.
#
#   CGO_ENABLED=0 GOOS=linux go build -o DIR/agent ./agent
#   CGO_ENABLED=0 GOOS=linux go test -c -o DIR/guest.test ./agent/guest
#   CGO_ENABLED=0 GOOS=linux go test -c -o DIR/agent.test ./agent
#   cp "$(command -v nft)" DIR/nft          # or nft and lib/ as in agent/Containerfile
#   sudo test/netns/agent.sh DIR [REGEXP]
#
# The agent writes /etc and the host name, so all of it happens in namespaces of its own, on a root
# whose changes go to memory and are gone at the end. The host is left with nothing changed: the one thing made
# there is a cgroup, which is removed. The tests of containers need busybox.
set -eu
if [ "${1:-}" != --inside ]; then
  dir=$(cd "$1" && pwd)
  only=${2:-Kernel}
  group=
  if [ -w /sys/fs/cgroup/cgroup.subtree_control ]; then
    group=/sys/fs/cgroup/vxlet-agent-test-$$
    mkdir "$group" "$group/tests"
    trap 'find "$group" -depth -type d -exec rmdir {} \; || true' EXIT
  fi
  # The cgroup is the root of the tests' cgroup namespace. In a machine the agent's is the kernel's own root, which may
  # have processes. This one may not, so they go one further down once the namespace is there.
  sh -c '
    group=$1; shift
    [ -z "$group" ] || echo $$ >"$group/cgroup.procs"
    exec unshare --cgroup sh -c '\''
      group=$1; shift
      [ -z "$group" ] || echo $$ >"$group/tests/cgroup.procs"
      exec unshare --net --mount --uts --pid --fork --kill-child "$@"
    '\'' sh "$group" "$@"
  ' sh "$group" "$0" --inside "$dir" "$only"
  exit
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
mount -t sysfs sysfs "$top/root/sys"
# Not the host's own /dev: files are made in it.
mount -t tmpfs tmpfs "$top/root/dev"
for name in null zero full random urandom tty; do
  : >"$top/root/dev/$name"
  mount --bind "/dev/$name" "$top/root/dev/$name"
done
mkdir "$top/root/dev/pts" "$top/root/dev/shm"
mount -t devpts -o newinstance,ptmxmode=0666 devpts "$top/root/dev/pts"
ln -s pts/ptmx "$top/root/dev/ptmx"
mount -t tmpfs tmpfs "$top/root/dev/shm"
ln -s /proc/self/fd "$top/root/dev/fd"
for n in 0:stdin 1:stdout 2:stderr; do ln -s "/proc/self/fd/${n%%:*}" "$top/root/dev/${n#*:}"; done
mount -t tmpfs tmpfs "$top/root/run"
mount -t tmpfs tmpfs "$top/root/tmp"
ip link set lo up
# The root of the mount namespace itself, as in a machine: who joins the namespace from another one gets there.
cd "$top/root"
pivot_root . .
umount -l .
cd /
exec /bin/sh -c '
  failed=0
  VXLET_AGENT=/vxlet/agent /vxlet/guest.test -test.v -test.run "$1" -test.timeout 180s || failed=1
  if [ -x /vxlet/agent.test ] && [ "$1" = Kernel ]; then /vxlet/agent.test -test.v -test.timeout 120s || failed=1; fi
  exit $failed
' sh "$3"
