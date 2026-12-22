#!/usr/bin/env bash
# Regenerates virtax-go/gen from virtax-go/proto.
#
# The protos name no Go package. The control protos share one directory, but each file is a proto
# package of its own and most define GetRequest, ListAnswer and so on, so a mapping by directory
# would make them collide. Every file is therefore mapped by hand here.
#
# Needs buf, protoc-gen-go and protoc-gen-go-grpc on PATH (make tools).
set -euo pipefail
cd "$(dirname "$0")"
MOD=github.com/Manuel-dev01/vxlet/virtax-go/gen

template=$(mktemp ./buf.gen.XXXXXX.yaml)
trap 'rm -f "$template"' EXIT
{
  echo "version: v2"
  echo "managed:"
  echo "  enabled: true"
  echo "  override:"
  map() { printf '    - {file_option: go_package, path: %s, value: "%s/%s"}\n' "$1" "$MOD" "$2"; }
  for f in proto/control/api/proto/virtax/control/*.proto; do
    b=$(basename "$f" .proto)
    map "virtax/control/$b.proto" "control/$b;${b//_/}pb"
  done
  for f in proto/cluster/proto/virtax/cluster/*.proto; do
    map "virtax/cluster/$(basename "$f")" "cluster;clusterpb"
  done
  # The shared messages are modelpb, so that they read apart from the Machine service's machinepb.
  map virtax/machine/machine.proto "machine;modelpb"
  map virtax/machine/model.proto "machine;modelpb"
  map virtax/not_given.proto "virtax;virtaxpb"
  for f in proto/guest/init/proto/virtax/init/*.proto; do
    map "virtax/init/$(basename "$f")" "init;initpb"
  done
  map virtax/files/files.proto "files;filespb"
  echo "plugins:"
  for p in go go-grpc; do
    echo "  - {local: protoc-gen-$p, out: gen, opt: [module=$MOD]}"
  done
} > "$template"

rm -rf gen
buf generate --template "$template"
