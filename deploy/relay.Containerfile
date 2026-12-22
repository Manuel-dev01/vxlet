# The kubelet relay as an image for virtax's host services. The worker takes the
# files out and runs the program on the host, so the image holds one static binary.
#
#   CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath \
#     -ldflags "-s -w -X main.version=$TAG" -o out/relay/vxlet ./cmd/vxlet
#   podman build --platform linux/amd64 -f deploy/relay.Containerfile \
#     -t "ghcr.io/manuel-dev01/vxlet-kubelet-relay:$TAG" out/relay
#
# out/relay is the build context, so nothing else of the repository can get in.
FROM scratch
COPY vxlet /vxlet
# virtax adds --listen=, --config= and --worker= after these words.
ENTRYPOINT ["/vxlet", "relay"]
