# The kubelet relay as an image for virtax's host services. The worker takes the
# files out and runs the program on the host, so the image holds one static binary.
#
#   make relay-image VERSION=v0.1.0
#
# bin/relay-image is the build context, so nothing else of the repository can get in.
FROM scratch
COPY vxlet /vxlet
# virtax adds --listen=, --config= and --worker= after these words.
ENTRYPOINT ["/vxlet", "relay"]
