# Both Go modules are built, tested and checked: the root, and the SDK in virtax-go.
MODULES  := . virtax-go
VERSION  ?= $(shell git describe --tags --always --dirty)
REGISTRY ?= ghcr.io/manuel-dev01
LDFLAGS  := -s -w -X main.version=$(VERSION)

BUF_VERSION         := v1.76.0
GEN_GO_VERSION      := v1.36.12
GEN_GO_GRPC_VERSION := v1.6.2
STATICCHECK_VERSION := v0.8.2

.PHONY: build test lint proto tools agent-image relay-image e2e

build:
	mkdir -p bin
	@for c in vxlet kubectl-vxlet; do \
	  if [ -d cmd/$$c ]; then echo "build $$c"; go build -trimpath -ldflags '$(LDFLAGS)' -o bin/ ./cmd/$$c || exit 1; fi; done
	@if ls agent/*.go >/dev/null 2>&1; then echo "build agent"; \
	  CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags '$(LDFLAGS)' -o bin/agent ./agent; fi

test:
	@for m in $(MODULES); do (cd $$m && go test ./...) || exit 1; done

# The agent is for Linux alone, so it is vetted for Linux wherever this runs.
lint:
	@out=$$(gofmt -l $$(git ls-files '*.go' | grep -v -e '\.pb\.go$$')); test -z "$$out" || { echo "gofmt: $$out"; exit 1; }
	@for m in $(MODULES); do (cd $$m && GOOS=linux go vet ./... && GOOS=linux staticcheck ./...) || exit 1; done

proto:
	cd virtax-go && ./gen.sh
	cd api && buf generate

tools:
	go install github.com/bufbuild/buf/cmd/buf@$(BUF_VERSION)
	go install google.golang.org/protobuf/cmd/protoc-gen-go@$(GEN_GO_VERSION)
	go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@$(GEN_GO_GRPC_VERSION)
	go install honnef.co/go/tools/cmd/staticcheck@$(STATICCHECK_VERSION)

# Each builds an image and leaves it on this machine. Pushing it is a step of its own.
agent-image:
	mkdir -p bin/agent-image
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags '$(LDFLAGS)' -o bin/agent-image/agent ./agent
	podman build --platform linux/amd64 -f agent/Containerfile -t $(REGISTRY)/vxlet-agent:$(VERSION) bin/agent-image

relay-image:
	mkdir -p bin/relay-image
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags '$(LDFLAGS)' -o bin/relay-image/vxlet ./cmd/vxlet
	podman build --platform linux/amd64 -f deploy/relay.Containerfile -t $(REGISTRY)/vxlet-kubelet-relay:$(VERSION) bin/relay-image

# On a cluster where vxlet runs, with KUBECONFIG set. All of it runs, and it fails when one part did.
E2E ?= parity containers restart net expose relay guestbook forkscale prime storage move controls
e2e: build
	@export RUN=$$(date +%m%d-%H%M%S) PATH="$(CURDIR)/bin:$$PATH"; failed=; \
	  for s in $(E2E); do echo "== $$s"; test/e2e/$$s.sh || failed="$$failed $$s"; done; test -z "$$failed" || { echo "failed:$$failed"; exit 1; }
