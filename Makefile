BIN_DIR        := bin
REGISTRY       := ghcr.io/nice-pink
TAG            ?= latest

DEPLOY_OBSERVER_IMG := $(REGISTRY)/deploy-observer:$(TAG)
POD_KILLER_IMG      := $(REGISTRY)/deploy-observer/pod-killer:$(TAG)

GO_BUILD_FLAGS := -trimpath -ldflags="-s -w"
GOFLAGS_ENV    := CGO_ENABLED=0

.PHONY: all build deploy-observer pod-killer \
        images image-deploy-observer image-pod-killer \
        test clean

all: build

## build: compile both binaries to bin/
build: deploy-observer pod-killer

deploy-observer:
	$(GOFLAGS_ENV) go build $(GO_BUILD_FLAGS) -o $(BIN_DIR)/deploy-observer ./cmd/deploy-observer

pod-killer:
	$(GOFLAGS_ENV) go build $(GO_BUILD_FLAGS) -o $(BIN_DIR)/pod-killer ./cmd/pod-killer

## images: build both container images
images: image-deploy-observer image-pod-killer

image-deploy-observer:
	docker build -f cmd/deploy-observer/Dockerfile -t $(DEPLOY_OBSERVER_IMG) .

image-pod-killer:
	docker build -f cmd/pod-killer/Dockerfile -t $(POD_KILLER_IMG) .

## test: run the test suite
test:
	go test ./...

## clean: remove build artifacts
clean:
	rm -rf $(BIN_DIR)
