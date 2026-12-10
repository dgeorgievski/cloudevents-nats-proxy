# Makefile for cloudevents-nats-proxy
#
# The release version is controlled from pkg/version
TAG?=latest
NAME:=nats-events-proxy
MODULE:=github.com/dgeorgievski/cloudevents-nats-proxy
DOCKER_REPOSITORY:=ghcr.io/dgeorgievski
IMAGE_NAME:=cloudevents-nats-proxy
DOCKER_IMAGE_NAME:=$(DOCKER_REPOSITORY)/$(IMAGE_NAME)
GIT_COMMIT:=$(shell git describe --dirty --always)
VERSION:=$(shell grep 'VERSION' pkg/version/version.go | awk '{ print $$4 }' | tr -d '"')
EXTRA_RUN_ARGS?=
LDFLAGS=-ldflags "-s -w -X '$(MODULE)/pkg/version.REVISION=$(GIT_COMMIT)'"

.DEFAULT_GOAL := help

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-15s\033[0m %s\n", $$1, $$2}'

run: ## Run the application locally
	go run $(LDFLAGS) main.go $(EXTRA_RUN_ARGS)

.PHONY: test
test: ## Run tests with coverage
	go test ./... -race -count=1 -coverprofile cover.out

build: ## Build the binary
	go build $(LDFLAGS) -o ./bin/$(NAME)

tidy: ## Tidy go modules
	go mod tidy

fmt: ## Format and lint Go code
	gofmt -l -s -w ./
	goimports -l -w ./

build-docker: ## Build Docker image with version tag
	docker build \
	 --build-arg REVISION="$(GIT_COMMIT)" \
	 -t $(DOCKER_IMAGE_NAME):$(VERSION) .

fast-docker: ## Build binary locally then Docker image (no multi-stage build)
	CGO_ENABLED=0 go build -installsuffix cgo \
	$(LDFLAGS) \
	-o bin/$(NAME)

	docker build -t $(DOCKER_IMAGE_NAME):$(VERSION) -f Dockerfile.tilt .

test-docker: ## Run tests in Docker (not yet implemented)
	@echo "Coming soon"

push-docker: ## Push Docker image to registry
	docker push $(DOCKER_IMAGE_NAME):$(VERSION)

version-get: ## Print current version
	@echo "Current version $(VERSION)"

.PHONY: version-set
version-set: ## Set version in code and kustomize (usage: make version-set TAG=x.y.z)
	@next="$(TAG)" && \
	current="$(VERSION)" && \
	escaped="$$(printf '%s' "$$current" | sed 's/\./\\./g')" && \
	grep -qF "$$current" pkg/version/version.go && \
	vtmp="$$(mktemp)" && \
	trap 'rm -f "$$vtmp" "$$ktmp"' EXIT && \
	sed "s/$$escaped/$$next/g" pkg/version/version.go > "$$vtmp" && \
	grep -qF "$$next" "$$vtmp" && \
	ktmp="$$(mktemp)" && \
	sed -E "s/^([[:space:]]*newTag:[[:space:]]*).*/\1$$next/" deployment/kustomize/cloudevents-nats-proxy/overlays/dev/kustomization.yaml > "$$ktmp" && \
	grep -qF "newTag: $$next" "$$ktmp" && \
	cat "$$vtmp" > pkg/version/version.go && \
	cat "$$ktmp" > deployment/kustomize/cloudevents-nats-proxy/overlays/dev/kustomization.yaml && \
	rm "$$vtmp" "$$ktmp" && \
	echo "Version $$next set in code and kustomize"

tag: ## Tag and push current version
	git tag $(VERSION)
	git push origin $(VERSION)

.PHONY: pre-pr
pre-pr: ## Run all pre-PR checks (lint, test, vet, docker build)
	@echo "=== 1. LINT ==="
	@test -z "$$(gofmt -l -s .)" || (echo "gofmt failed:"; gofmt -l -s .; exit 1)
	@test -z "$$(goimports -l .)" || (echo "goimports failed:"; goimports -l .; exit 1)
	go vet ./...
	staticcheck ./...
	@echo "=== 2. TESTS & COVERAGE ==="
	go test ./... -race -count=1 -coverprofile=cover.out -covermode=atomic && ./scripts/check-coverage.sh cover.out 70; \
	status=$$?; rm -f cover.out; exit $$status
	@echo "=== 3. GOVULNCHECK ==="
	govulncheck ./...
	@echo "=== 4. DOCKER BUILD ==="
	docker build --build-arg REVISION="$(GIT_COMMIT)" -t local-pre-pr-check:ci .

