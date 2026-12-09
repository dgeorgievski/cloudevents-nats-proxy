# Makefile for releasing podinfo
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

run:
	go run -ldflags "-s -w -X '$(MODULE)/pkg/version.REVISION=$(GIT_COMMIT)'" main.go  $(EXTRA_RUN_ARGS)

.PHONY: test
test:
	go test ./... -coverprofile cover.out

build:
	GIT_COMMIT=$$(git rev-list -1 HEAD) && go build  -ldflags "-s -w -X '$(MODULE)/pkg/version.REVISION=$$GIT_COMMIT'" -o ./bin/${NAME}

tidy:
	rm -f go.sum; go mod tidy

fmt:
	gofmt -l -s -w ./
	goimports -l -w ./


build-docker:
	docker build \
	 --build-arg REVISION="$(GIT_COMMIT)" \
	 -t $(DOCKER_IMAGE_NAME):$(VERSION) .

fast-docker:
	GIT_COMMIT=$$(git rev-list -1 HEAD) && CGO_ENABLED=0 go build -installsuffix cgo \
	-ldflags "-s -w -X '$(MODULE)/pkg/version.REVISION=$$GIT_COMMIT'" \
	-o bin/${NAME}

	docker build -t $(DOCKER_IMAGE_NAME):$(VERSION) -f Dockerfile.tilt .


test-docker:
	@echo "Coming soon"

push-docker:
	docker push $(DOCKER_IMAGE_NAME):$(VERSION)

version-get:
	@echo "Current version $(VERSION)"

.PHONY: version-set
version-set:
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

tag:
	git tag $(VERSION)
	git push origin $(VERSION)

.PHONY: pre-pr
pre-pr:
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
	docker build --build-arg REVISION="$$(git rev-parse HEAD)" -t local-pre-pr-check:ci .

