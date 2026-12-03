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

version-set:
	@next="$(TAG)" && \
	current="$(VERSION)" && \
	/usr/bin/sed -i "s/$$current/$$next/g" pkg/version/version.go && \
	/usr/bin/sed -i "s/appVersion: \"$$current\"/appVersion: \"$$next\"/g" deployment/helm/${NAME}/Chart.yaml && \
	/usr/bin/sed -i "s/tag: \"$$current\"/tag: \"$$next\"/g" deployment/helm/${NAME}/values.yaml && \
	/usr/bin/sed -i "s/$$current/$$next/g" deployment/kustomize/nats-events-proxy/overlays/cicd/kustomization.yaml && \
	echo "Version $$next set in code and helm"

tag:
	git tag $(VERSION)
	git push origin $(VERSION)
