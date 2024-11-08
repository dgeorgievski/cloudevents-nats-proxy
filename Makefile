# Makefile for releasing podinfo
#
# The release version is controlled from pkg/version

TAG?=latest
NAME:=nats-events-proxy
DOCKER_REPOSITORY:=registry.gitlab.casa-systems.com/dimitar.georgievski
DOCKER_IMAGE_NAME:=$(DOCKER_REPOSITORY)/$(NAME)
GIT_COMMIT:=$(shell git describe --dirty --always)
VERSION:=$(shell grep 'VERSION' pkg/version/version.go | awk '{ print $$4 }' | tr -d '"')
EXTRA_RUN_ARGS?=

# docker push registry.gitlab.casa-systems.com/dimitar.georgievski/5g-metrics
run:
	go run -ldflags "-s -w -X 'gitlab.casa-systems.com/dimitar.georgievski/$(NAME)/pkg/version.REVISION=$(GIT_COMMIT)'" main.go  $(EXTRA_RUN_ARGS)

.PHONY: test
test:
	go test ./... -coverprofile cover.out

build:
	GIT_COMMIT=$$(git rev-list -1 HEAD) && go build  -ldflags "-s -w -X 'gitlab.casa-systems.com/dimitar.georgievski/$(NAME)/pkg/version.REVISION=$(GIT_COMMIT)'" -o ./bin/${NAME}

tidy:
	rm -f go.sum; go mod tidy -compat=1.19

fmt:
	gofmt -l -s -w ./
	goimports -l -w ./


build-docker:
	docker build \
	 --build-arg REVISION="$(GIT_COMMIT)" \
	 -t $(DOCKER_IMAGE_NAME):$(VERSION) .

fast-docker:
	CGO_ENABLED=0 go build -installsuffix cgo \
	-ldflags "-s -w -X 'gitlab.casa-systems.com/dimitar.georgievski/$(NAME)/pkg/version.REVISION=$(GIT_COMMIT)'" \
	-o bin/${NAME}

	docker build -t $(DOCKER_IMAGE_NAME):$(VERSION) -f Dockerfile.tilt .
	rm -fr bin/*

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
