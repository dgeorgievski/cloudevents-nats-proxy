# syntax=docker/dockerfile:1
FROM golang:1.26-alpine AS builder

WORKDIR /src

# Keep dependency resolution in its own layer for better build-cache reuse.
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod \
    go mod download

COPY . .

ARG REVISION=unknown
RUN --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=linux go build \
      -trimpath \
      -ldflags="-s -w -X github.com/dgeorgievski/cloudevents-nats-proxy/pkg/version.REVISION=${REVISION}" \
      -o /out/cloudevents-nats-proxy .

FROM alpine:3.21

RUN apk --no-cache add ca-certificates \
    && addgroup -S -g 10001 app \
    && adduser -S -D -H -u 10001 -G app app

WORKDIR /app
COPY --from=builder --chown=10001:10001 /out/cloudevents-nats-proxy ./cloudevents-nats-proxy
COPY --chown=10001:10001 etc/config.yaml ./etc/config.yaml

USER 10001:10001
EXPOSE 8080
ENTRYPOINT ["/app/cloudevents-nats-proxy"]
