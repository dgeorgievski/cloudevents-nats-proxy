FROM docker.artifactory.casa-systems.com/golang:1.22-alpine AS builder

RUN apk --no-cache add build-base

RUN go env -w GOCACHE=/go-cache
RUN go env -w GOMODCACHE=/gomod-cache

WORKDIR /app

COPY . .

RUN --mount=type=cache,target=/gomod-cache\
     go mod download

RUN --mount=type=cache,target=/gomod-cache \
    --mount=type=cache,target=/go-cache \
     go build -o bin/nats-events-proxy

FROM docker.artifactory.casa-systems.com/alpine:3.19

LABEL maintainer="dimitar.georgievski"

# uid=100(app) gid=101(app) groups=101(app),101(app)
RUN addgroup -S app \
    && adduser -S -G app app \
    && apk --no-cache add ca-certificates curl netcat-openbsd tzdata \
    && cp /usr/share/zoneinfo/UTC /etc/localtime \
    && echo "Etc/UTC" > /etc/timezone

WORKDIR /app

COPY --from=builder --chown=app:app /app/bin/nats-events-proxy /app/nats-events-proxy

# wide privilges to others (world) needed for tilt 
# to copy binary into the running container
RUN chown -R app:app /app \
    && chmod -R o+wwx /app

USER app:app

EXPOSE 8080

CMD ["./nats-events-proxy"]
