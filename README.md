Nats Events Proxy
--------------------------

# Summmary
An HTTP proxy for NATS messaging service for Tekton Events, which are Cloud Events. Although the current focus is on processing and pushing Tekton Events to NATS streams, the proxy should support any type of Cloud Event.

# Objectives

1. Push Tekton Events to Tekton NATS stream.
2. Push Cloud Events to NATS using event type as subject. 

# Deployment

## Secrets 
Until sec management is improved, add manually this secret
```shell
# Dev config
# TODO

# Prod config
## Del/Create
kubectl -n app-health-5g delete secret/nats-events-proxy-config
kubectl -n app-health-5g create secret generic nats-events-proxy-config --from-file=config.yaml=etc/config-prod.yaml

## test prod 
kubectl -n app-health-5g get secret/nats-events-proxy-config -o jsonpath='{.data.config\.yaml}' | base64 -d
server:
  host: 0.0.0.0
  port: 8080
  ....
  
```

## Helm 

Ensure the secret and configmap are created first.

See [README](deployment/helm/nats-events-proxy/README.md)

# Release

Releases follow SemVer 2.0.0 (`MAJOR.MINOR.PATCH`) and are automated by the
`release` GitHub Actions workflow once a tag is pushed.

1. Bump the version. Never hand-edit version strings; `make version-set`
   updates both `pkg/version/version.go` and the kustomize `newTag`, and
   `make version-get` verifies the result:

   ```shell
   TAG=<X.Y.Z> make version-set
   make version-get
   ```

2. Commit the bump as `chore(release): bump version to <X.Y.Z>`, open a PR,
   make it pass `make pre-pr`, and merge to master.

3. Create and push the git tag:

   ```shell
   make tag
   ```

4. The `release` workflow fires on the pushed `X.Y.Z` tag, validates it
   against `pkg/version/version.go`, and automatically creates the GitHub
   Release with generated notes (see the Releases page). It is idempotent:
   re-running never duplicates a release.

5. The Docker image is NOT published by the workflow. Publish it manually
   when needed:

   ```shell
   make build-docker && make push-docker
   ```