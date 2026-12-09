# Kustomize deployment — NATS (dev)

Single-replica NATS server with JetStream for the local kind cluster. Deployed
into the `cloudevents-nats-proxy-dev` (DEVN) namespace, which this tree also
creates, so `kubectl apply -k` is self-contained.

## Deploy (local kind)
kubectl apply -k deployment/kustomize/nats/overlays/dev/
kubectl -n cloudevents-nats-proxy-dev rollout status deploy/nats

The proxy overlay config
(deployment/kustomize/cloudevents-nats-proxy/overlays/dev/config/config.yaml)
points `nats.url` at `nats.cloudevents-nats-proxy-dev.svc.cluster.local:4222`.

JetStream storage is an emptyDir (dev-only): data is lost on pod restart. The
proxy's TEKTON stream uses `storage: memory` and the proxy recreates
streams/consumers on reconnect, so this is safe for development.