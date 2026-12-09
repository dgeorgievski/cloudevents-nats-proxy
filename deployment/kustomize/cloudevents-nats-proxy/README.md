# Kustomize deployment

Location of manifests
```sh
cd deployment/kustomize/cloudevents-nats-proxy
```

## dev (kind) cluster

Apply the NATS dev overlay first
(`kubectl apply -k ../../nats/overlays/dev/`), then expose
`cloudevents-nats-proxy.local` via `/etc/hosts` or port-forward.

Verify
```sh
kustomize build overlays/dev/
```

Deploy
```sh

kubectl apply -k overlays/dev/

```

For the full deployment flow — how the config Secret is provisioned, probes, and verification — see the [repository README](../../../README.md#kubernetes).
