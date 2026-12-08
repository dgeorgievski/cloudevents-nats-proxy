# Kustomize deployment

Location of manifests
```sh
cd deployment/kustomize/nats-events-proxy
```

## ci-cd cluster

Verify
```sh
kustomize build overlays/cicd/
```

Deploy
```sh

kubectl apply -k overlays/cicd/

```

For the full deployment flow — how the config Secret is provisioned, probes, and verification — see the [repository README](../../../README.md#kubernetes).
