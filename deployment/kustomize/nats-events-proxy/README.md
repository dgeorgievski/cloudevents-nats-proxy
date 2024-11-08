# Kustomize deployment

Location of manifests
```sh
cd nats-events-proxy/deployment/kustomize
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
