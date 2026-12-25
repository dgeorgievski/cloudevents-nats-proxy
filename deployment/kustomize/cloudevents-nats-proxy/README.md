# Kustomize deployment

Location of manifests
```sh
cd deployment/kustomize/cloudevents-nats-proxy
```

## dev (kind) cluster

Apply the NATS dev overlay first
(`kubectl apply -k ../nats/overlays/dev/`), then expose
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

## Authorization (dev overlay)

The dev overlay enables producer identity enforcement
(`authorization.enabled: true`) and grants the demo ServiceAccount
`events-producer` — created by `overlays/dev/events-producer.yaml` — to
publish any `/demo/*`, `/apis/namespaces/*`, or `https://ci.example.internal/pipeline/*`
source under any `io.cne.*` type.

The overlay's demo producer additionally holds one mapped external type
(`com.vendor.sensor.reading.v1`): events of that type publish exactly once to
their configured subject `vendor.sensor.reading.1`, retaining their original
envelope.

It also applies `base/auth-delegator.yaml`: a **cluster-scoped**
`ClusterRoleBinding` binding the proxy's ServiceAccount to the built-in
`system:auth-delegator` cluster role (the TokenReview verb), so applying the
overlay requires cluster-admin rights — fine on a local kind cluster. The
proxy's own TokenReview credential needs no volume changes: the base
deployment already runs as `serviceAccountName: cloudevents-nats-proxy` with
SA-token automount on, so its token sits at
`/var/run/secrets/kubernetes.io/serviceaccount/token`.

Mint a token for the demo producer with a TokenRequest:

```sh
TOKEN=$(kubectl -n app-health-5g create token events-producer --duration=1h)
```

and present it as `Authorization: Bearer ${TOKEN}` on
`POST /api/v1/event` — see the [repository
README](../../../README.md#producer-identity-and-authorization) for the full
mechanism.
