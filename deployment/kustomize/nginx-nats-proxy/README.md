# Nginx Nats Proxy

A lightweight nginx proxy used to test CloudEvents JSON payloads against
`cloudevents-nats-proxy`. It runs in the same namespace (`app-health-5g`) and
forwards `POST /api/v1/event` to the in-cluster `cloudevents-nats-proxy`
service.

## Deploy (dev / kind)

Apply the NATS and cloudevents-nats-proxy dev overlays first, then:

```sh
kubectl apply -k deployment/kustomize/nginx-nats-proxy/overlays/dev/
```

Verify the rendered manifests:

```sh
kustomize build deployment/kustomize/nginx-nats-proxy/overlays/dev/
```

The overlay exposes the proxy via ingress-nginx on host
`nginx-nats-proxy.local` — add it to `/etc/hosts` or port-forward, the same
way `cloudevents-nats-proxy.local` is exposed (see the repository README).

## Test

Producer identity is enforced — the CNE dev overlay enables authorization
and grants the demo `events-producer` ServiceAccount `/demo/*` sources and
`io.cne.*` types. Mint a token for it with a TokenRequest, present it as a
bearer credential, and use claims covered by that grant:

```sh
TOKEN=$(kubectl -n app-health-5g create token events-producer --duration=1h)

curl -v \
 -H "Authorization: Bearer ${TOKEN}" \
 -H "Ce-Id: e7d95c20-6eb4-4614-946d-27b0ce41c7ff" \
 -H "Ce-Source: /demo/nginx-harness" \
 -H "Ce-Subject: nginx-harness" \
 -H "Ce-Specversion: 1.0" \
 -H "Ce-Type: io.cne.build.pipelinerun.started.v1" \
 -H "Content-Type: application/json" \
 -d @event.json http://nginx-nats-proxy.local/api/v1/event
```

Without ingress, port-forward instead:

```sh
kubectl -n app-health-5g port-forward svc/nginx-nats-proxy 8081:80
```

then curl `http://localhost:8081/api/v1/event` with the same headers.