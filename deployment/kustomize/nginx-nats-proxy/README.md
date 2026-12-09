# Nginx Nats Proxy

A nginx forward proxy for cloudevents-nats-proxy deployed in `ci-cd` cluster. The proxy is used to forward events traffic from air-gapped clusters that block outbound HTTP traffic.

## Test

```sh
# HTTP
curl -v \
 -H "Ce-Id: e7d95c20-6eb4-4614-946d-27b0ce41c7ff" \
 -H "Ce-Source: /apis/namespaces/dimitar/clone-build-n4qhgl" \
 -H "Ce-Subject: clone-build-n4qhgl"  \
 -H "Ce-Specversion: 1.0" \
 -H "Ce-Type: dev.tekton.event.pipelinerun.test.dimi.http.v1" \
 -H "Content-Type: application/json"  \
 -d @event.json http://nginx-nats-http-proxy.apps.ci.casa.dev/api/v1/event


# HTTPS
curl -vkL \
 -H "Ce-Id: e7d95c20-6eb4-4614-946d-27b0ce41c7ff" \
 -H "Ce-Source: /apis/namespaces/dimitar/clone-build-n4qhgl" \
 -H "Ce-Subject: clone-build-n4qhgl"  \
 -H "Ce-Specversion: 1.0" \
 -H "Ce-Type: dev.tekton.event.pipelinerun.test.nat01.https.v1" \
 -H "Content-Type: application/json"  \
 -d @event.json https://nginx-nats-proxy.apps.ci.casa.dev/api/v1/event
```