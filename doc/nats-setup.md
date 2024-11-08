
NATS server 
--------------------------------

# Deploy NATS cluster 

# Create Tekton streams and consumers
Connect to nats service
```sh
k port-forward -n metrics-5g svc/nats 4222
```

Create TEKTON stream
```sh
nats stream add   \
--tags tekton:5g-core  \
--subjects "TEKTON.>" \
--ack \
--description="Tekton events stream" \
--replicas=3 \
--dupe-window="1h" \
--max-msgs=100 \
--max-bytes=-1 \
--max-msgs-per-subject=-1 \
--max-age=1h \
--storage=file \
--retention=limits \
--max-msg-size=-1 \
--discard=old \
--no-allow-rollup \
--no-deny-delete \
--no-deny-purge \
TEKTON

Stream TEKTON was created

Information for Stream TEKTON created 2023-02-28 14:30:34

             Subjects: TEKTON.*
             Replicas: 2
              Storage: Memory
       Placement Tags: tekton:5g-core
....

```

Consumer with explicit ack
```sh
nats consumer add \
--filter="TEKTON.dev.tekton.event.*.*.v1" \
--target="events.TEKTON" \
--ack=explicit \
--wait=5s \
--backoff=none \
--deliver=all \
--deliver-group=5g-core \
--no-headers-only \
--replay=instant \
--heartbeat=300s \
--flow-control \
--max-pending=100 \
--max-deliver=10 \
--sample 100 \
TEKTON EVENTS
```

# ArgoCD events
```sh
nats stream add \
--tags argocd:ci-cd \
--subjects "ARGOCD.>" \
--ack \
--description="ArgoCD GitOps events stream" \
--replicas=3 \
--dupe-window="1h" \
--max-msgs=100 \
--max-bytes=-1 \
--max-msgs-per-subject=-1 \
--max-age=1h \
--storage=memory \
--retention=limits \
--max-msg-size=-1 \
--discard=old \
--no-allow-rollup \
--no-deny-delete \
--no-deny-purge \
ARGOCD
```

Consumer with explicit ack
```sh
nats consumer add \
--filter="ARGOCD.argocd.>" \
--target="events.ARGOCD" \
--ack=explicit \
--wait=5s \
--backoff=none \
--deliver=all \
--deliver-group=argocd \
--no-headers-only \
--replay=instant \
--heartbeat=300s \
--flow-control \
--max-pending=100 \
--max-deliver=10 \
--sample 100 \
ARGOCD EVENTS
```

# K/V buckets

## Events cache
```sh
nats kv add \
--ttl=1h \
--description="Cache for various Pipeline related events" \
--replicas=3 \
--storage=memory \
--tags=tekton:5g-core \
 events-cache
```

## Failed runs
TODO: Review its scope and requirements. Make the events stored there more generic, not just related to stalled pipelines

```sh
nats kv add \
--ttl=1h \
--description="Cache for various Pipeline related events" \
--replicas=3 \
--storage=memory \
--tags=tekton:5g-core \
  failed-runs
```
