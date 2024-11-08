# Cluster
```sh
apiVersion: v1
kind: ConfigMap
data:
  nats.conf: |
    {
      "cluster": {
        "name": "nats-blue",
        "no_advertise": true,
        "port": 6222,
        "routes": [
          "nats://nats-blue-0.nats-blue-headless:6222",
          "nats://nats-blue-1.nats-blue-headless:6222",
          "nats://nats-blue-2.nats-blue-headless:6222"
        ]
      },
      "http_port": 8222,
      "jetstream": {
        "max_file_store": 10Gi,
        "max_memory_store": 0,
        "store_dir": "/data"
      },
      "lame_duck_duration": "30s",
      "lame_duck_grace_period": "10s",
      "pid_file": "/var/run/nats/nats.pid",
      "port": 4222,
      "server_name": $SERVER_NAME
    }
```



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

Information for Stream TEKTON created 2023-11-20T20:35:09Z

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

# ArgoCD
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
--ttl=24h \
--description="Cache for various Pipeline related events" \
--replicas=3 \
--storage=memory \
--tags=tekton:5g-core \
 events-cache
```