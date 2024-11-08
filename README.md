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