NATS Events Proxy
-----------------------------

Deprecated. Use kustomize manifests.

Chart for deploying nats-events-proxy service.

# Deployment

## Helm
```sh
$ cd nats-events-proxy/deployment/helm

$ helm upgrade -i \
nats-events-proxy nats-events-proxy/ \
--namespace app-health-5g \
--debug --dry-run
```

Select/Delete Pod
```shell
k get pods -n app-health-5g -l app.kubernetes.io/name=nats-events-proxy
k delete pods -n app-health-5g -l app.kubernetes.io/name=nats-events-proxy
```

Logs
```shell
 stern -n app-health-5g -l app.kubernetes.io/name=nats-events-proxy | grep -v health
```

# Tekton Events sink

New setting
```sh
default-cloud-events-sink: 'http://nats-events-proxy.app-health-5g.svc.cluster.local/api/v1/event'
```