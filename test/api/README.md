Testing the cluster API endpoint
----------------------------------

Use curl to test the cluster API endpoint is accepting Tekton CloudEvents


Test a CloudEvent
```shell
curl -vkL \
 -H "Ce-Id: e7d95c20-6eb4-4614-946d-27b0ce41c7ff" \
 -H "Ce-Source: /apis///namespaces/dimitar//clone-build-n4qhgl" \
 -H "Ce-Subject: clone-build-n4qhgl"  \
 -H "Ce-Specversion: 1.0" \
 -H "Ce-Type: dev.tekton.event.pipelinerun.started.v1" \
 -H "Content-Type: application/json"  \
 -d @event.json  https://nats-events-proxy.apps.ci-cd.casa.dev/api/v1/event

...
< HTTP/1.1 200 OK
... 
```


