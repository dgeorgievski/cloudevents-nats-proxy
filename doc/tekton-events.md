
> **Historical reference.** These are the legacy event types supported up to
> and including 1.20.1. As of 2.0.0 (issue #39) the proxy accepts a
> domain-agnostic CloudEvents 1.0 ingestion contract — the event `type` is
> the NATS subject — and this list is kept for reference only.
```sh
dev.tekton.event.taskrun.started.v1
dev.tekton.event.taskrun.running.v1
dev.tekton.event.taskrun.unknown.v1
dev.tekton.event.taskrun.successful.v1
dev.tekton.event.taskrun.failed.v1
dev.tekton.event.pipelinerun.started.v1
dev.tekton.event.pipelinerun.running.v1
dev.tekton.event.pipelinerun.unknown.v1
dev.tekton.event.pipelinerun.successful.v1
dev.tekton.event.pipelinerun.failed.v1
dev.tekton.event.run.started.v1
dev.tekton.event.run.running.v1
dev.tekton.event.run.successful.v1
dev.tekton.event.run.failed.v1
```
	 