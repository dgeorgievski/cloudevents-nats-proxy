package main

import (
	"os"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

// shippedConfigs lists every config sample shipped in the repo.
// Add new files here; the guard checks every sample listed.
var shippedConfigs = []string{
	"etc/config-dev.yaml",
	"etc/config-prod.yaml",
	"etc/config.yaml", // default-loaded file; tripwire if it ever diverges from config-dev.yaml
	"deployment/kustomize/cloudevents-nats-proxy/overlays/dev/config/config.yaml",
}

// TestShippedConfigsNoLegacyKeys guards every shipped config sample against
// the pre-2.0.0 schema issue #39 removed: routing is now deterministic (NATS
// subject = event type), so no sample may carry routing.filters, nats.stream,
// nats.consumer or frontEnd; stream subjects must use event-type wildcards
// (e.g. io.cne.k8s.>); and no Tekton framing may remain. Pure os+yaml parsing
// (mirrors release_workflow_test.go), so it triggers no app-package init()
// side effects and needs no NATS server.
func TestShippedConfigsNoLegacyKeys(t *testing.T) {
	for _, path := range shippedConfigs {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Errorf("%s: read: %v", path, err)
			continue
		}

		if strings.Contains(strings.ToLower(string(raw)), "tekton") {
			t.Errorf("%s: still contains Tekton framing; the CNE samples must be domain-agnostic", path)
		}

		var doc map[string]any
		if err := yaml.Unmarshal(raw, &doc); err != nil {
			t.Errorf("%s: parse: %v", path, err)
			continue
		}

		// Removed top-level keys.
		if _, ok := doc["routing"]; ok {
			t.Errorf("%s: must not contain the removed 'routing' key", path)
		}
		for _, key := range []string{"frontEnd", "frontend"} {
			if _, ok := doc[key]; ok {
				t.Errorf("%s: must not contain the removed %q key", path, key)
			}
		}

		natsSec, _ := doc["nats"].(map[string]any)
		if natsSec == nil {
			t.Errorf("%s: missing nats section", path)
			continue
		}

		// Removed nats.* keys.
		for _, key := range []string{"stream", "consumer"} {
			if _, ok := natsSec[key]; ok {
				t.Errorf("%s: must not contain the removed nats.%s key", path, key)
			}
		}

		// Stream subjects must be event-type wildcards.
		streams, _ := natsSec["streamsConfig"].([]any)
		if len(streams) == 0 {
			t.Errorf("%s: streamsConfig must be populated", path)
			continue
		}
		for i, s := range streams {
			sm, _ := s.(map[string]any)
			subjects, _ := sm["subjects"].([]any)
			if len(subjects) == 0 {
				t.Errorf("%s: streamsConfig[%d] has no subjects", path, i)
				continue
			}
			for _, sub := range subjects {
				str, _ := sub.(string)
				if !strings.HasSuffix(str, ">") {
					t.Errorf("%s: streamsConfig[%d] subject %q is not a wildcard; use event-type wildcards like io.cne.k8s.>", path, i, str)
				}
			}
		}
	}
}
