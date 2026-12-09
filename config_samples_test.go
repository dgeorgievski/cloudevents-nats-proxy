package main

import (
	"os"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

// shippedConfigs lists every routing-config sample shipped in the repo.
// Add new files here; the guard only checks files with a routing.filters section.
var shippedConfigs = []string{
	"etc/config-dev.yaml",
	"etc/config-prod.yaml",
	"etc/config.yaml", // default-loaded file; tripwire if it ever diverges from config-dev.yaml
	"deployment/kustomize/cloudevents-nats-proxy/overlays/dev/config/config.yaml",
}

type routingDoc struct {
	Routing struct {
		Filters []struct {
			Name   string `yaml:"name"`
			Target string `yaml:"target"`
			Cel    string `yaml:"cel"`
		} `yaml:"filters"`
	} `yaml:"routing"`
}

// TestShippedConfigFilterInvariants guards every shipped routing-config sample
// (issue #18): filter names must be unique and targets must not carry a stray
// trailing slash. Pure os+yaml parsing (mirrors release_workflow_test.go), so
// it triggers no app-package init() side effects and needs no NATS server.
func TestShippedConfigFilterInvariants(t *testing.T) {
	for _, path := range shippedConfigs {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Errorf("%s: read: %v", path, err)
			continue
		}
		var doc routingDoc
		if err := yaml.Unmarshal(raw, &doc); err != nil {
			t.Errorf("%s: parse: %v", path, err)
			continue
		}
		seen := map[string]bool{}
		for _, f := range doc.Routing.Filters {
			if seen[f.Name] {
				t.Errorf("%s: duplicate filter name %q", path, f.Name)
			}
			seen[f.Name] = true
			if strings.HasSuffix(f.Target, "/") {
				t.Errorf("%s: filter %q target %q has a stray trailing slash", path, f.Name, f.Target)
			}
		}
	}
}
