package main

import (
	"os"
	"regexp"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

// pinnedSHARe matches a full 40-character hex commit SHA, the pinning
// convention used for actions in .github/workflows/ci.yml.
var pinnedSHARe = regexp.MustCompile(`^[0-9a-f]{40}$`)

// asMap normalizes a decoded YAML mapping to map[any]any. go.yaml.in/yaml/v3
// decodes nested mappings as map[string]any when all their keys are strings,
// but YAML 1.1-style resolvers may key the workflow trigger under boolean
// true instead of the string "on", so mapping keys stay untyped here.
func asMap(v any) map[any]any {
	switch m := v.(type) {
	case map[string]any:
		out := make(map[any]any, len(m))
		for k, val := range m {
			out[k] = val
		}
		return out
	case map[any]any:
		return m
	}
	return nil
}

// triggerConfig returns the workflow trigger mapping, looking it up under the
// string key "on" or the boolean key true, whichever the parser yields.
func triggerConfig(t *testing.T, doc map[any]any) map[any]any {
	t.Helper()
	for _, key := range []any{"on", true} {
		if m := asMap(doc[key]); m != nil {
			return m
		}
	}
	t.Fatalf("workflow has no trigger config under key 'on' or true (keys: %v)", mapKeys(doc))
	return nil
}

func mapKeys(m map[any]any) []any {
	keys := make([]any, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	return keys
}

// TestReleaseWorkflowInvariants guards the release-critical invariants of
// .github/workflows/release.yml: the tag trigger scope, least-privilege
// permissions, job timeout, SHA-pinned checkout, idempotent release creation
// with generated notes, and GH_TOKEN auth wiring. The repo CI has no
// workflow-lint job, so these assertions run as ordinary Go tests.
func TestReleaseWorkflowInvariants(t *testing.T) {
	raw, err := os.ReadFile(".github/workflows/release.yml")
	if err != nil {
		t.Fatalf("read release.yml: %v", err)
	}
	var doc map[any]any
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("parse release.yml: %v", err)
	}

	if name := doc["name"]; name != "release" {
		t.Errorf("workflow name = %v, want %q", doc["name"], "release")
	}

	// Trigger scope: only bare semver-style tags fire the workflow, never
	// branches or pull requests.
	triggers := triggerConfig(t, doc)
	push := asMap(triggers["push"])
	if push == nil {
		t.Fatalf("workflow has no push trigger (triggers: %v)", mapKeys(triggers))
	}
	tags, _ := push["tags"].([]any)
	if len(tags) != 1 || tags[0] != "*.*.*" {
		t.Errorf("push tags = %v, want [*.*.*]", push["tags"])
	}

	// Least privilege at workflow level; the release job alone may write.
	topPerms := asMap(doc["permissions"])
	if c := topPerms["contents"]; c != "read" {
		t.Errorf("top-level permissions.contents = %v, want %q", topPerms["contents"], "read")
	}

	jobs := asMap(doc["jobs"])
	job := asMap(jobs["release"])
	if job == nil {
		t.Fatalf("workflow has no %q job", "release")
	}
	jobPerms := asMap(job["permissions"])
	if c := jobPerms["contents"]; c != "write" {
		t.Errorf("job permissions.contents = %v, want %q", jobPerms["contents"], "write")
	}
	if job["timeout-minutes"] == nil {
		t.Error("job release must set timeout-minutes")
	}

	// Auth wiring for the gh CLI steps.
	jobEnv := asMap(job["env"])
	if got := jobEnv["GH_TOKEN"]; got != "${{ github.token }}" {
		t.Errorf("job env GH_TOKEN = %v, want %q", got, "${{ github.token }}")
	}

	steps, _ := job["steps"].([]any)
	if len(steps) == 0 {
		t.Fatal("job release has no steps")
	}

	// First step must check out the code from a SHA-pinned action.
	first := asMap(steps[0])
	uses, _ := first["uses"].(string)
	if !strings.HasPrefix(uses, "actions/checkout@") {
		t.Errorf("first step uses = %q, want %q", uses, "actions/checkout@<sha>")
	} else if sha := strings.TrimPrefix(uses, "actions/checkout@"); !pinnedSHARe.MatchString(sha) {
		t.Errorf("checkout ref %q is not a 40-hex SHA pin", sha)
	}

	// Release creation must be idempotent and produce generated notes.
	var createRun string
	found := false
	for _, s := range steps {
		step := asMap(s)
		if step == nil {
			continue
		}
		run, _ := step["run"].(string)
		if strings.Contains(run, "gh release create") {
			createRun = run
			found = true
			break
		}
	}
	if !found {
		t.Fatal("no step runs 'gh release create'")
	}
	if !strings.Contains(createRun, "gh release view") {
		t.Error("release-creation step lacks a 'gh release view' idempotency pre-check")
	}
	if !strings.Contains(createRun, "--generate-notes") {
		t.Error("release-creation step must pass --generate-notes")
	}
}
