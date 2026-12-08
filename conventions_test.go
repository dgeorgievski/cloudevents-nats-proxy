package main

import (
	"os"
	"regexp"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

// conventionArtifacts lists the six community-health files added for issue
// #16. GitHub auto-discovers them from the repo root or .github/; a missing
// or empty file silently drops the corresponding GitHub feature.
var conventionArtifacts = []string{
	"LICENSE",
	"CONTRIBUTING.md",
	".github/CODEOWNERS",
	".github/PULL_REQUEST_TEMPLATE.md",
	".github/ISSUE_TEMPLATE/bug_report.yml",
	".github/ISSUE_TEMPLATE/feature_request.yml",
}

// TestConventionArtifactsExist guards that every convention artifact exists
// and is non-empty. os.ReadFile with t.Errorf+continue mirrors
// config_samples_test.go so one missing file does not mask the others.
func TestConventionArtifactsExist(t *testing.T) {
	for _, path := range conventionArtifacts {
		body, err := os.ReadFile(path)
		if err != nil {
			t.Errorf("%s: read: %v", path, err)
			continue
		}
		if len(strings.TrimSpace(string(body))) == 0 {
			t.Errorf("%s: artifact is empty", path)
		}
	}
}

// TestLicenseContent pins the license decision and copyright holder: full
// Apache-2.0 text carrying "Copyright 2026 Dimitar Georgievski".
func TestLicenseContent(t *testing.T) {
	body := readRepoFile(t, "LICENSE")
	for _, want := range []string{"Apache License", "Version 2.0", "Copyright 2026 Dimitar Georgievski"} {
		if !strings.Contains(body, want) {
			t.Errorf("LICENSE does not contain %q", want)
		}
	}
}

// codeownersLineRe matches an effective CODEOWNERS line: a path pattern that
// is not itself an owner, followed by at least one @-prefixed owner token.
var codeownersLineRe = regexp.MustCompile(`^([^@\s]+)(\s+@\S+)+$`)

// TestCodeownersContent guards the CODEOWNERS shape: every non-comment,
// non-blank line must assign at least one @-owner, and the catch-all "*"
// pattern must be present.
func TestCodeownersContent(t *testing.T) {
	body := readRepoFile(t, ".github/CODEOWNERS")
	hasCatchAll := false
	for i, line := range strings.Split(body, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		if !codeownersLineRe.MatchString(trimmed) {
			t.Errorf(".github/CODEOWNERS line %d: %q is not '<pattern> @<owner>' shape", i+1, trimmed)
			continue
		}
		if strings.Fields(trimmed)[0] == "*" {
			hasCatchAll = true
		}
	}
	if !hasCatchAll {
		t.Errorf(".github/CODEOWNERS has no effective line with pattern '*'")
	}
}

// TestPullRequestTemplateContent guards the load-bearing pieces of the PR
// template: the Closes # linkage line, the make pre-pr invocation, one
// substring per CI gate concept (lint / test+coverage / vuln /
// container-or-docker), and the Refs # footer convention.
func TestPullRequestTemplateContent(t *testing.T) {
	body := readRepoFile(t, ".github/PULL_REQUEST_TEMPLATE.md")
	if !strings.Contains(body, "Closes #") {
		t.Errorf("PR template is missing the 'Closes #' issue-linkage line")
	}
	if !strings.Contains(body, "make pre-pr") {
		t.Errorf("PR template is missing the 'make pre-pr' invocation")
	}
	if !strings.Contains(body, "Refs #") {
		t.Errorf("PR template is missing the 'Refs #' footer convention mention")
	}
	lower := strings.ToLower(body)
	for _, want := range []string{"lint", "test", "coverage", "vuln"} {
		if !strings.Contains(lower, want) {
			t.Errorf("PR template is missing the %q gate concept", want)
		}
	}
	if !strings.Contains(lower, "container") && !strings.Contains(lower, "docker") {
		t.Errorf("PR template is missing the container/docker gate concept")
	}
}

// issueFormField is one field of a GitHub YAML issue form.
type issueFormField struct {
	ID         string `yaml:"id"`
	Attributes struct {
		Label string `yaml:"label"`
	} `yaml:"attributes"`
	Validations struct {
		Required bool `yaml:"required"`
	} `yaml:"validations"`
}

// issueForm is the top level of a GitHub YAML issue form.
type issueForm struct {
	Name        string           `yaml:"name"`
	Description string           `yaml:"description"`
	Labels      []string         `yaml:"labels"`
	Body        []issueFormField `yaml:"body"`
}

// requireRequiredField fails the test unless the form carries a field with
// the given id whose validations.required is true.
func requireRequiredField(t *testing.T, path string, form issueForm, id string) {
	t.Helper()
	for _, field := range form.Body {
		if field.ID != id {
			continue
		}
		if !field.Validations.Required {
			t.Errorf("%s: field %q must have validations.required: true", path, id)
		}
		return
	}
	t.Errorf("%s: form has no field with id %q", path, id)
}

// TestIssueTemplateForms guards both GitHub issue forms: each must parse as
// YAML and carry non-empty name, description, labels, and body; the bug form
// pins the spec-fixed ids what-happened and repro-steps, the feature form
// pins problem and proposal, all required (issue #16 design §2.4–2.5).
func TestIssueTemplateForms(t *testing.T) {
	cases := []struct {
		path string
		want []string
	}{
		{".github/ISSUE_TEMPLATE/bug_report.yml", []string{"what-happened", "repro-steps"}},
		{".github/ISSUE_TEMPLATE/feature_request.yml", []string{"problem", "proposal"}},
	}
	for _, tc := range cases {
		form := issueForm{}
		raw := readRepoFile(t, tc.path)
		if err := yaml.Unmarshal([]byte(raw), &form); err != nil {
			t.Errorf("%s: parse: %v", tc.path, err)
			continue
		}
		if form.Name == "" || form.Description == "" {
			t.Errorf("%s: name and description must be non-empty (got %q / %q)", tc.path, form.Name, form.Description)
		}
		if len(form.Body) == 0 {
			t.Errorf("%s: body list must be non-empty", tc.path)
		}
		if len(form.Labels) == 0 {
			t.Errorf("%s: labels list must be non-empty", tc.path)
		}
		for _, id := range tc.want {
			requireRequiredField(t, tc.path, form, id)
		}
	}
}

// makeTargetRe matches a Makefile target declaration at the start of a
// line, e.g. "test:"; the "($|[^=])" tail excludes "NAME:=value" variable
// assignments (RE2 has no lookahead), and leading-dot ".PHONY:" lines fall
// outside the char class.
var makeTargetRe = regexp.MustCompile(`(?m)^([A-Za-z0-9_-]+):($|[^=])`)

// makeRefRe matches a "make <target>" documentation reference, with or
// without surrounding backticks.
var makeRefRe = regexp.MustCompile(`make ([A-Za-z0-9_-]+)`)

// TestContributingMakeTargetsExist guards against CONTRIBUTING drift,
// mirroring TestReadmeDocumentsAllRoutes: every "make <target>" reference in
// CONTRIBUTING.md must name a real Makefile target, and the load-bearing
// targets must all be documented.
func TestContributingMakeTargetsExist(t *testing.T) {
	targets := map[string]bool{}
	for _, m := range makeTargetRe.FindAllStringSubmatch(readRepoFile(t, "Makefile"), -1) {
		targets[m[1]] = true
	}
	if len(targets) == 0 {
		t.Fatalf("no Makefile targets extracted; the drift guard would silently weaken")
	}

	contributing := readRepoFile(t, "CONTRIBUTING.md")
	for _, m := range makeRefRe.FindAllStringSubmatch(contributing, -1) {
		if !targets[m[1]] {
			t.Errorf("CONTRIBUTING.md references 'make %s', which is not a Makefile target", m[1])
		}
	}
	for _, want := range []string{"test", "build", "fmt", "tidy", "pre-pr", "version-get", "version-set"} {
		if !targets[want] {
			t.Errorf("Makefile no longer defines the %q target", want)
		}
		if !strings.Contains(contributing, "make "+want) {
			t.Errorf("CONTRIBUTING.md does not reference 'make %s'", want)
		}
	}
}
