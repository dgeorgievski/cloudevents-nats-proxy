package main

import (
	"os"
	"regexp"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

// readRepoFile reads a repository file relative to the package directory.
func readRepoFile(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return string(data)
}

var (
	// routeGroupRe matches a gin route group assignment, e.g.
	// v1Group := r.Group("/api/v1").
	routeGroupRe = regexp.MustCompile(`(\w+)\s*:?=\s*\w+\.Group\("([^"]+)"\)`)
	// routeRe matches a gin method registration, e.g. r.GET("/healthz", ...).
	routeRe = regexp.MustCompile(`(\w+)\.(GET|POST|PUT|PATCH|DELETE|HEAD)\("([^"]+)"`)
	// pflagRe matches pflag flag declarations, e.g. pflag.Int("server.port", ...).
	pflagRe = regexp.MustCompile(`pflag\.[A-Za-z]+\("([^"]+)"`)
	// eventTypeRe extracts the event type from the README's structured curl sample.
	eventTypeRe = regexp.MustCompile(`"type":\s*"([^"]+)"`)
	// precedenceRe matches the documented "flag > env > file" precedence line.
	precedenceRe = regexp.MustCompile(`(?i)flag\s*>\s*.*?env.*?>\s*.*?file`)
	// releaseHeadingRe matches a Release heading so the #release anchor survives.
	releaseHeadingRe = regexp.MustCompile(`(?m)^#+\s*Release\b`)
	// noManualSecretStepsRe matches the README's claim that no manual secret
	// steps exist. The \s+ is required: the sentence wraps across lines in
	// the README, so a literal Contains would fail against the correct text.
	noManualSecretStepsRe = regexp.MustCompile(`there are no\s+manual secret steps`)
)

// extractRoutes returns the full paths of every route registered in main.go,
// resolving each registration against its enclosing route group. It fails the
// test when no routes are found, so a refactor that breaks the parsing cannot
// silently weaken the guard.
func extractRoutes(t *testing.T, src string) []string {
	t.Helper()
	groups := map[string]string{}
	seen := map[string]bool{}
	var routes []string
	for _, line := range strings.Split(src, "\n") {
		if m := routeGroupRe.FindStringSubmatch(line); m != nil {
			groups[m[1]] = m[2]
			continue
		}
		m := routeRe.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		path := m[3]
		if !strings.HasPrefix(path, "/") {
			path = "/" + path
		}
		if prefix, ok := groups[m[1]]; ok && path != "/" {
			path = prefix + path
		}
		if !seen[path] {
			seen[path] = true
			routes = append(routes, path)
		}
	}
	if len(routes) == 0 {
		t.Fatal("no route registrations found in main.go; parsing regexes are stale")
	}
	return routes
}

// TestReadmeDocumentsAllRoutes guards against endpoint drift: every route
// registered by the production router in main.go must be documented in
// README.md, so a new endpoint cannot ship undocumented.
func TestReadmeDocumentsAllRoutes(t *testing.T) {
	routes := extractRoutes(t, readRepoFile(t, "main.go"))
	readme := readRepoFile(t, "README.md")
	for _, route := range routes {
		if !strings.Contains(readme, route) {
			t.Errorf("route %q registered in main.go is not documented in README.md", route)
		}
	}
}

// TestReadmeDocumentsAllFlags guards against flag drift: every pflag flag
// declared in pkg/config/config.go must be documented in README.md.
func TestReadmeDocumentsAllFlags(t *testing.T) {
	src := readRepoFile(t, "pkg/config/config.go")
	matches := pflagRe.FindAllStringSubmatch(src, -1)
	if len(matches) == 0 {
		t.Fatal("no pflag declarations found in pkg/config/config.go; parsing regex is stale")
	}
	readme := readRepoFile(t, "README.md")
	for _, m := range matches {
		flag := "--" + m[1]
		if !strings.Contains(readme, flag) {
			t.Errorf("flag %q declared in pkg/config/config.go is not documented in README.md", flag)
		}
	}
}

// TestReadmeBannedContent pins content that must never reappear in README.md:
// audit defects (T1–T4 and T6; T5 has no literal ban string and is covered
// indirectly by the dead-key and endpoint checks below), invented endpoints
// that do not exist in the router, and knobs the code does not read.
func TestReadmeBannedContent(t *testing.T) {
	readme := readRepoFile(t, "README.md")
	for _, banned := range []string{
		"Summmary",      // T1: the headline typo
		"Until sec",     // T2: broken secret-workaround sentence
		"Del/Create",    // T4: misspelled heading
		"# TODO",        // T3: placeholder comment
		"/readyz",       // never existed
		"/livez",        // never existed
		"--server.host", // flag does not exist; host is file-only
	} {
		if strings.Contains(readme, banned) {
			t.Errorf("README.md must not contain %q", banned)
		}
	}
	// /health alone is banned but /healthz is the real probe: strip the real
	// endpoint first, then reject any bare /health.
	if strings.Contains(strings.ReplaceAll(readme, "/healthz", ""), "/health") {
		t.Error("README.md must not document a bare /health endpoint (only /healthz exists)")
	}
	for _, dead := range []string{"frontend", "rplicas", "replicas"} {
		if strings.Contains(strings.ToLower(readme), dead) {
			t.Errorf("README.md must not document dead/unbound key %q", dead)
		}
	}
	// Issue #17 regression bans, matched case-insensitively: the pre-rewrite
	// manual-secret instruction, and any Helm mention. The "helm" ban subsumes
	// the former T6 "deployment/helm" ban (T6: dead Helm section target);
	// Kustomize is the only documented deployment path.
	for _, banned := range []string{"kubectl create secret", "helm"} {
		if strings.Contains(strings.ToLower(readme), banned) {
			t.Errorf("README.md must not contain %q (case-insensitive)", banned)
		}
	}
}

// TestReadmeSecretFlowMatchesManifests guards the secret-flow paragraph of the
// root README's Kubernetes section against drift from the manifests: the
// secret name, the secretGenerator mechanism, the /app/etc mount path, and the
// "no manual secret steps" claim must agree with the overlay's secretGenerator
// and the base deployment. The expected secret name is derived from the
// manifest rather than hardcoded, so renaming the secret forces a coordinated
// README update: the exact drift class issue #17 reconciled.
func TestReadmeSecretFlowMatchesManifests(t *testing.T) {
	const overlayDir = "deployment/kustomize/cloudevents-nats-proxy/overlays/dev"

	// The overlay's secretGenerator is the single secret source.
	var kustomization struct {
		SecretGenerator []struct {
			Name  string   `yaml:"name"`
			Files []string `yaml:"files"`
		} `yaml:"secretGenerator"`
	}
	if err := yaml.Unmarshal([]byte(readRepoFile(t, overlayDir+"/kustomization.yaml")), &kustomization); err != nil {
		t.Fatalf("parse kustomization.yaml: %v", err)
	}
	if len(kustomization.SecretGenerator) != 1 {
		t.Fatalf("expected exactly one secretGenerator entry, got %d", len(kustomization.SecretGenerator))
	}
	sg := kustomization.SecretGenerator[0]
	if sg.Name == "" {
		t.Fatal("secretGenerator entry has an empty name")
	}
	if len(sg.Files) == 0 {
		t.Fatal("secretGenerator entry has no files")
	}

	// Every generated file must exist relative to the overlay dir; the README
	// pins the "checked-in overlays/dev/config/config.yaml" claim.
	for _, f := range sg.Files {
		if _, err := os.Stat(overlayDir + "/" + f); err != nil {
			t.Errorf("secretGenerator file %q is missing: %v", f, err)
		}
	}

	// The base deployment must source its secret volume from that same secret
	// and mount it at /app/etc.
	var deploy struct {
		Spec struct {
			Template struct {
				Spec struct {
					Volumes []struct {
						Name   string `yaml:"name"`
						Secret struct {
							SecretName string `yaml:"secretName"`
						} `yaml:"secret"`
					} `yaml:"volumes"`
					Containers []struct {
						VolumeMounts []struct {
							Name      string `yaml:"name"`
							MountPath string `yaml:"mountPath"`
						} `yaml:"volumeMounts"`
					} `yaml:"containers"`
				} `yaml:"spec"`
			} `yaml:"template"`
		} `yaml:"spec"`
	}
	deployPath := "deployment/kustomize/cloudevents-nats-proxy/base/deployment.yaml"
	if err := yaml.Unmarshal([]byte(readRepoFile(t, deployPath)), &deploy); err != nil {
		t.Fatalf("parse %s: %v", deployPath, err)
	}
	secretVol := ""
	for _, v := range deploy.Spec.Template.Spec.Volumes {
		if v.Secret.SecretName == "" {
			continue
		}
		if secretVol != "" {
			t.Fatal("expected exactly one secret-sourced volume in base/deployment.yaml")
		}
		secretVol = v.Name
		if v.Secret.SecretName != sg.Name {
			t.Errorf("base volume %q sources secret %q but the overlay generates %q", v.Name, v.Secret.SecretName, sg.Name)
		}
	}
	if secretVol == "" {
		t.Fatal("base/deployment.yaml has no secret-sourced volume")
	}
	mounted := false
	for _, c := range deploy.Spec.Template.Spec.Containers {
		for _, m := range c.VolumeMounts {
			if m.Name != secretVol {
				continue
			}
			mounted = true
			if m.MountPath != "/app/etc" {
				t.Errorf("volume %q is mounted at %q, README documents /app/etc", secretVol, m.MountPath)
			}
		}
	}
	if !mounted {
		t.Errorf("secret volume %q is not mounted by any container", secretVol)
	}

	// The README must state the derived secret name, the mechanism, the mount
	// path, and the no-manual-steps claim.
	readme := readRepoFile(t, "README.md")
	for _, required := range []string{
		sg.Name,
		"`secretGenerator`",
		"`/app/etc`",
	} {
		if !strings.Contains(readme, required) {
			t.Errorf("README.md must contain %q (derived from the manifests)", required)
		}
	}
	if !noManualSecretStepsRe.MatchString(readme) {
		t.Error(`README.md must state "there are no manual secret steps"`)
	}
}

// TestReadmeRequiredContent pins the load-bearing facts the rewrite must keep:
// the env scheme, the NATS client name env, the structured-mode content type,
// the real endpoints, the deployment paths, the 1 MiB body cap, the config
// precedence, and the Release heading that keeps the #release anchor alive.
func TestReadmeRequiredContent(t *testing.T) {
	readme := readRepoFile(t, "README.md")
	for _, required := range []string{
		"CASA_5G_",
		"HOSTNAME",
		"application/cloudevents+json",
		"/healthz",
		"/version",
		"/metrics",
		"/api/v1/event",
		"kubectl apply -k",
		"overlays/dev",
		"1 MiB",
	} {
		if !strings.Contains(readme, required) {
			t.Errorf("README.md must contain %q", required)
		}
	}
	if !precedenceRe.MatchString(readme) {
		t.Error("README.md must state the flag > env > file precedence")
	}
	if !releaseHeadingRe.MatchString(readme) {
		t.Error("README.md must keep a Release heading (the #release anchor)")
	}
}

// subjectMatches reports whether a JetStream stream subject pattern covers an
// event's NATS subject. It handles exact matches and the trailing ".>"
// wildcard used by the README's quick-start config; it is deliberately
// minimal and never over-matches.
func subjectMatches(subject, name string) bool {
	if subject == name {
		return true
	}
	if strings.HasSuffix(subject, ".>") {
		return strings.HasPrefix(name, strings.TrimSuffix(subject, ">"))
	}
	return false
}

// TestReadmeQuickStartAgrees guards acceptance criterion #4: the quick-start
// config's filter and stream must match the event type used in the README's
// curl sample, so following the README verbatim actually publishes an event
// instead of silently dropping it with HTTP 200.
func TestReadmeQuickStartAgrees(t *testing.T) {
	readme := readRepoFile(t, "README.md")

	// The first YAML block is the quick-start config.
	start := strings.Index(readme, "```yaml\n")
	if start < 0 {
		t.Fatal("no YAML config block found in README.md")
	}
	rest := readme[start+len("```yaml\n"):]
	end := strings.Index(rest, "```")
	if end < 0 {
		t.Fatal("unterminated YAML block in README.md")
	}
	var cfg map[string]any
	if err := yaml.Unmarshal([]byte(rest[:end]), &cfg); err != nil {
		t.Fatalf("quick-start config is not valid YAML: %v", err)
	}

	// The event type used by the curl samples.
	types := eventTypeRe.FindAllStringSubmatch(readme, -1)
	if len(types) == 0 {
		t.Fatal("no event type found in README curl samples")
	}
	eventType := types[0][1]

	nats, _ := cfg["nats"].(map[string]any)
	routing, _ := cfg["routing"].(map[string]any)

	// A filter whose CEL references the sample event type.
	filtered := false
	if filters, ok := routing["filters"].([]any); ok {
		for _, f := range filters {
			fm, _ := f.(map[string]any)
			cel, _ := fm["cel"].(string)
			if strings.Contains(cel, eventType) {
				filtered = true
				break
			}
		}
	}
	if !filtered {
		t.Errorf("quick-start config has no routing filter matching sample event type %q", eventType)
	}

	// A provisioned stream whose subjects cover the event type (the CE_TYPE
	// target publishes under the event type itself).
	covered := false
	if streams, ok := nats["streamsConfig"].([]any); ok {
		for _, s := range streams {
			sm, _ := s.(map[string]any)
			subjects, _ := sm["subjects"].([]any)
			for _, sub := range subjects {
				if str, ok := sub.(string); ok && subjectMatches(str, eventType) {
					covered = true
				}
			}
		}
	}
	if !covered {
		t.Errorf("quick-start config has no stream subject covering sample event type %q", eventType)
	}
}
