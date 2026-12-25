package main

import (
	"os"
	"regexp"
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

// shippedTypeVersionRe mirrors the CNE type grammar's version anchor used
// by the routing-agreement guard.
var shippedTypeVersionRe = regexp.MustCompile(`^v[1-9][0-9]*$`)

// TestShippedConfigsNoLegacyKeys guards every shipped config sample against
// the pre-2.0.0 schema issue #39 removed: the legacy routing.filters/cel/
// target shape, nats.stream, nats.consumer and frontEnd may not appear; the
// routing key (issue #41) is allowed ONLY in the new shape (firstParty /
// mappings); stream subjects must be wildcard subjects covering the derived
// events. space (e.g. events.>); and no Tekton framing may remain. Pure
// os+yaml parsing (mirrors release_workflow_test.go), so it triggers no
// app-package init() side effects and needs no NATS server.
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

		// Removed top-level keys. The routing key exists again (issue #41)
		// but ONLY in the new shape: firstParty/mappings. The legacy
		// routing.filters/cel/target shape keeps no home.
		if routingSec, ok := doc["routing"]; ok {
			rm, _ := routingSec.(map[string]any)
			if rm == nil {
				t.Errorf("%s: routing section must be a mapping", path)
			} else {
				for _, key := range []string{"filters", "cel", "target"} {
					if _, ok := rm[key]; ok {
						t.Errorf("%s: must not contain the removed routing.%s key", path, key)
					}
				}
				for key := range rm {
					if key != "firstParty" && key != "mappings" {
						t.Errorf("%s: routing may only carry firstParty/mappings keys, got %q", path, key)
					}
				}
			}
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
					t.Errorf("%s: streamsConfig[%d] subject %q is not a wildcard; use wildcard subjects covering the derived events. space, e.g. events.>", path, i, str)
				}
			}
		}
	}
}

// subjectCovers mirrors pkg/nats.subjectMatchesNATS semantics in pure form:
// "*" matches exactly one token, ">" matches one or more trailing tokens and
// is valid only in the last position. Tokens are dot-separated, compared
// whole. The guard pins the contract without importing the app packages.
func subjectCovers(subject, pattern string) bool {
	p := strings.Split(pattern, ".")
	s := strings.Split(subject, ".")

	for i, tok := range p {
		if tok == ">" {
			return i == len(p)-1 && len(s) > i
		}
		if i >= len(s) {
			return false
		}
		if tok != "*" && tok != s[i] {
			return false
		}
	}

	return len(p) == len(s)
}

// scopeCovers mirrors authz.matchScope for the trailing-"*" grant patterns:
// a trailing "*" matches one or more tokens beyond the stem; an exact
// pattern matches token-for-token at equal length only.
func scopeCovers(pattern, value string) bool {
	if pattern == "" || value == "" {
		return false
	}
	p := strings.Split(pattern, ".")
	v := strings.Split(value, ".")

	if p[len(p)-1] == "*" {
		if len(v) < len(p) {
			return false
		}
		p = p[:len(p)-1]
	} else if len(p) != len(v) {
		return false
	}

	for i := range p {
		if p[i] != v[i] {
			return false
		}
	}
	return true
}

// underNamespace reports whether eventType's dot-separated tokens begin with
// the namespace's tokens as a proper token-prefix.
func underNamespace(eventType, namespace string) bool {
	tokens := strings.Split(eventType, ".")
	nsTokens := strings.Split(namespace, ".")
	if len(nsTokens) >= len(tokens) {
		return false
	}
	for i, ns := range nsTokens {
		if ns != tokens[i] {
			return false
		}
	}
	return true
}

// TestShippedConfigsRoutingAgreement checks every shipped config's routing
// section against its own streams and grants (issue #41 §8.5):
//
//   - A1: no mapping type sits under a declared first-party namespace;
//   - A2: every mapping type passes the type grammar (≥4 tokens, v<major> tail);
//   - A3: every mapping subject is covered by ≥1 stream subject;
//   - A4: no mapping subject lies inside the derived events. space;
//   - A5 (enforcement on with producers): every mapping type is granted via
//     some producer's externalTypes;
//   - A6 (same condition): every declared namespace admits a type for some
//     shipped producer.
func TestShippedConfigsRoutingAgreement(t *testing.T) {
	for _, path := range shippedConfigs {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Errorf("%s: read: %v", path, err)
			continue
		}

		var doc map[string]any
		if err := yaml.Unmarshal(raw, &doc); err != nil {
			t.Errorf("%s: parse: %v", path, err)
			continue
		}

		routingSec, _ := doc["routing"].(map[string]any)
		if routingSec == nil {
			t.Errorf("%s: missing routing section", path)
			continue
		}

		// Declared first-party namespaces.
		var namespaces []string
		if fp, ok := routingSec["firstParty"].(map[string]any); ok {
			if nsList, ok := fp["namespaces"].([]any); ok {
				for _, ns := range nsList {
					str, _ := ns.(string)
					namespaces = append(namespaces, str)
				}
			}
		}

		// Mapping entries.
		type mapping struct{ typ, subject string }
		var mappings []mapping
		if mlist, ok := routingSec["mappings"].([]any); ok {
			for _, m := range mlist {
				mm, _ := m.(map[string]any)
				typ, _ := mm["type"].(string)
				subject, _ := mm["subject"].(string)
				mappings = append(mappings, mapping{typ: typ, subject: subject})
			}
		}

		// Configured stream subjects.
		natsSec, _ := doc["nats"].(map[string]any)
		var streamSubjects []string
		if natsSec != nil {
			if streams, ok := natsSec["streamsConfig"].([]any); ok {
				for _, s := range streams {
					sm, _ := s.(map[string]any)
					if subjects, ok := sm["subjects"].([]any); ok {
						for _, sub := range subjects {
							str, _ := sub.(string)
							streamSubjects = append(streamSubjects, str)
						}
					}
				}
			}
		}

		// A1 + A2: mapping type keys.
		for _, m := range mappings {
			for _, ns := range namespaces {
				if underNamespace(m.typ, ns) {
					t.Errorf("%s: mapping type %q is under declared first-party namespace %q — first-party types derive, they are not mapped", path, m.typ, ns)
				}
			}
			tokens := strings.Split(m.typ, ".")
			if len(tokens) < 4 {
				t.Errorf("%s: mapping type %q has fewer than 4 dot-separated tokens", path, m.typ)
				continue
			}
			if !shippedTypeVersionRe.MatchString(tokens[len(tokens)-1]) {
				t.Errorf("%s: mapping type %q does not end with a v<major> version token", path, m.typ)
			}
		}

		// A3 + A4: mapping subjects.
		for _, m := range mappings {
			covered := false
			for _, pat := range streamSubjects {
				if subjectCovers(m.subject, pat) {
					covered = true
					break
				}
			}
			if !covered {
				t.Errorf("%s: mapping subject %q is not covered by any configured stream subject", path, m.subject)
			}
			if subjectCovers(m.subject, "events.>") {
				t.Errorf("%s: mapping subject %q lies inside the derived events. subject space", path, m.subject)
			}
		}

		// A5 + A6: grant agreement — only meaningful when enforcement is on
		// with at least one producer configured.
		authzSec, _ := doc["authorization"].(map[string]any)
		enabled := false
		var producers []map[string]any
		if authzSec != nil {
			if e, ok := authzSec["enabled"].(bool); ok {
				enabled = e
			}
			if pl, ok := authzSec["producers"].([]any); ok {
				for _, p := range pl {
					if pm, ok := p.(map[string]any); ok {
						producers = append(producers, pm)
					}
				}
			}
		}
		if enabled && len(producers) > 0 {
			for _, m := range mappings {
				granted := false
				for _, p := range producers {
					if extList, ok := p["externalTypes"].([]any); ok {
						for _, e := range extList {
							if str, _ := e.(string); str == m.typ {
								granted = true
							}
						}
					}
				}
				if !granted {
					t.Errorf("%s: mapping type %q is not in any producer's externalTypes grants", path, m.typ)
				}
			}

			for _, ns := range namespaces {
				// ∃ typeNamespaces pattern covering a witness type under the
				// namespace (the dev overlay: io.cne.* covers io.cne.x.v1).
				probe := ns + ".x.v1"
				admitted := false
				for _, p := range producers {
					if tnList, ok := p["typeNamespaces"].([]any); ok {
						for _, tn := range tnList {
							if str, _ := tn.(string); scopeCovers(str, probe) {
								admitted = true
							}
						}
					}
				}
				if !admitted {
					t.Errorf("%s: declared namespace %q admits no type for any shipped producer", path, ns)
				}
			}
		}
	}
}
