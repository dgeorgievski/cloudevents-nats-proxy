package nats

import (
	"errors"
	"fmt"
	"regexp"
	"strings"

	"github.com/dgeorgievski/cloudevents-nats-proxy/pkg/config"
)

// derivePrefix is the hardcoded reserved prefix of the derived subject
// space (issue #41). First-party types derive subjects under it; explicit
// mappings must stay outside it (ValidateRouting), so the derived space is
// owned solely by the derivation rule.
const derivePrefix = "events."

// ErrUnroutable marks the errors ResolveRoute/DeriveSubject return when an
// event type has no canonical NATS destination: not first-party and not
// explicitly mapped, or first-party but the type grammar leaves too little
// to derive from. The HTTP layer maps them to 422 no_route — an explicit
// unroutable outcome, never a silent drop.
var ErrUnroutable = errors.New("unroutable event type")

// mappingTypeVersionRe matches the CNE type version anchor (same grammar as
// the HTTP layer's validateType): the last dot-separated token of a mapping
// type MUST be v<major>, a positive integer.
var mappingTypeVersionRe = regexp.MustCompile(`^v[1-9][0-9]*$`)

// isPublishLegalToken reports whether tok is a legal NATS publish token:
// non-empty, every byte printable ASCII (0x21–0x7E — space and control bytes
// excluded), and containing neither of the reserved wildcard characters
// '*' or '>'. A literal publish destination must never contain them; this
// is a conservative subset of server-valid literal subjects, so an accepted
// subject is never mangled or wildcard-interpreted.
func isPublishLegalToken(tok string) bool {
	if tok == "" {
		return false
	}
	for i := range len(tok) {
		b := tok[i]
		if b < 0x21 || b > 0x7E {
			return false
		}
		if b == '*' || b == '>' {
			return false
		}
	}
	return true
}

// tokenPrefix reports whether prefix's tokens are a token-prefix of
// tokens (whole-token comparison, never substring).
func tokenPrefix(prefix, tokens []string) bool {
	if len(prefix) > len(tokens) {
		return false
	}
	for i, p := range prefix {
		if p != tokens[i] {
			return false
		}
	}
	return true
}

// DeriveSubject derives the canonical subject for a first-party type
// (issue #41 §2.2): every dot-separated token between the declared
// namespace and the version token is preserved, the version token's leading
// "v" is stripped, and the result is prefixed with the reserved "events."
// space — e.g. io.cne.k8s.deployment-state.v1 under namespace io.cne
// derives events.k8s.deployment-state.1.
//
// It fails (wrapping ErrUnroutable) when the type does not sit under the
// namespace as a proper token-prefix, when fewer than two tokens sit
// between the namespace and the version token, when the version token does
// not start with "v", or when any derived token is not a legal NATS publish
// token. Input is never mangled: failure yields the explicit unroutable
// outcome, never a rewritten subject.
func DeriveSubject(eventType, namespace string) (string, error) {
	tokens := strings.Split(eventType, ".")
	nsTokens := strings.Split(namespace, ".")

	if nsTokens[0] == "" {
		return "", fmt.Errorf("%w: namespace %q is empty", ErrUnroutable, namespace)
	}
	if !tokenPrefix(nsTokens, tokens) || len(nsTokens) == len(tokens) {
		return "", fmt.Errorf("%w: type %q does not sit under first-party namespace %q", ErrUnroutable, eventType, namespace)
	}

	versionToken := tokens[len(tokens)-1]
	if !strings.HasPrefix(versionToken, "v") || len(versionToken) < 2 {
		return "", fmt.Errorf("%w: type %q does not end with a v<major> version token", ErrUnroutable, eventType)
	}

	// remainder := every token between the namespace and the version token.
	remainder := tokens[len(nsTokens) : len(tokens)-1]
	if len(remainder) < 2 {
		return "", fmt.Errorf("%w: first-party type %q carries fewer than two tokens between namespace %q and its version token — derivation needs at least a domain and an event", ErrUnroutable, eventType, namespace)
	}

	major := versionToken[1:] // strip the leading "v": "v1" -> "1", "v10" -> "10"
	subject := derivePrefix + strings.Join(append(append([]string{}, remainder...), major), ".")

	// Re-check the assembled subject's tokens: DeriveSubject is callable
	// outside the HTTP gate order, so it enforces its own contract.
	for _, tok := range strings.Split(subject, ".") {
		if !isPublishLegalToken(tok) {
			return "", fmt.Errorf("%w: derived subject token %q from type %q is not a legal NATS publish token", ErrUnroutable, tok, eventType)
		}
	}

	return subject, nil
}

// ResolveRoute maps an event type to its one canonical NATS subject
// (issue #41). Precedence: first-party derivation → exact mapping →
// ErrUnroutable. If the type sits under any declared first-party namespace,
// DeriveSubject is final (success or failure — no fall-through to mappings);
// otherwise the type must match a mapping's type exactly. It is a pure
// function of type + loaded config: no dump-mode or stream-coverage escapes
// (those live in RouteKnown).
func ResolveRoute(eventType string) (string, error) {
	tokens := strings.Split(eventType, ".")

	for _, ns := range config.Conf.Routing.FirstParty.Namespaces {
		nsTokens := strings.Split(ns, ".")
		if nsTokens[0] != "" && tokenPrefix(nsTokens, tokens) && len(nsTokens) < len(tokens) {
			return DeriveSubject(eventType, ns)
		}
	}

	for _, m := range config.Conf.Routing.Mappings {
		if m.Type == eventType {
			return m.Subject, nil
		}
	}

	return "", fmt.Errorf("%w: type %q is not first-party and carries no explicit mapping", ErrUnroutable, eventType)
}

// ValidateRouting checks the routing configuration at boot (issue #41);
// main() fails startup on any error. It runs unconditionally — routing is
// not authorization — and is config-only (no NATS connection), so it fails
// before any side effect. It shares subjectMatchesNATS with RouteKnown, so
// the boot-time coverage check and the per-request coverage gate use
// identical wildcard semantics by construction.
//
// Rules (§6.4): R1 non-empty routing (at least one namespace or mapping);
// R2 namespaces non-empty with publish-legal tokens and at most one
// namespace (nested namespaces are ambiguous; disjoint namespaces derive
// overlapping subject spaces because derivation strips the prefix);
// R3 mappings: exact-grammar type keys, no duplicate types, no mapped type
// under a declared namespace, publish-legal subjects outside the derived
// events. space, and (when streams are configured) each subject covered by
// at least one stream subject.
func ValidateRouting() error {
	r := config.Conf.Routing

	// R1 — non-empty routing: without any namespace or mapping no type can
	// ever be routed (every request 422). A pre-#41 config file fails boot
	// here with an explicit message instead of silently rejecting everything.
	if len(r.FirstParty.Namespaces) == 0 && len(r.Mappings) == 0 {
		return errors.New("routing configuration is empty: declare at least one routing.firstParty.namespaces entry or one routing.mappings entry — without them no event type can be routed")
	}

	// R2 — namespaces: non-empty, publish-legal tokens, and at most one
	// namespace per deployment.
	for i, ns := range r.FirstParty.Namespaces {
		if ns == "" {
			return fmt.Errorf("routing.firstParty.namespaces[%d]: namespace must not be empty", i)
		}
		for _, tok := range strings.Split(ns, ".") {
			if !isPublishLegalToken(tok) {
				return fmt.Errorf("routing.firstParty.namespaces[%d]: namespace %q contains token %q that is not a legal NATS publish token (wildcards, whitespace and non-ASCII are rejected)", i, ns, tok)
			}
		}
		// Any second namespace collides with this one — either it subsumes
		// it (nested stems) or both derive the same subject space — so the
		// first subsequent namespace decides the diagnostic.
		for _, other := range r.FirstParty.Namespaces[i+1:] {
			a, b := strings.Split(ns, "."), strings.Split(other, ".")
			if tokenPrefix(a, b) || tokenPrefix(b, a) {
				return fmt.Errorf("conflicting namespace ownership: %q subsumes %q — a type under both would derive two different subjects", ns, other)
			}
			// Constructive witness: derivation strips the namespace prefix,
			// so <A>.<d>.<e>.v<m> and <B>.<d>.<e>.v<m> derive the SAME
			// subject events.<d>.<e>.<m> for any legal tokens.
			return fmt.Errorf("ownership collision: namespaces %q and %q derive overlapping subject spaces — derivation strips the namespace prefix, so <A>.<d>.<e>.v<m> and <B>.<d>.<e>.v<m> derive the same subject events.<d>.<e>.<m>; declare at most one first-party namespace and map additional subject spaces explicitly", ns, other)
		}
	}

	// R3 — mappings: grammar, uniqueness, namespace disjointness, subject
	// legality, derived-space exclusion, and stream coverage.
	seen := make(map[string]int, len(r.Mappings))
	for i, m := range r.Mappings {
		if m.Type == "" {
			return fmt.Errorf("routing.mappings[%d]: type must not be empty", i)
		}
		tokens := strings.Split(m.Type, ".")
		if len(tokens) < 4 {
			return fmt.Errorf("routing.mappings[%d]: type %q must have at least 4 dot-separated tokens", i, m.Type)
		}
		if !mappingTypeVersionRe.MatchString(tokens[len(tokens)-1]) {
			return fmt.Errorf("routing.mappings[%d]: type %q must end with a version token matching v<major> (e.g. v1)", i, m.Type)
		}
		for _, tok := range tokens {
			if !isPublishLegalToken(tok) {
				return fmt.Errorf("routing.mappings[%d]: type %q contains token %q that is not a legal NATS publish token (wildcards * and > are rejected)", i, m.Type, tok)
			}
		}
		if first, dup := seen[m.Type]; dup {
			return fmt.Errorf("ambiguous mapping: type %q is mapped at both index %d and index %d", m.Type, first, i)
		}
		seen[m.Type] = i

		for _, ns := range r.FirstParty.Namespaces {
			nsTokens := strings.Split(ns, ".")
			if nsTokens[0] != "" && tokenPrefix(nsTokens, tokens) && len(nsTokens) < len(tokens) {
				return fmt.Errorf("conflicting ownership: mapped type %q is under first-party namespace %q — first-party types derive, they are not mapped", m.Type, ns)
			}
		}

		if m.Subject == "" {
			return fmt.Errorf("routing.mappings[%d]: subject must not be empty", i)
		}
		for _, tok := range strings.Split(m.Subject, ".") {
			if !isPublishLegalToken(tok) {
				return fmt.Errorf("routing.mappings[%d]: mapping %q: subject %q is not a valid literal NATS subject (token %q contains wildcards, whitespace or non-ASCII)", i, m.Type, m.Subject, tok)
			}
		}
		if subjectMatchesNATS(m.Subject, derivePrefix+">") {
			return fmt.Errorf("routing.mappings[%d]: mapping %q: subject %q lies inside the derived events. subject space owned by first-party derivation", i, m.Type, m.Subject)
		}

		// Stream coverage: a mapping destination is a fixed subject, so its
		// coverage is decidable at boot. Empty streamsConfig skips the check
		// (mirrors RouteKnown's escape).
		if len(config.Conf.Nats.StreamsConfig) > 0 {
			covered := false
			for _, sc := range config.Conf.Nats.StreamsConfig {
				for _, pattern := range sc.Subjects {
					if subjectMatchesNATS(m.Subject, pattern) {
						covered = true
						break
					}
				}
				if covered {
					break
				}
			}
			if !covered {
				return fmt.Errorf("routing.mappings[%d]: mapping %q: subject %q is outside every configured stream subject", i, m.Type, m.Subject)
			}
		}
	}

	return nil
}

// RouteKnown reports whether the configured streams cover the given NATS
// subject. It is the route-coverage gate of the ingest contract: a valid,
// authorized event whose type no configured stream covers answers 422
// no_route instead of surfacing as an indistinct 500 publish failure.
//
// Two escapes keep the gate from rejecting events it cannot judge:
//   - DumpEvents debug mode: nothing is published, so no route assertion is
//     made (always true).
//   - No streams configured: there is nothing to assert against; JetStream
//     still surfaces real publish failures as 500 (always true).
//
// The check is config-derived — the same config.Conf.Nats.StreamsConfig that
// SetupStreamsConsumers provisions streams from — so it agrees with
// provisioned streams by construction; out-of-band streams are deliberately
// not consulted (documented limitation).
func RouteKnown(subject string) bool {
	if config.Conf.Nats.DumpEvents != nil && config.Conf.Nats.DumpEvents.PrintReqFields {
		return true
	}

	if len(config.Conf.Nats.StreamsConfig) == 0 {
		return true
	}

	for _, sc := range config.Conf.Nats.StreamsConfig {
		for _, pattern := range sc.Subjects {
			if subjectMatchesNATS(subject, pattern) {
				return true
			}
		}
	}

	return false
}

// subjectMatchesNATS reports whether a JetStream stream subject pattern covers
// the subject, using standard NATS wildcard semantics: "*" matches exactly one
// token, ">" matches one or more trailing tokens and is valid only in the last
// position. Tokens are dot-separated and compared whole.
func subjectMatchesNATS(subject, pattern string) bool {
	p := strings.Split(pattern, ".")
	s := strings.Split(subject, ".")

	for i, tok := range p {
		if tok == ">" {
			// ">" is valid only in the last position and needs at least one
			// trailing subject token.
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
