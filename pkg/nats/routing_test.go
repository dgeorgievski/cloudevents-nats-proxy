package nats

import (
	"errors"
	"testing"

	"github.com/dgeorgievski/cloudevents-nats-proxy/pkg/config"
)

// snapshotRouting snapshots and restores config.Conf.Routing (mirrors
// snapshotNatsRouting).
func snapshotRouting(t *testing.T) {
	t.Helper()

	saved := config.Conf.Routing
	t.Cleanup(func() {
		config.Conf.Routing = saved
	})
}

// TestResolveRoute_FirstPartyDerivation pins the derivation contract
// (§2.2/§2.4): types under a declared first-party namespace derive their
// canonical subject — every token between the namespace and the version
// token is preserved, the "v" is stripped, and the result lands under the
// reserved events. prefix.
func TestResolveRoute_FirstPartyDerivation(t *testing.T) {
	snapshotRouting(t)
	config.Conf.Routing = config.Routing{
		FirstParty: config.FirstParty{Namespaces: []string{"io.cne", "acme"}},
	}

	cases := []struct {
		eventType string
		want      string
	}{
		{"io.cne.k8s.deployment-state.v1", "events.k8s.deployment-state.1"},
		{"io.cne.testing.result.v1", "events.testing.result.1"},
		{"io.cne.notify.created.v1", "events.notify.created.1"},
		{"io.cne.k8s.node-pressure.v1", "events.k8s.node-pressure.1"},
		{"io.cne.build.pipelinerun.started.v1", "events.build.pipelinerun.started.1"},
		{"io.cne.a.b.c.v1", "events.a.b.c.1"},
		// New versions of existing events route the same way.
		{"io.cne.k8s.deployment-state.v2", "events.k8s.deployment-state.2"},
		{"io.cne.k8s.deployment-state.v10", "events.k8s.deployment-state.10"},
		// A 1-token namespace derives the same way.
		{"acme.order.created.v1", "events.order.created.1"},
	}

	for _, tc := range cases {
		got, err := ResolveRoute(tc.eventType)
		if err != nil {
			t.Errorf("ResolveRoute(%q): unexpected error: %v", tc.eventType, err)
			continue
		}
		if got != tc.want {
			t.Errorf("ResolveRoute(%q) = %q, want %q", tc.eventType, got, tc.want)
		}
	}
}

// TestResolveRoute_DerivationFailures pins the deterministic failure modes
// of the derivation: a first-party type with fewer than two tokens between
// the namespace and the version token, or carrying a token that is not a
// legal NATS publish token (wildcards, whitespace, non-ASCII), yields an
// error wrapping ErrUnroutable — never a mangled subject.
func TestResolveRoute_DerivationFailures(t *testing.T) {
	snapshotRouting(t)
	config.Conf.Routing = config.Routing{
		FirstParty: config.FirstParty{Namespaces: []string{"io.cne"}},
	}

	failing := []string{
		"io.cne.created.v1",              // 1-token remainder: no domain+event beyond the namespace
		"io.cne.a.v1",                    // same, spelled out
		"io.cne.k8s.*.v1",                // wildcard token
		"io.cne.k8s.>.v1",                // trailing-wildcard token
		"io.cne.k8s.deployment state.v1", // whitespace token
		"io.cne.kün.st.v1",               // non-ASCII token
	}

	for _, eventType := range failing {
		got, err := ResolveRoute(eventType)
		if err == nil {
			t.Errorf("ResolveRoute(%q) = %q, want an ErrUnroutable error", eventType, got)
			continue
		}
		if got != "" {
			t.Errorf("ResolveRoute(%q): failure must not yield a subject, got %q", eventType, got)
		}
		if !errors.Is(err, ErrUnroutable) {
			t.Errorf("ResolveRoute(%q): error %v does not wrap ErrUnroutable", eventType, err)
		}
	}
}

// TestResolveRoute_Mappings pins the explicit-mapping class: exact string
// equality on the mapping type key (no wildcards, no patterns), multiple
// entries, and near-misses that do NOT match.
func TestResolveRoute_Mappings(t *testing.T) {
	snapshotRouting(t)
	config.Conf.Routing = config.Routing{
		Mappings: []config.RouteMapping{
			{Type: "com.vendor.sensor.reading.v1", Subject: "vendor.sensor.reading.1"},
			// Many external types may share one canonical destination.
			{Type: "com.vendor.a.x.v1", Subject: "vendor.shared.1"},
			{Type: "com.vendor.b.x.v1", Subject: "vendor.shared.1"},
			// A wildcard-looking key is a literal key: it never pattern-matches.
			{Type: "com.vendor.*.reading.v1", Subject: "vendor.literal.1"},
		},
	}

	hits := map[string]string{
		"com.vendor.sensor.reading.v1": "vendor.sensor.reading.1",
		"com.vendor.a.x.v1":            "vendor.shared.1",
		"com.vendor.b.x.v1":            "vendor.shared.1",
		"com.vendor.*.reading.v1":      "vendor.literal.1", // exact match on the literal key
	}
	for eventType, want := range hits {
		got, err := ResolveRoute(eventType)
		if err != nil {
			t.Errorf("ResolveRoute(%q): unexpected error: %v", eventType, err)
			continue
		}
		if got != want {
			t.Errorf("ResolveRoute(%q) = %q, want %q", eventType, got, want)
		}
	}

	misses := []string{
		"com.vendor.sensor.reading.v2",  // near-miss version
		"com.vendor.sensor.readings.v1", // near-miss token
		"com.vendor.other.reading.v1",   // the wildcard key does not cover it
	}
	for _, eventType := range misses {
		got, err := ResolveRoute(eventType)
		if err == nil {
			t.Errorf("ResolveRoute(%q) = %q, want ErrUnroutable", eventType, got)
		} else if !errors.Is(err, ErrUnroutable) {
			t.Errorf("ResolveRoute(%q): error %v does not wrap ErrUnroutable", eventType, err)
		}
	}
}

// TestResolveRoute_Unroutable pins the explicit unroutable outcome: an
// external type with no mapping, or an empty routing config, yields an
// error wrapping ErrUnroutable and no subject.
func TestResolveRoute_Unroutable(t *testing.T) {
	snapshotRouting(t)

	config.Conf.Routing = config.Routing{
		FirstParty: config.FirstParty{Namespaces: []string{"io.cne"}},
	}
	if got, err := ResolveRoute("com.vendor.unmapped.pulse.v1"); err == nil || !errors.Is(err, ErrUnroutable) || got != "" {
		t.Errorf("unmapped external type: got (%q, %v), want (\"\", ErrUnroutable)", got, err)
	}

	config.Conf.Routing = config.Routing{}
	if got, err := ResolveRoute("io.cne.k8s.deployment-state.v1"); err == nil || !errors.Is(err, ErrUnroutable) || got != "" {
		t.Errorf("empty routing config: got (%q, %v), want (\"\", ErrUnroutable)", got, err)
	}
}

// TestResolveRoute_Precedence pins the resolution order (§2.5):
// first-party derivation → exact mapping → ErrUnroutable. The classes are
// disjoint by configuration (ValidateRouting rejects mapped types under
// namespaces), but the order is contractual even for a hand-built config
// that bypasses validation: derivation wins, and a failed derivation does
// NOT fall through to a mapping.
func TestResolveRoute_Precedence(t *testing.T) {
	snapshotRouting(t)
	config.Conf.Routing = config.Routing{
		FirstParty: config.FirstParty{Namespaces: []string{"io.cne"}},
		Mappings: []config.RouteMapping{
			// Illegal config built directly (ValidateRouting would reject
			// these keys — mapping types under a namespace): derivation must
			// win regardless.
			{Type: "io.cne.k8s.deployment-state.v1", Subject: "should.not.win"},
			{Type: "io.cne.created.v1", Subject: "should.not.win.either"},
		},
	}

	got, err := ResolveRoute("io.cne.k8s.deployment-state.v1")
	if err != nil || got != "events.k8s.deployment-state.1" {
		t.Errorf("derivation must win over a conflicting mapping: got (%q, %v)", got, err)
	}

	// A first-party type whose derivation fails must NOT fall through to a
	// mapping, even when one exists for the same type.
	got, err = ResolveRoute("io.cne.created.v1")
	if err == nil || !errors.Is(err, ErrUnroutable) || got != "" {
		t.Errorf("failed derivation must not fall through to a mapping: got (%q, %v)", got, err)
	}
}

// snapshotNatsRouting snapshots and restores the config.Conf.Nats fields the
// RouteKnown tests mutate (pattern from nats_test.go's resetNatsState).
func snapshotNatsRouting(t *testing.T) {
	t.Helper()

	savedStreams := config.Conf.Nats.StreamsConfig
	savedDump := config.Conf.Nats.DumpEvents
	t.Cleanup(func() {
		config.Conf.Nats.StreamsConfig = savedStreams
		config.Conf.Nats.DumpEvents = savedDump
	})
}

// TestIsPublishLegalToken pins the NATS publish-token predicate (§2.3):
// non-empty, printable ASCII only, no wildcard characters.
func TestIsPublishLegalToken(t *testing.T) {
	legal := []string{"events", "k8s", "deployment-state", "1", "a", "Z", "0", "!", "~"}
	for _, tok := range legal {
		if !isPublishLegalToken(tok) {
			t.Errorf("isPublishLegalToken(%q) = false, want true", tok)
		}
	}

	illegal := []string{"", "*", ">", "a*", "a>b", "*a", ">", "a b", " ", "kün", "\t", "\x00", "\x7f"}
	for _, tok := range illegal {
		if isPublishLegalToken(tok) {
			t.Errorf("isPublishLegalToken(%q) = true, want false", tok)
		}
	}
}

// TestDeriveSubject_Direct exercises DeriveSubject outside ResolveRoute,
// including its own guards: a type not under the namespace and a malformed
// version token both fail with ErrUnroutable.
func TestDeriveSubject_Direct(t *testing.T) {
	got, err := DeriveSubject("io.cne.k8s.deployment-state.v1", "io.cne")
	if err != nil || got != "events.k8s.deployment-state.1" {
		t.Errorf("DeriveSubject = (%q, %v), want (events.k8s.deployment-state.1, nil)", got, err)
	}

	if _, err := DeriveSubject("com.vendor.sensor.reading.v1", "io.cne"); !errors.Is(err, ErrUnroutable) {
		t.Errorf("type outside namespace: got (%v), want ErrUnroutable", err)
	}
	if _, err := DeriveSubject("io.cne.k8s.deployment-state.x1", "io.cne"); !errors.Is(err, ErrUnroutable) {
		t.Errorf("bad version token: got (%v), want ErrUnroutable", err)
	}
}

// TestRouteKnown verifies the route-coverage gate: a subject is known when a
// configured stream's subject pattern covers it, and unknown otherwise. The
// check is config-derived — it agrees with provisioned streams by
// construction.
func TestRouteKnown(t *testing.T) {
	snapshotNatsRouting(t)

	config.Conf.Nats.DumpEvents = nil
	config.Conf.Nats.StreamsConfig = []config.StreamConfig{
		{Name: "EVENTS", Subjects: []string{"io.cne.>"}},
	}

	cases := []struct {
		subject string
		want    bool
	}{
		{"io.cne.k8s.deployment-state.v1", true}, // covered by io.cne.>
		{"io.cne.testing.result.v1", true},       // covered by io.cne.>
		{"io.cne", false},                        // ">" needs one or more trailing tokens
		{"com.vendor.sensor.reading.v1", false},  // outside every configured pattern
		{"io", false},                            // prefix token only
	}

	for _, tc := range cases {
		if got := RouteKnown(tc.subject); got != tc.want {
			t.Errorf("RouteKnown(%q) = %v, want %v", tc.subject, got, tc.want)
		}
	}
}

// TestRouteKnownEmptyStreams pins the empty-StreamsConfig escape: with no
// streams configured there is nothing to assert against, so every subject is
// "known" (JetStream still surfaces real publish failures as 500). This keeps
// unit tests — where StreamsConfig is empty — green.
func TestRouteKnownEmptyStreams(t *testing.T) {
	snapshotNatsRouting(t)

	config.Conf.Nats.DumpEvents = nil
	config.Conf.Nats.StreamsConfig = nil

	for _, subject := range []string{"io.cne.anything.v1", "com.vendor.x", ""} {
		if !RouteKnown(subject) {
			t.Errorf("RouteKnown(%q) = false with empty StreamsConfig, want true", subject)
		}
	}
}

// TestRouteKnownDumpMode pins the DumpEvents escape: in debug dump mode
// nothing is published, so no route assertion is made — every subject is
// "known".
func TestRouteKnownDumpMode(t *testing.T) {
	snapshotNatsRouting(t)

	config.Conf.Nats.DumpEvents = &config.DumpEvents{PrintReqFields: true}
	config.Conf.Nats.StreamsConfig = []config.StreamConfig{
		{Name: "EVENTS", Subjects: []string{"io.cne.>"}},
	}

	// A subject no stream covers is still "known" in dump mode.
	if !RouteKnown("com.vendor.sensor.reading.v1") {
		t.Error("RouteKnown in DumpEvents mode = false, want true (nothing is published)")
	}
}

// TestSubjectMatchesNATS pins the NATS/JetStream wildcard semantics used by
// the route gate: "*" matches exactly one token, ">" matches one or more
// trailing tokens and is valid only in the last position.
func TestSubjectMatchesNATS(t *testing.T) {
	cases := []struct {
		subject, pattern string
		want             bool
	}{
		{"io.cne.k8s.deployment-state.v1", "io.cne.>", true},
		{"io.cne", "io.cne.>", false},          // ">" needs ≥1 trailing token
		{"io.cne.a.b", "io.cne.>", true},       // ">" eats the whole tail
		{"io.cne.k8s", "io.cne.*", true},       // "*" matches exactly one token
		{"io.cne.k8s.node", "io.cne.*", false}, // "*" does not eat two tokens
		{"io.cne", "io.cne.*", false},          // "*" needs its one token
		{"io.cne.k8s.deployment-state.v1", "io.cne.k8s.deployment-state.v1", true},
		{"io.cne.k8s.deployment-state.v2", "io.cne.k8s.deployment-state.v1", false},
		{"a.b.c.d", ">.x", false}, // ">" is valid only in the last position
		{"io.cne.x", "io.*.x", true},
		{"io.cne.x.y", "io.*.x", false},
	}

	for _, tc := range cases {
		if got := subjectMatchesNATS(tc.subject, tc.pattern); got != tc.want {
			t.Errorf("subjectMatchesNATS(%q, %q) = %v, want %v", tc.subject, tc.pattern, got, tc.want)
		}
	}
}
