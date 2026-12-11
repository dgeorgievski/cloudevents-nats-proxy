package nats

import (
	"testing"

	"github.com/dgeorgievski/cloudevents-nats-proxy/pkg/config"
)

// TestSubjectEqualsType verifies the core CNE routing contract: after
// ProcessEvent, the NATS publish subject equals event.Type() exactly — no
// prefix, no transformation, no filter evaluation.
func TestSubjectEqualsType(t *testing.T) {
	eventTypes := []string{
		"io.cne.k8s.deployment-state.v1",
		"io.cne.testing.result.v1",
		"io.cne.notify.created.v1",
		"com.vendor.sensor.reading.v1",
		"com.acme.a.b.c.v2",
	}

	mock := installPublishMock(t, nil, nil)

	for _, eventType := range eventTypes {
		if err := callProcessEvent(t, newEvent(eventType, "src")); err != nil {
			t.Fatalf("ProcessEvent(%q) returned error: %v", eventType, err)
		}
	}

	subjects := mock.subjects()
	if len(subjects) != len(eventTypes) {
		t.Fatalf("expected %d publishes (one per event), got %d: %v", len(eventTypes), len(subjects), subjects)
	}
	for i, eventType := range eventTypes {
		if subjects[i] != eventType {
			t.Errorf("publish %d: subject %q, want %q", i, subjects[i], eventType)
		}
	}
}

// TestNoSilentDrop pins that ProcessEvent has no "unmatched" path: every
// event — including types the legacy CEL filters would have silently dropped
// — is published exactly once to its own type. Type-grammar validation lives
// upstream in the HTTP layer; the publish path never drops.
func TestNoSilentDrop(t *testing.T) {
	eventTypes := []string{
		"io.cne.k8s.deployment-state.v1",
		"io.cne.testing.result.v1",
		"com.vendor.sensor.reading.v1",
		// Non-conforming / legacy-style types: the publish path still
		// forwards them; validation is the HTTP layer's job.
		"foo",
		"healthcat.tekton",
		"legacy.three.token",
	}

	mock := installPublishMock(t, nil, nil)

	for _, eventType := range eventTypes {
		if err := callProcessEvent(t, newEvent(eventType, "src")); err != nil {
			t.Fatalf("ProcessEvent(%q) returned error: %v", eventType, err)
		}
	}

	subjects := mock.subjects()
	if len(subjects) != len(eventTypes) {
		t.Fatalf("expected exactly one publish per event (%d), got %d: %v",
			len(eventTypes), len(subjects), subjects)
	}
	for i, eventType := range eventTypes {
		if subjects[i] != eventType {
			t.Errorf("publish %d: subject %q, want %q", i, subjects[i], eventType)
		}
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
