package nats

import (
	"testing"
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
