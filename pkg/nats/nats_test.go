package nats

import (
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/dgeorgievski/cloudevents-nats-proxy/pkg/config"
)

// newEvent builds a minimal CloudEvent for publish-path tests.
func newEvent(eventType, source string) cloudevents.Event {
	// NewEvent initializes the event's data map, which the zero value lacks and
	// which SetType/SetSource require.
	e := cloudevents.NewEvent()
	e.SetType(eventType)
	e.SetSource(source)
	e.SetID("test-id")
	return e
}

// TestDumpEventEnabledNoStdoutDump verifies the production DumpEvents path
// works after the CEL-routing dump was replaced by structured logging of the
// event's routing fields. It must return nil and not panic.
func TestDumpEventEnabledNoStdoutDump(t *testing.T) {
	config.Conf.Nats.DumpEvents = &config.DumpEvents{PrintReqFields: true}

	if err := DumpEvent(newEvent("io.cne.k8s.deployment-state.v1", "src"), "events.k8s.deployment-state.1"); err != nil {
		t.Fatalf("DumpEvent returned error: %v", err)
	}
}

// TestProcessEventDumpEnabledReturnsNil verifies that when DumpEvents is
// enabled the production path short-circuits after DumpEvent and returns nil
// (the event is logged instead of published).
func TestProcessEventDumpEnabledReturnsNil(t *testing.T) {
	config.Conf.Nats.DumpEvents = &config.DumpEvents{PrintReqFields: true}
	if err := ProcessEvent(newEvent("io.cne.k8s.deployment-state.v1", "src"), "events.k8s.deployment-state.1"); err != nil {
		t.Fatalf("ProcessEvent with DumpEvents enabled should return nil, got: %v", err)
	}
}

// TestProcessEventNoNatsReturnsError verifies the production-path guard: with
// DumpEvents disabled and no NATS connection (init() cannot connect in tests),
// ProcessEvent returns an ErrNatsPublish-wrapped "NATS not connected" error
// instead of panicking.
func TestProcessEventNoNatsReturnsError(t *testing.T) {
	config.Conf.Nats.DumpEvents = nil
	err := ProcessEvent(newEvent("io.cne.k8s.deployment-state.v1", "src"), "events.k8s.deployment-state.1")
	if err == nil {
		t.Fatal("expected 'NATS not connected' error when DumpEvents disabled and not connected")
	}
	if !errors.Is(err, ErrNatsPublish) {
		t.Errorf("expected the error to wrap ErrNatsPublish, got %v", err)
	}
	if !strings.Contains(err.Error(), "NATS not connected") {
		t.Fatalf("unexpected error: %v", err)
	}
}

// TestProcessEventNotConnectedSurfacesFailure pins that a failure is never
// silent: with NATS not connected, ProcessEvent returns the error AND surfaces
// a failure notification on the shared sink.
func TestProcessEventNotConnectedSurfacesFailure(t *testing.T) {
	resetNatsState(t)

	// Not connected: the guard must reject the event.
	if err := ProcessEvent(newEvent("io.cne.k8s.deployment-state.v1", "src"), "events.k8s.deployment-state.1"); err == nil {
		t.Fatal("expected ProcessEvent to return an error when NATS is not connected")
	}

	// The failure must surface a notification on the shared sink (no silent
	// failure). Assert on notifyPosts, which is pinned once in init() and never
	// rewritten, so this path stays race-free under -race.
	postsBefore := atomic.LoadInt32(&notifyPosts)
	if !waitFor(t, 3*time.Second, func() bool {
		return atomic.LoadInt32(&notifyPosts) > postsBefore
	}) {
		t.Fatal("expected a failure notification for the failed publish")
	}
}
