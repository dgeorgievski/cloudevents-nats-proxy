package nats

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	cesqlparser "github.com/cloudevents/sdk-go/sql/v2/parser"
	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/dgeorgievski/cloudevents-nats-proxy/pkg/config"
)

// newEvent builds a minimal CloudEvent for routing-evaluation tests.
func newEvent(eventType, source string) cloudevents.Event {
	// NewEvent initializes the event's data map, which the zero value lacks and
	// which SetType/SetSource require.
	e := cloudevents.NewEvent()
	e.SetType(eventType)
	e.SetSource(source)
	e.SetID("test-id")
	return e
}

// TestDumpEventEnabledNoStdoutDump verifies the production DumpEvents path still
// works after the stdout fmt.Printf debug dump was removed and DumpEvent was
// rewritten to structured logging. It must return nil and not panic.
func TestDumpEventEnabledNoStdoutDump(t *testing.T) {
	// ceSql is package-level and empty after init(); the loop must be a no-op.
	config.Conf.Nats.DumpEvents = &config.DumpEvents{PrintReqFields: true}

	if err := DumpEvent(newEvent("healthcat.tekton.x", "src")); err != nil {
		t.Fatalf("DumpEvent returned error: %v", err)
	}
}

// TestProcessEventDumpEnabledReturnsNil verifies that when DumpEvents is enabled
// the production path short-circuits after DumpEvent and returns nil, exactly as
// before the dead-code removal.
func TestProcessEventDumpEnabledReturnsNil(t *testing.T) {
	config.Conf.Nats.DumpEvents = &config.DumpEvents{PrintReqFields: true}
	// ProcessEvent defers inFlight.Done(); the Add(1) below mirrors what
	// ReceiveEvent does before spawning it.
	inFlight.Add(1)

	if err := ProcessEvent(newEvent("healthcat.tekton.x", "src")); err != nil {
		t.Fatalf("ProcessEvent with DumpEvents enabled should return nil, got: %v", err)
	}
}

// TestProcessEventNoNatsReturnsError verifies the production-path guard: with
// DumpEvents disabled and no NATS connection (init() cannot connect in tests),
// ProcessEvent returns the "NATS not connected" error instead of panicking.
func TestProcessEventNoNatsReturnsError(t *testing.T) {
	config.Conf.Nats.DumpEvents = nil
	// ProcessEvent defers inFlight.Done(); the Add(1) below mirrors what
	// ReceiveEvent does before spawning it.
	inFlight.Add(1)

	err := ProcessEvent(newEvent("healthcat.tekton.x", "src"))
	if err == nil {
		t.Fatal("expected 'NATS not connected' error when DumpEvents disabled and not connected")
	}
	if !strings.Contains(err.Error(), "NATS not connected") {
		t.Fatalf("unexpected error: %v", err)
	}
}

// TestCELRoutingEvaluation verifies the parsed CEL filter evaluation used by both
// ProcessEvent and DumpEvent. It mirrors how init() populates ceSql.
func TestCELRoutingEvaluation(t *testing.T) {
	filters := []config.FilterRule{
		{Name: "tekton", Target: "CE_TYPE", Cel: "type = 'healthcat.tekton'"},
		{Name: "not-tekton", Target: "CE_TYPE", Cel: "type = 'other.type'"},
	}

	parsed := make([]ceSqlParsed, 0, len(filters))
	for _, f := range filters {
		expr, err := cesqlparser.Parse(f.Cel)
		if err != nil {
			t.Fatalf("filter %q CEL %q failed to parse: %v", f.Name, f.Cel, err)
		}
		parsed = append(parsed, ceSqlParsed{name: f.Name, target: f.Target, exp: expr})
	}

	// Matching event: exactly one rule evaluates true.
	matching := newEvent("healthcat.tekton", "src")
	if got := evalCount(parsed, matching); got != 1 {
		t.Fatalf("expected 1 matching rule for matching event, got %d", got)
	}

	// Non-matching event: no rules evaluate true.
	other := newEvent("some.other.type", "src")
	if got := evalCount(parsed, other); got != 0 {
		t.Fatalf("expected 0 matching rules for non-matching event, got %d", got)
	}
}

// evalCount returns how many parsed rules evaluate to true for the given event.
// Evaluate returns interface{} (int32, bool or string); the routing filters used
// here return bool, so a direct comparison counts matches without a type assert.
func evalCount(parsed []ceSqlParsed, e cloudevents.Event) int {
	n := 0
	for _, ce := range parsed {
		res, err := ce.exp.Evaluate(e)
		if err != nil {
			continue
		}
		if res == true {
			n++
		}
	}
	return n
}

// AC4: a drop (NATS not connected) is not silent — ProcessEvent returns the
// error and surfaces a failure notification.
func TestProcessEventDropsSurfaceFailure(t *testing.T) {
	resetNatsState(t)

	// Not connected: the guard must reject the event.
	// ProcessEvent defers inFlight.Done(); the Add(1) below mirrors what
	// ReceiveEvent does before spawning it.
	inFlight.Add(1)

	if err := ProcessEvent(newEvent("healthcat.tekton", "src")); err == nil {
		t.Fatal("expected ProcessEvent to return an error when NATS is not connected (no silent drop)")
	}

	// The drop must surface a failure notification on the shared sink (no silent
	// drop). Assert on notifyPosts, which is pinned once in init() and never
	// rewritten, so this path stays race-free under -race.
	postsBefore := atomic.LoadInt32(&notifyPosts)
	if !waitFor(t, 3*time.Second, func() bool {
		return atomic.LoadInt32(&notifyPosts) > postsBefore
	}) {
		t.Fatal("expected a failure notification for the dropped event")
	}
}

// TestShutdownNoConnectionReturnsNil verifies Shutdown handles a nil NATS
// connection (the case in tests where init() cannot connect) by returning nil.
func TestShutdownNoConnectionReturnsNil(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if err := Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown with no connection should return nil, got: %v", err)
	}
}

// TestShutdownDrainsInFlight verifies Shutdown waits for an in-flight
// ProcessEvent goroutine (spawned via ReceiveEvent) to complete before returning.
func TestShutdownDrainsInFlight(t *testing.T) {
	config.Conf.Nats.DumpEvents = nil

	// ReceiveEvent increments inFlight and spawns ProcessEvent, which returns
	// quickly with the "NATS not connected" guard and calls inFlight.Done().
	ReceiveEvent(newEvent("healthcat.tekton.x", "src"))

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if err := Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown should drain the in-flight goroutine and return nil, got: %v", err)
	}
}

// TestShutdownTimesOutOnHungInFlight verifies Shutdown respects the ctx deadline
// when an in-flight goroutine never completes, returning nil rather than blocking.
func TestShutdownTimesOutOnHungInFlight(t *testing.T) {
	inFlight.Add(1)
	defer inFlight.Done() // balance the counter for subsequent tests

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	start := time.Now()
	if err := Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown timeout path should return nil, got: %v", err)
	}
	if elapsed := time.Since(start); elapsed >= 200*time.Millisecond {
		t.Fatalf("Shutdown did not respect the ctx timeout, took %v", elapsed)
	}
}
