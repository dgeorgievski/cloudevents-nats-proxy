package nats

import (
	"context"
	"testing"
	"time"

	"github.com/dgeorgievski/cloudevents-nats-proxy/pkg/config"
)

// The Shutdown tests live in their own file so they run after the publish-path
// and notification-asserting tests: Shutdown drains the shared notify pool and
// spawns a bounded Wait goroutine, both of which would silently break tests
// that run later. Test bodies are unchanged from nats_test.go.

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
	// quickly with the "NATS not connected" guard; the goroutine calls inFlight.Done().
	ReceiveEvent(newEvent("healthcat.tekton.x", "src"), "events.healthcat.x.1")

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
