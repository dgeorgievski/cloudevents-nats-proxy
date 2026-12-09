package main

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"
)

// TestGracefulShutdownStopsServerAndDrains drives gracefulShutdown against a real
// httptest server (no real signal is sent) and a fake drain. It verifies that a
// signal stops the server from accepting new requests, the drain callback runs,
// and the helper returns nil so the caller can exit 0.
func TestGracefulShutdownStopsServerAndDrains(t *testing.T) {
	var drained bool
	drain := func(context.Context) error {
		drained = true
		return nil
	}

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer ts.Close()

	sigCh := make(chan os.Signal, 1)
	sigCh <- syscall.SIGTERM

	if err := gracefulShutdown(sigCh, ts.Config, 5*time.Second, drain); err != nil {
		t.Fatalf("gracefulShutdown returned error: %v", err)
	}

	if !drained {
		t.Error("expected drain callback to be invoked")
	}

	// After Shutdown the listener is closed, so a new request must fail.
	if _, err := http.Get(ts.URL); err == nil {
		t.Error("expected request to the stopped server to fail")
	}
}

// TestGracefulShutdownDrainErrorStillExitsZero verifies the helper logs a drain
// error but still returns nil, matching the "exit 0 within timeout" guarantee.
func TestGracefulShutdownDrainErrorStillExitsZero(t *testing.T) {
	drainErr := errors.New("worker drain failed")
	drain := func(context.Context) error { return drainErr }

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer ts.Close()

	sigCh := make(chan os.Signal, 1)
	sigCh <- syscall.SIGINT

	if err := gracefulShutdown(sigCh, ts.Config, 5*time.Second, drain); err != nil {
		t.Fatalf("gracefulShutdown must return nil even when drain fails, got: %v", err)
	}
}

// TestIndexWelcomeMessage pins the CNE framing of the index handler: the
// welcome message must name CloudEvents and must not carry the legacy
// TektonEvents reference removed by issue #39.
func TestIndexWelcomeMessage(t *testing.T) {
	r := newRouter()
	ts := httptest.NewServer(r)
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/")
	if err != nil {
		t.Fatalf("GET /: %v", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read / body: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /: got HTTP %d, want 200", resp.StatusCode)
	}
	if strings.Contains(strings.ToLower(string(body)), "tekton") {
		t.Errorf("welcome message must not reference TektonEvents: %s", body)
	}
	if !strings.Contains(string(body), "CloudEvents") {
		t.Errorf("welcome message should name CloudEvents: %s", body)
	}
}
