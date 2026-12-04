package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/dgeorgievski/cloudevents-nats-proxy/pkg/config"
)

// TestMetricsEndpointEnabled verifies that, with metrics enabled (the default),
// GET /metrics returns HTTP 200 with a text/plain Prometheus exposition that
// contains the Go runtime signal and the application gauge.
func TestMetricsEndpointEnabled(t *testing.T) {
	saved := config.Conf.Metrics.Enabled
	config.Conf.Metrics.Enabled = true
	t.Cleanup(func() { config.Conf.Metrics.Enabled = saved })

	r := newRouter()
	ts := httptest.NewServer(r)
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /metrics: got HTTP %d, want 200", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/plain") {
		t.Errorf("GET /metrics: Content-Type %q, want text/plain", ct)
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read /metrics body: %v", err)
	}
	exp := string(body)
	if !strings.Contains(exp, "go_goroutines") {
		t.Error("exposition does not contain go_goroutines")
	}
	if !strings.Contains(exp, "cloudevents_nats_proxy_events_in_flight") {
		t.Error("exposition does not contain cloudevents_nats_proxy_events_in_flight")
	}
}

// TestMetricsEndpointDisabled verifies that with metrics.enabled=false the
// /metrics route is absent (404) while startup and the existing routes keep
// working.
func TestMetricsEndpointDisabled(t *testing.T) {
	saved := config.Conf.Metrics.Enabled
	config.Conf.Metrics.Enabled = false
	t.Cleanup(func() { config.Conf.Metrics.Enabled = saved })

	r := newRouter()
	ts := httptest.NewServer(r)
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("GET /metrics with metrics disabled: got HTTP %d, want 404", resp.StatusCode)
	}

	for _, path := range []string{"/healthz", "/version", "/"} {
		hresp, err := http.Get(ts.URL + path)
		if err != nil {
			t.Errorf("GET %s: %v", path, err)
			continue
		}
		_, _ = io.Copy(io.Discard, hresp.Body)
		hresp.Body.Close()
		if hresp.StatusCode != http.StatusOK {
			t.Errorf("GET %s with metrics disabled: got HTTP %d, want 200", path, hresp.StatusCode)
		}
	}
}
