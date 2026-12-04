package metrics

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
)

// TestCollectorsRegistered verifies Register installs a non-empty collector
// set into the default registry, including the Go runtime signal and the
// application gauge. Note: the process collector reports nothing on platforms
// without a Linux-style /proc (e.g. darwin), so it is not asserted here.
func TestCollectorsRegistered(t *testing.T) {
	Register()

	mfs, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	if len(mfs) == 0 {
		t.Fatal("expected non-empty collector set")
	}

	names := make(map[string]bool, len(mfs))
	for _, mf := range mfs {
		names[mf.GetName()] = true
	}

	if !names["go_goroutines"] {
		t.Error("missing go_goroutines (Go runtime collector)")
	}
	if !names["cloudevents_nats_proxy_events_in_flight"] {
		t.Error("missing cloudevents_nats_proxy_events_in_flight (application gauge)")
	}
}

// gaugeValue reads the application gauge back through the same gather path the
// /metrics handler uses, so the test verifies what a scraper would see.
func gaugeValue(t *testing.T) float64 {
	t.Helper()
	mfs, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, mf := range mfs {
		if mf.GetName() != "cloudevents_nats_proxy_events_in_flight" {
			continue
		}
		for _, m := range mf.GetMetric() {
			return m.GetGauge().GetValue()
		}
	}
	t.Fatal("cloudevents_nats_proxy_events_in_flight not found in gathered metrics")
	return 0
}

// TestAppGaugeSettable verifies the application gauge is driven through the
// exported helpers (IncInFlight/DecInFlight), pairing with the wrapping in
// main.go's event route.
func TestAppGaugeSettable(t *testing.T) {
	Register()

	before := gaugeValue(t)

	IncInFlight()
	if got := gaugeValue(t); got != before+1 {
		t.Errorf("after IncInFlight: got %v, want %v", got, before+1)
	}

	DecInFlight()
	if got := gaugeValue(t); got != before {
		t.Errorf("after DecInFlight: got %v, want %v", got, before)
	}
}
