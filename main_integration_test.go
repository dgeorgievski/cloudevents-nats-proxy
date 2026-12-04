package main

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	apiv1 "github.com/dgeorgievski/cloudevents-nats-proxy/pkg/api/v1"
	"github.com/dgeorgievski/cloudevents-nats-proxy/pkg/config"
	tknats "github.com/dgeorgievski/cloudevents-nats-proxy/pkg/nats"
	"github.com/gin-contrib/logger"
	"github.com/gin-gonic/gin"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats-server/v2/test"
	nats "github.com/nats-io/nats.go"
	"github.com/rs/zerolog"
)

// TestHTTPToNATSIntegration drives the real production wiring — the gin engine
// with the same routes as main() — against an embedded NATS server, and asserts:
//   - a spec-valid CloudEvent POST returns HTTP 200 and lands in the EVENTS stream, and
//   - spec-invalid / invalid-JSON POSTs are rejected with 4xx without publishing.
//
// No live cluster, no Docker daemon: the JetStream server is embedded via
// nats-server/v2/test on a random port with a temp store dir.
func TestHTTPToNATSIntegration(t *testing.T) {
	opts := &server.Options{
		Host:      "127.0.0.1",
		Port:      -1,
		NoLog:     true,
		NoSigs:    true,
		JetStream: true,
		StoreDir:  t.TempDir(),
		// Pin a fixed JetStream memory/disk budget — required under -race on
		// darwin (see pkg/nats/setup_test.go for the rationale).
		JetStreamMaxMemory: 1024 * 1024 * 1024,
		JetStreamMaxStore:  1024 * 1024 * 1024,
	}
	srv := test.RunServer(opts)
	t.Cleanup(srv.Shutdown)

	addr, ok := srv.Addr().(*net.TCPAddr)
	if !ok {
		t.Fatalf("unexpected server address type %T", srv.Addr())
	}

	// Snapshot and restore every config field this test mutates. Notify
	// settings are deliberately left alone (they are pinned once in init and
	// must stay stable for lingering notify goroutines).
	savedUrl := config.Conf.Nats.Url
	savedPort := config.Conf.Nats.Port
	savedClientName := config.Conf.Nats.ClientDefaultName
	savedDump := config.Conf.Nats.DumpEvents
	savedStreams := config.Conf.Nats.StreamsConfig
	savedConsumers := config.Conf.Nats.ConsumersConfig
	savedFilters := config.Conf.Routing.Filters
	t.Cleanup(func() {
		config.Conf.Nats.Url = savedUrl
		config.Conf.Nats.Port = savedPort
		config.Conf.Nats.ClientDefaultName = savedClientName
		config.Conf.Nats.DumpEvents = savedDump
		config.Conf.Nats.StreamsConfig = savedStreams
		config.Conf.Nats.ConsumersConfig = savedConsumers
		config.Conf.Routing.Filters = savedFilters
	})

	config.Conf.Nats.Url = "127.0.0.1"
	config.Conf.Nats.Port = addr.Port
	config.Conf.Nats.ClientDefaultName = "integration-test-client"
	config.Conf.Nats.DumpEvents = nil
	config.Conf.Nats.StreamsConfig = []config.StreamConfig{
		{
			Name:     "EVENTS",
			Subjects: []string{"com.example.test"},
			Storage:  "memory",
			Rplicas:  1,
		},
	}
	config.Conf.Nats.ConsumersConfig = nil
	config.Conf.Routing.Filters = []config.FilterRule{
		{Name: "integration-test", Target: "CE_TYPE", Cel: "type = 'com.example.test'"},
	}

	// Exercise the real boot path: connect → wire → create the stream.
	if err := tknats.Setup(context.Background(), tknats.SetupOptions{FailFast: true}); err != nil {
		t.Fatalf("nats.Setup failed: %v", err)
	}

	// Replicate main()'s route registration exactly (main itself is not
	// callable: it installs signal handlers, starts a real listener and exits).
	r := gin.New()
	r.Use(logger.SetLogger(
		logger.WithLogger(func(_c *gin.Context, _l zerolog.Logger) zerolog.Logger {
			return log
		}),
		logger.WithSkipPath([]string{"/healthz"})))
	r.SetTrustedProxies(nil)

	r.GET("/", index)
	r.POST("/", index)
	r.GET("/healthz", healthz)
	r.GET("/version", appVersion)

	v1Group := r.Group("/api/v1")
	v1Group.POST("/event", apiv1.EventsHandler())

	ts := httptest.NewServer(r)
	defer ts.Close()
	defer func() { tknats.Shutdown(context.Background()) }()

	// Probe connection for stream assertions, independent of the proxied client.
	probe, err := nats.Connect(srv.ClientURL(), nats.Name("integration-test-probe"), nats.Timeout(5*time.Second))
	if err != nil {
		t.Fatalf("probe connect: %v", err)
	}
	defer probe.Close()
	pjs, err := probe.JetStream()
	if err != nil {
		t.Fatalf("probe jetstream context: %v", err)
	}

	streamMsgs := func() uint64 {
		t.Helper()
		info, err := pjs.StreamInfo("EVENTS")
		if err != nil {
			t.Fatalf("StreamInfo(EVENTS): %v", err)
		}
		return info.State.Msgs
	}

	postEvent := func(body string) *http.Response {
		t.Helper()
		resp, err := http.Post(ts.URL+"/api/v1/event", "application/cloudevents+json", strings.NewReader(body))
		if err != nil {
			t.Fatalf("POST /api/v1/event: %v", err)
		}
		defer resp.Body.Close()
		_, _ = io.Copy(io.Discard, resp.Body)
		return resp
	}

	// --- Valid case -----------------------------------------------------------
	validBody := `{"specversion":"1.0","id":"integration-test-event-1","source":"/test/integration","type":"com.example.test","data":{"foo":"bar"}}`
	resp := postEvent(validBody)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("valid event: got HTTP %d, want 200", resp.StatusCode)
	}

	// Bounded poll: the publish is acked synchronously before the SDK writes
	// the response, but poll rather than assert synchronously.
	deadline := time.Now().Add(5 * time.Second)
	var base uint64
	for {
		msgs := streamMsgs()
		if msgs >= 1 {
			base = msgs
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("EVENTS stream did not reach Messages >= 1 within 5s (Messages = %d)", msgs)
		}
		time.Sleep(100 * time.Millisecond)
	}

	// Stronger check: fetch the message and verify subject + payload.
	sub, err := pjs.PullSubscribe("com.example.test", "")
	if err != nil {
		t.Fatalf("PullSubscribe: %v", err)
	}
	fetched, err := sub.Fetch(1, nats.MaxWait(5*time.Second))
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if len(fetched) != 1 {
		t.Fatalf("expected 1 fetched message, got %d", len(fetched))
	}
	if fetched[0].Subject != "com.example.test" {
		t.Errorf("fetched message subject = %q, want %q", fetched[0].Subject, "com.example.test")
	}
	if !strings.Contains(string(fetched[0].Data), "integration-test-event-1") {
		t.Errorf("fetched payload missing event id, got: %s", fetched[0].Data)
	}

	// --- Malformed cases --------------------------------------------------------
	malformed := []struct {
		name string
		body string
	}{
		{"spec-invalid (missing specversion)", `{"id":"integration-test-event-2","source":"/test/integration","type":"com.example.test","data":{"foo":"bar"}}`},
		{"invalid JSON", `{not valid json`},
	}
	for _, m := range malformed {
		resp := postEvent(m.body)
		if resp.StatusCode < 400 || resp.StatusCode >= 500 {
			t.Errorf("%s: got HTTP %d, want 4xx", m.name, resp.StatusCode)
		}

		if msgs := streamMsgs(); msgs != base {
			t.Errorf("%s: stream Messages changed from %d to %d", m.name, base, msgs)
		}

		hresp, err := http.Get(ts.URL + "/healthz")
		if err != nil {
			t.Errorf("%s: GET /healthz: %v", m.name, err)
			continue
		}
		_, _ = io.Copy(io.Discard, hresp.Body)
		hresp.Body.Close()
		if hresp.StatusCode != http.StatusOK {
			t.Errorf("%s: /healthz after rejection: got HTTP %d, want 200", m.name, hresp.StatusCode)
		}
	}
}
