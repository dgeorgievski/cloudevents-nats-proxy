package main

import (
	"context"
	"encoding/json"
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
// with the same routes as main() — against an embedded NATS server, and asserts
// the CNE contract end to end:
//   - a spec-valid structured CloudEvent POST returns 200 {"data":{"id","subject"}}
//     and lands on its canonical derived subject (issue #41), captured by the
//     events.> wildcard stream;
//   - binary mode (Ce-* headers) and a no-payload event follow the same
//     contract;
//   - spec-invalid / invalid-JSON POSTs are rejected with 400 malformed_event
//     without publishing;
//   - a type failing the CNE grammar is rejected with 400 invalid_type.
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
	savedRouting := config.Conf.Routing
	t.Cleanup(func() {
		config.Conf.Nats.Url = savedUrl
		config.Conf.Nats.Port = savedPort
		config.Conf.Nats.ClientDefaultName = savedClientName
		config.Conf.Nats.DumpEvents = savedDump
		config.Conf.Nats.StreamsConfig = savedStreams
		config.Conf.Nats.ConsumersConfig = savedConsumers
		config.Conf.Routing = savedRouting
	})

	config.Conf.Nats.Url = "127.0.0.1"
	config.Conf.Nats.Port = addr.Port
	config.Conf.Nats.ClientDefaultName = "integration-test-client"
	config.Conf.Nats.DumpEvents = nil
	// The stream subscribes with the derived-space wildcard: every
	// first-party event's canonical subject (events.<…>.<major>) is captured.
	config.Conf.Nats.StreamsConfig = []config.StreamConfig{
		{
			Name:     "EVENTS",
			Subjects: []string{"events.>"},
			Storage:  "memory",
			Rplicas:  1,
		},
	}
	config.Conf.Nats.ConsumersConfig = nil
	// Routing stub: io.cne first-party types derive their canonical subject.
	config.Conf.Routing = config.Routing{
		FirstParty: config.FirstParty{Namespaces: []string{"io.cne"}},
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

	// postEvent POSTs a body with the given headers and returns the response
	// plus its raw body.
	postEvent := func(body string, headers map[string]string) (*http.Response, string) {
		t.Helper()
		req, err := http.NewRequest(http.MethodPost, ts.URL+"/api/v1/event", strings.NewReader(body))
		if err != nil {
			t.Fatalf("build request: %v", err)
		}
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("POST /api/v1/event: %v", err)
		}
		defer resp.Body.Close()
		raw, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("read response body: %v", err)
		}
		return resp, string(raw)
	}

	// checkSuccess verifies the 200 success contract: data.id (the event id)
	// and data.subject (the canonical resolved subject).
	checkSuccess := func(respBody, wantID, wantSubject string) {
		t.Helper()
		var success struct {
			Data struct {
				ID      string `json:"id"`
				Subject string `json:"subject"`
			} `json:"data"`
		}
		if err := json.Unmarshal([]byte(respBody), &success); err != nil {
			t.Fatalf("success response is not the structured contract: %v (body: %s)", err, respBody)
		}
		if success.Data.ID != wantID {
			t.Errorf("data.id = %q, want %q", success.Data.ID, wantID)
		}
		if success.Data.Subject != wantSubject {
			t.Errorf("data.subject = %q, want %q", success.Data.Subject, wantSubject)
		}
	}

	// fetchOne pulls a single message from subject and verifies the subject
	// (deterministic derived-subject routing) and the event id in the payload.
	fetchOne := func(subject, wantID string) {
		t.Helper()
		sub, err := pjs.PullSubscribe(subject, "")
		if err != nil {
			t.Fatalf("PullSubscribe(%s): %v", subject, err)
		}
		fetched, err := sub.Fetch(1, nats.MaxWait(5*time.Second))
		if err != nil {
			t.Fatalf("Fetch(%s): %v", subject, err)
		}
		if len(fetched) != 1 {
			t.Fatalf("expected 1 fetched message on %s, got %d", subject, len(fetched))
		}
		if fetched[0].Subject != subject {
			t.Errorf("fetched message subject = %q, want %q", fetched[0].Subject, subject)
		}
		if !strings.Contains(string(fetched[0].Data), wantID) {
			t.Errorf("fetched payload missing event id %q, got: %s", wantID, fetched[0].Data)
		}
	}

	// --- Valid case (structured mode, CNE type) --------------------------------
	eventType := "io.cne.integration.event.v1"
	validBody := `{"specversion":"1.0","id":"integration-test-event-1","source":"/test/integration","type":"` + eventType + `","data":{"foo":"bar"}}`
	resp, body := postEvent(validBody, map[string]string{"Content-Type": "application/cloudevents+json"})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("valid event: got HTTP %d, want 200 (body: %s)", resp.StatusCode, body)
	}
	checkSuccess(body, "integration-test-event-1", "events.integration.event.1")

	// --- Valid case (binary mode, Ce-* headers) ----------------------------------
	// The publish contract is mode-independent: the resolved subject, envelope
	// passed through with the payload.
	binType := "io.cne.e2e.binary.v1"
	binBody := `{"sensor":"temp-1","celsius":21.5}`
	binHeaders := map[string]string{
		"Ce-Specversion":     "1.0",
		"Ce-Id":              "integration-test-event-2",
		"Ce-Source":          "/test/integration",
		"Ce-Type":            binType,
		"Ce-Datacontenttype": "application/json",
		"Content-Type":       "application/json",
	}
	resp, body = postEvent(binBody, binHeaders)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("binary event: got HTTP %d, want 200 (body: %s)", resp.StatusCode, body)
	}
	checkSuccess(body, "integration-test-event-2", "events.e2e.binary.1")

	// --- Valid case (structured mode, no payload) ---------------------------------
	npType := "io.cne.e2e.nopayload.v1"
	npBody := `{"specversion":"1.0","id":"integration-test-event-3","source":"/test/integration","type":"` + npType + `"}`
	resp, body = postEvent(npBody, map[string]string{"Content-Type": "application/cloudevents+json"})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("no-payload event: got HTTP %d, want 200 (body: %s)", resp.StatusCode, body)
	}
	checkSuccess(body, "integration-test-event-3", "events.e2e.nopayload.1")

	// Bounded poll: the publishes are acked synchronously before the handler
	// writes the responses, but poll rather than assert synchronously.
	deadline := time.Now().Add(5 * time.Second)
	var base uint64
	for {
		msgs := streamMsgs()
		if msgs >= 3 {
			base = msgs
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("EVENTS stream did not reach Messages >= 3 within 5s (Messages = %d)", msgs)
		}
		time.Sleep(100 * time.Millisecond)
	}

	// Stronger check: fetch each event from its derived subject and verify the
	// captured message — all three were captured through the events.> wildcard.
	fetchOne("events.integration.event.1", "integration-test-event-1")
	fetchOne("events.e2e.binary.1", "integration-test-event-2")
	fetchOne("events.e2e.nopayload.1", "integration-test-event-3")

	// --- Malformed cases --------------------------------------------------------
	malformed := []struct {
		name     string
		body     string
		wantCode string
	}{
		{"spec-invalid (missing specversion)", `{"id":"integration-test-event-4","source":"/test/integration","type":"` + eventType + `","data":{"foo":"bar"}}`, "malformed_event"},
		{"invalid JSON", `{not valid json`, "malformed_event"},
		{"invalid type", `{"specversion":"1.0","id":"integration-test-event-5","source":"/test/integration","type":"bad"}`, "invalid_type"},
	}
	for _, m := range malformed {
		resp, body := postEvent(m.body, map[string]string{"Content-Type": "application/cloudevents+json"})
		if resp.StatusCode != http.StatusBadRequest {
			t.Errorf("%s: got HTTP %d, want 400 (body: %s)", m.name, resp.StatusCode, body)
			continue
		}

		var errBody struct {
			Error struct {
				Code string `json:"code"`
			} `json:"error"`
		}
		if err := json.Unmarshal([]byte(body), &errBody); err != nil {
			t.Errorf("%s: error response is not the structured contract: %v (body: %s)", m.name, err, body)
		} else if errBody.Error.Code != m.wantCode {
			t.Errorf("%s: error code = %q, want %q", m.name, errBody.Error.Code, m.wantCode)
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
