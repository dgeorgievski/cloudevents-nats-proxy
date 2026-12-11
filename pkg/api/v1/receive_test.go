package v1

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/dgeorgievski/cloudevents-nats-proxy/pkg/config"
	tknats "github.com/dgeorgievski/cloudevents-nats-proxy/pkg/nats"
	"github.com/gin-gonic/gin"
	"github.com/rs/zerolog"
)

// newTestEngine wires the handler under test onto a fresh gin engine with a
// trivial health route, and swaps the package logger for one that writes to a
// buffer so the test can assert on what was logged.
func newTestEngine() (*gin.Engine, *bytes.Buffer) {
	gin.SetMode(gin.TestMode)

	var logBuf bytes.Buffer
	log = zerolog.New(&logBuf).With().Timestamp().Logger()

	r := gin.New()
	r.POST("/event", EventsHandler())
	r.GET("/healthz", func(c *gin.Context) { c.String(http.StatusOK, "OK") })

	return r, &logBuf
}

// captureEvents swaps the processEvent seam for a recording stub that
// succeeds, and returns the recorder of events handed to the publish path.
// Tests exercise the handler without a live NATS connection.
func captureEvents(t *testing.T) *[]cloudevents.Event {
	t.Helper()

	old := processEvent
	got := new([]cloudevents.Event)
	processEvent = func(e cloudevents.Event) error {
		*got = append(*got, e)
		return nil
	}
	t.Cleanup(func() { processEvent = old })

	return got
}

// failProcessEvent swaps the processEvent seam for a stub that fails with err.
func failProcessEvent(t *testing.T, err error) {
	t.Helper()

	old := processEvent
	processEvent = func(cloudevents.Event) error { return err }
	t.Cleanup(func() { processEvent = old })
}

// disableAuthorization snapshots config.Conf.Authorization.Enabled and turns
// producer identity enforcement off. The authorization.enabled pflag defaults
// to true, so every test binary loads it enabled; the pre-authz contract
// tests here exercise the routing/publish path, not the identity gates (the
// gates themselves are covered by receive_authz_test.go).
func disableAuthorization(t *testing.T) {
	t.Helper()

	saved := config.Conf.Authorization.Enabled
	config.Conf.Authorization.Enabled = false
	t.Cleanup(func() { config.Conf.Authorization.Enabled = saved })
}

// errorResponse is the decoded structured error contract
// {"error":{"code":"<code>","message":"<message>"}}.
type errorResponse struct {
	Error struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

// assertError verifies the response carries the given status and the structured
// error contract with the given code and a non-empty message.
func assertError(t *testing.T, w *httptest.ResponseRecorder, status int, code string) {
	t.Helper()

	if w.Code != status {
		t.Fatalf("got status %d, want %d (body: %s)", w.Code, status, w.Body.String())
	}

	var body errorResponse
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatalf("response is not the structured error contract: %v (body: %s)", err, w.Body.String())
	}
	if body.Error.Code != code {
		t.Errorf("error code = %q, want %q", body.Error.Code, code)
	}
	if body.Error.Message == "" {
		t.Error("error message must be non-empty")
	}
}

// assertSuccess verifies the 200 success contract:
// {"data":{"id":"<event-id>","subject":"<event-type>"}}.
func assertSuccess(t *testing.T, w *httptest.ResponseRecorder, wantID, wantSubject string) {
	t.Helper()

	if w.Code != http.StatusOK {
		t.Fatalf("got status %d, want 200 (body: %s)", w.Code, w.Body.String())
	}

	var resp struct {
		Data struct {
			ID      string `json:"id"`
			Subject string `json:"subject"`
		} `json:"data"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("response is not the success contract: %v (body: %s)", err, w.Body.String())
	}
	if resp.Data.ID != wantID {
		t.Errorf("data.id = %q, want %q", resp.Data.ID, wantID)
	}
	if resp.Data.Subject != wantSubject {
		t.Errorf("data.subject = %q, want %q (subject must equal the event type)", resp.Data.Subject, wantSubject)
	}
}

// postEvent sends a request through the engine and returns the recorder.
func postEvent(r *gin.Engine, body []byte, headers map[string]string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/event", bytes.NewReader(body))
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	r.ServeHTTP(w, req)
	return w
}

// validStructuredEvent is a spec-conformant structured-mode CloudEvent body.
const validStructuredEvent = `{"specversion":"1.0","id":"550e8400-e29b-41d4-a716-446655440000","source":"https://ci.example.internal/pipeline/run-42","type":"io.cne.k8s.deployment-state.v1","data":{"deployment":"api-server"}}`

// --- Type validation (spec §4.3) -------------------------------------------------

// TestTypeValidation_Valid pins the accepted side of the CNE type grammar:
// at least four dot-separated tokens, last token v<positive-major>.
func TestTypeValidation_Valid(t *testing.T) {
	disableAuthorization(t)

	for _, tc := range []string{
		"io.cne.k8s.deployment-state.v1",
		"io.cne.testing.result.v1",
		"io.cne.notify.created.v1",
		"com.vendor.sensor.reading.v1",
		"com.acme.a.b.c.v2",
		"io.cne.k8s.deployment-state.v10",
		"a.b.c.d.v1",
	} {
		if err := validateType(tc); err != nil {
			t.Errorf("validateType(%q) = %v, want nil", tc, err)
		}
	}
}

// TestTypeValidation_Invalid pins the rejected side: too few tokens, zero
// major, non-numeric or uppercase version tokens, empty type.
func TestTypeValidation_Invalid(t *testing.T) {
	disableAuthorization(t)

	for _, tc := range []string{
		"foo",                  // single token
		"io.cne.v1",            // too few tokens
		"io.cne.k8s.event",     // no version token
		"io.cne.k8s.event.v0",  // zero major
		"io.cne.k8s.event.v01", // leading zero major
		"io.cne.k8s.event.X1",  // non-numeric
		"io.cne.k8s.event.V1",  // uppercase version token
		"",                     // empty
	} {
		if err := validateType(tc); err == nil {
			t.Errorf("validateType(%q) = nil, want error", tc)
		}
	}
}

// TestEventsHandler_InvalidType verifies an invalid type is rejected at the
// HTTP layer with 400 invalid_type and never reaches the publish path.
func TestEventsHandler_InvalidType(t *testing.T) {
	disableAuthorization(t)

	r, _ := newTestEngine()
	got := captureEvents(t)

	body := `{"specversion":"1.0","id":"abc-123","source":"/test","type":"bad","data":{"foo":"bar"}}`
	w := postEvent(r, []byte(body), map[string]string{"Content-Type": "application/cloudevents+json"})

	assertError(t, w, http.StatusBadRequest, codeInvalidType)
	if len(*got) != 0 {
		t.Errorf("invalid type must not reach the publish path, got %d events", len(*got))
	}
}

// --- Happy paths (spec §7 worked examples) ----------------------------------------

// TestStructuredMode_JSON is worked example 7.1: structured mode with a JSON
// payload -> 200 with the correct data.id and data.subject, and the full
// envelope carried through to the publish path.
func TestStructuredMode_JSON(t *testing.T) {
	disableAuthorization(t)

	r, _ := newTestEngine()
	got := captureEvents(t)

	body := `{"specversion":"1.0","id":"550e8400-e29b-41d4-a716-446655440000","source":"https://ci.example.internal/pipeline/run-42","type":"io.cne.k8s.deployment-state.v1","subject":"prod/api-server","time":"2026-12-09T14:30:00Z","datacontenttype":"application/json","data":{"deployment":"api-server","namespace":"production","status":"available"}}`

	w := postEvent(r, []byte(body), map[string]string{"Content-Type": "application/cloudevents+json"})

	assertSuccess(t, w, "550e8400-e29b-41d4-a716-446655440000", "io.cne.k8s.deployment-state.v1")

	if len(*got) != 1 {
		t.Fatalf("expected 1 event handed to the publish path, got %d", len(*got))
	}
	e := (*got)[0]
	if e.Type() != "io.cne.k8s.deployment-state.v1" || e.ID() != "550e8400-e29b-41d4-a716-446655440000" {
		t.Errorf("published event mismatch: type=%q id=%q", e.Type(), e.ID())
	}
	if e.Subject() != "prod/api-server" {
		t.Errorf("optional subject attribute not passed through: %q", e.Subject())
	}
	if !strings.Contains(string(e.DataEncoded), "api-server") {
		t.Errorf("payload not carried through to the publish path: %s", e.DataEncoded)
	}
}

// TestBinaryMode_JSON is worked example 7.2: binary mode (Ce-* headers) with
// a JSON payload -> 200, attributes and payload passed through.
func TestBinaryMode_JSON(t *testing.T) {
	disableAuthorization(t)

	r, _ := newTestEngine()
	got := captureEvents(t)

	body := `{"suite":"auth-tests","total":42,"passed":40,"failed":2,"duration_seconds":12.5}`
	headers := map[string]string{
		"Ce-Specversion":     "1.0",
		"Ce-Id":              "67c9dd29-6d7e-45a0-982f-3b2e6f6a7b8c",
		"Ce-Source":          "https://ci.example.internal/pipeline/run-43",
		"Ce-Type":            "io.cne.testing.result.v1",
		"Ce-Subject":         "suite/auth-tests",
		"Ce-Datacontenttype": "application/json",
		"Content-Type":       "application/json",
	}

	w := postEvent(r, []byte(body), headers)

	assertSuccess(t, w, "67c9dd29-6d7e-45a0-982f-3b2e6f6a7b8c", "io.cne.testing.result.v1")

	if len(*got) != 1 {
		t.Fatalf("expected 1 event handed to the publish path, got %d", len(*got))
	}
	e := (*got)[0]
	if e.Source() != "https://ci.example.internal/pipeline/run-43" {
		t.Errorf("source = %q, want the Ce-Source value", e.Source())
	}
	if e.Subject() != "suite/auth-tests" {
		t.Errorf("subject = %q, want suite/auth-tests", e.Subject())
	}
	if e.DataContentType() != "application/json" {
		t.Errorf("datacontenttype = %q, want application/json", e.DataContentType())
	}
	if !strings.Contains(string(e.DataEncoded), "auth-tests") {
		t.Errorf("payload not carried through to the publish path: %s", e.DataEncoded)
	}
}

// TestBinaryMode_ContentTypeCarriesDataContentType pins the classic HTTP
// binary binding: without Ce-Datacontenttype, the Content-Type header itself
// is the datacontenttype carrier.
func TestBinaryMode_ContentTypeCarriesDataContentType(t *testing.T) {
	disableAuthorization(t)

	r, _ := newTestEngine()
	got := captureEvents(t)

	body := `{"hello":"world"}`
	headers := map[string]string{
		"Ce-Specversion": "1.0",
		"Ce-Id":          "54eafca4-0e2d-4c51-8478-caf4a4ea691f",
		"Ce-Source":      "/demo/quickstart",
		"Ce-Type":        "io.cne.demo.event.v1",
		"Content-Type":   "application/json",
	}

	w := postEvent(r, []byte(body), headers)

	assertSuccess(t, w, "54eafca4-0e2d-4c51-8478-caf4a4ea691f", "io.cne.demo.event.v1")

	if len(*got) != 1 {
		t.Fatalf("expected 1 event handed to the publish path, got %d", len(*got))
	}
	e := (*got)[0]
	if e.DataContentType() != "application/json" {
		t.Errorf("datacontenttype = %q, want application/json from Content-Type", e.DataContentType())
	}
	if !strings.Contains(string(e.DataEncoded), "world") {
		t.Errorf("payload not carried through to the publish path: %s", e.DataEncoded)
	}
}

// TestBinaryMode_Binary is worked example 7.4: binary mode with an
// application/octet-stream payload -> 200, raw bytes passed through unchanged.
func TestBinaryMode_Binary(t *testing.T) {
	disableAuthorization(t)

	r, _ := newTestEngine()
	got := captureEvents(t)

	payload := []byte{0x00, 0x01, 0x02, 0xff, 0xfe} // protobuf-ish sensor reading
	headers := map[string]string{
		"Ce-Specversion":     "1.0",
		"Ce-Id":              "f0e1d2c3-b4a5-6789-0abc-def123456789",
		"Ce-Source":          "/vendor/sensor-gateway/eu-west",
		"Ce-Type":            "com.vendor.sensor.reading.v1",
		"Ce-Datacontenttype": "application/octet-stream",
		"Content-Type":       "application/octet-stream",
	}

	w := postEvent(r, payload, headers)

	assertSuccess(t, w, "f0e1d2c3-b4a5-6789-0abc-def123456789", "com.vendor.sensor.reading.v1")

	if len(*got) != 1 {
		t.Fatalf("expected 1 event handed to the publish path, got %d", len(*got))
	}
	e := (*got)[0]
	if !bytes.Equal(e.DataEncoded, payload) {
		t.Errorf("binary payload altered: got %x, want %x", e.DataEncoded, payload)
	}
	if e.DataContentType() != "application/octet-stream" {
		t.Errorf("datacontenttype = %q, want application/octet-stream", e.DataContentType())
	}
}

// TestNoPayload is worked example 7.3: a structured event without a data
// field is a valid no-payload event -> 200.
func TestNoPayload(t *testing.T) {
	disableAuthorization(t)

	r, _ := newTestEngine()
	got := captureEvents(t)

	body := `{"specversion":"1.0","id":"a1b2c3d4-e5f6-7890-abcd-ef1234567890","source":"https://notify.example.internal/service","type":"io.cne.notify.created.v1","time":"2026-12-09T15:00:00Z"}`

	w := postEvent(r, []byte(body), map[string]string{"Content-Type": "application/cloudevents+json"})

	assertSuccess(t, w, "a1b2c3d4-e5f6-7890-abcd-ef1234567890", "io.cne.notify.created.v1")

	if len(*got) != 1 {
		t.Fatalf("expected 1 event handed to the publish path, got %d", len(*got))
	}
	if len((*got)[0].DataEncoded) != 0 {
		t.Errorf("no-payload event must carry no data, got %s", (*got)[0].DataEncoded)
	}
}

// --- Malformed requests (spec §5.4) ------------------------------------------------

// TestMalformedEvent pins every malformed-input shape: missing required
// attributes, unparsable bodies, unknown encodings and non-1.0 specversions
// all answer 400 malformed_event, never reach the publish path, and leave the
// server healthy.
func TestMalformedEvent(t *testing.T) {
	disableAuthorization(t)

	const goodAttrs = `"id":"x","source":"/s","type":"io.cne.a.b.c.v1"`

	cases := []struct {
		name        string
		body        string
		contentType string
		headers     map[string]string
	}{
		{"missing specversion", `{"id":"x","source":"/s","type":"io.cne.a.b.c.v1"}`, "application/cloudevents+json", nil},
		{"missing type", `{"specversion":"1.0","id":"x","source":"/s"}`, "application/cloudevents+json", nil},
		{"missing source", `{"specversion":"1.0","id":"x","type":"io.cne.a.b.c.v1"}`, "application/cloudevents+json", nil},
		{"missing id", `{"specversion":"1.0","source":"/s","type":"io.cne.a.b.c.v1"}`, "application/cloudevents+json", nil},
		{"invalid JSON", `{not valid json`, "application/cloudevents+json", nil},
		{"empty body", "", "application/cloudevents+json", nil},
		{"no content type and no Ce headers", `{`, "", nil},
		{"wrong content type", `{"specversion":"1.0","` + goodAttrs + `}`, "application/json", nil},
		{"specversion 0.3", `{"specversion":"0.3","` + goodAttrs + `}`, "application/cloudevents+json", nil},
		{"unknown specversion", `{"specversion":"2.0","` + goodAttrs + `}`, "application/cloudevents+json", nil},
		{"binary missing Ce-Type", `{"payload":true}`, "application/json",
			map[string]string{"Ce-Specversion": "1.0", "Ce-Id": "x", "Ce-Source": "/s"}},
		{"binary missing Ce-Id", `{"payload":true}`, "application/json",
			map[string]string{"Ce-Specversion": "1.0", "Ce-Type": "io.cne.a.b.c.v1", "Ce-Source": "/s"}},
		{"binary missing Ce-Source", `{"payload":true}`, "application/json",
			map[string]string{"Ce-Specversion": "1.0", "Ce-Type": "io.cne.a.b.c.v1", "Ce-Id": "x"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r, _ := newTestEngine()
			got := captureEvents(t)

			headers := tc.headers
			if headers == nil && tc.contentType != "" {
				headers = map[string]string{"Content-Type": tc.contentType}
			}

			w := postEvent(r, []byte(tc.body), headers)

			assertError(t, w, http.StatusBadRequest, codeMalformedEvent)
			if len(*got) != 0 {
				t.Errorf("malformed event must not reach the publish path, got %d events", len(*got))
			}

			// The server must remain healthy after every rejection.
			wHealth := httptest.NewRecorder()
			r.ServeHTTP(wHealth, httptest.NewRequest(http.MethodGet, "/healthz", nil))
			if wHealth.Code != http.StatusOK {
				t.Errorf("health after rejection: got status %d, want 200", wHealth.Code)
			}
		})
	}
}

// TestEventsHandler_LogsRejections verifies a rejected request is logged at
// Error level with a request id and — when the body is parseable JSON — the
// event id, so operators can correlate the failed event.
func TestEventsHandler_LogsRejections(t *testing.T) {
	disableAuthorization(t)

	r, logBuf := newTestEngine()

	body := `{"type":"io.cne.a.b.c.v1","data":{"foo":"bar"},"id":"evt-9"}`
	w := postEvent(r, []byte(body), map[string]string{"Content-Type": "application/cloudevents+json"})

	if w.Code != http.StatusBadRequest {
		t.Fatalf("got status %d, want 400", w.Code)
	}

	logged := logBuf.String()
	for _, want := range []string{`"level":"error"`, "request_id", `"event_id":"evt-9"`, "Rejected malformed CloudEvent"} {
		if !strings.Contains(logged, want) {
			t.Errorf("expected %q in log line, got: %q", want, logged)
		}
	}
}

// --- Body size cap (spec §5.4) -----------------------------------------------------

// TestBodyTooLarge verifies a body over the 1 MiB cap is rejected with 413
// body_too_large before being buffered, logged at Warn with the applied limit,
// and never reaches the publish path. The server must stay up.
func TestBodyTooLarge(t *testing.T) {
	disableAuthorization(t)

	r, logBuf := newTestEngine()
	got := captureEvents(t)

	body := bytes.Repeat([]byte("x"), maxRequestBodyBytes+1024)
	w := postEvent(r, body, map[string]string{"Content-Type": "application/cloudevents+json"})

	assertError(t, w, http.StatusRequestEntityTooLarge, codeBodyTooLarge)
	if len(*got) != 0 {
		t.Errorf("oversized body must not reach the publish path, got %d events", len(*got))
	}

	wHealth := httptest.NewRecorder()
	r.ServeHTTP(wHealth, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if wHealth.Code != http.StatusOK {
		t.Fatalf("health after over-limit: got status %d, want 200", wHealth.Code)
	}

	logged := logBuf.String()
	for _, want := range []string{`"level":"warn"`, "request_id", "max_request_body_bytes", "Request body exceeds size limit"} {
		if !strings.Contains(logged, want) {
			t.Errorf("expected %q in log line, got: %q", want, logged)
		}
	}
}

// errBody is a request body that fails on the first read with a non-size
// error, driving the unreadable_body path.
type errBody struct{}

func (errBody) Read([]byte) (int, error) { return 0, errors.New("read boom") }
func (errBody) Close() error             { return nil }

// TestUnreadableBody verifies a body that cannot be read answers 400
// unreadable_body and never reaches the publish path.
func TestUnreadableBody(t *testing.T) {
	disableAuthorization(t)

	r, _ := newTestEngine()
	got := captureEvents(t)

	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/event", errBody{})
	req.Header.Set("Content-Type", "application/cloudevents+json")
	r.ServeHTTP(w, req)

	assertError(t, w, http.StatusBadRequest, codeUnreadableBody)
	if len(*got) != 0 {
		t.Errorf("unreadable body must not reach the publish path, got %d events", len(*got))
	}
}

// --- Publish failures (spec §5.4 server errors) -------------------------------------

// TestNatsPublishFailed verifies a NATS publish failure answers 500
// nats_publish_failed in the structured error format.
func TestNatsPublishFailed(t *testing.T) {
	disableAuthorization(t)

	r, _ := newTestEngine()
	failProcessEvent(t, fmt.Errorf("%w: stream not found", tknats.ErrNatsPublish))

	w := postEvent(r, []byte(validStructuredEvent), map[string]string{"Content-Type": "application/cloudevents+json"})

	assertError(t, w, http.StatusInternalServerError, codeNatsPublishFailed)
}

// TestNatsPublishFailedRealPath runs the real ProcessEvent (no stub) with NATS
// unreachable — the default in unit tests — and verifies a valid event answers
// 500 nats_publish_failed rather than a false success.
func TestNatsPublishFailedRealPath(t *testing.T) {
	disableAuthorization(t)

	r, _ := newTestEngine()

	w := postEvent(r, []byte(validStructuredEvent), map[string]string{"Content-Type": "application/cloudevents+json"})

	assertError(t, w, http.StatusInternalServerError, codeNatsPublishFailed)
}

// TestInternalError verifies a non-NATS publish-path failure answers 500
// internal_error in the structured error format.
func TestInternalError(t *testing.T) {
	disableAuthorization(t)

	r, _ := newTestEngine()
	failProcessEvent(t, errors.New("encode boom"))

	w := postEvent(r, []byte(validStructuredEvent), map[string]string{"Content-Type": "application/cloudevents+json"})

	assertError(t, w, http.StatusInternalServerError, codeInternalError)
}

// --- Anti-SSRF (spec §6.3) -----------------------------------------------------------

// TestDataschemaNotFetched verifies the dataschema attribute is treated as an
// opaque identifier: it is passed through to the publish path unchanged and
// never dereferenced — a dataschema pointing at an internal/metadata URL must
// not trigger any outbound request.
func TestDataschemaNotFetched(t *testing.T) {
	disableAuthorization(t)

	var hits int32
	schemaServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&hits, 1)
		w.WriteHeader(http.StatusOK)
	}))
	defer schemaServer.Close()

	r, _ := newTestEngine()
	got := captureEvents(t)

	dataschema := schemaServer.URL + "/latest/meta-data/"
	body := fmt.Sprintf(`{"specversion":"1.0","id":"x","source":"/s","type":"io.cne.a.b.c.v1","dataschema":%q}`, dataschema)

	w := postEvent(r, []byte(body), map[string]string{"Content-Type": "application/cloudevents+json"})

	assertSuccess(t, w, "x", "io.cne.a.b.c.v1")

	if n := atomic.LoadInt32(&hits); n != 0 {
		t.Fatalf("proxy made %d outbound request(s) to the dataschema URL — anti-SSRF boundary violated", n)
	}
	if len(*got) != 1 {
		t.Fatalf("expected 1 event handed to the publish path, got %d", len(*got))
	}
	if ds := (*got)[0].DataSchema(); ds != dataschema {
		t.Errorf("dataschema = %q, want it passed through unchanged (%q)", ds, dataschema)
	}
}
