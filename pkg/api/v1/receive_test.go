package v1

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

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

// A malformed CloudEvent (invalid JSON) must return 4xx, the process must stay
// up, and the failure must be logged at Error level with a request id and a
// decode reason.
func TestEventsHandler_MalformedJSON(t *testing.T) {
	r, logBuf := newTestEngine()

	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/event", strings.NewReader("{not valid json"))
	req.Header.Set("Content-Type", "application/cloudevents+json")
	r.ServeHTTP(w, req)

	if w.Code != http.StatusBadRequest {
		t.Fatalf("malformed JSON: got status %d, want 400", w.Code)
	}

	// The server must remain healthy after rejecting the malformed request.
	wHealth := httptest.NewRecorder()
	healthReq := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	r.ServeHTTP(wHealth, healthReq)

	if wHealth.Code != http.StatusOK {
		t.Fatalf("health after malformed: got status %d, want 200", wHealth.Code)
	}

	logged := logBuf.String()
	if !strings.Contains(logged, `"level":"error"`) {
		t.Errorf("expected ERROR-level log line, got: %q", logged)
	}
	if !strings.Contains(logged, "request_id") {
		t.Errorf("expected request_id in log line, got: %q", logged)
	}
	if !strings.Contains(logged, "Rejected malformed CloudEvent") {
		t.Errorf("expected decode/rejection reason in log line, got: %q", logged)
	}
}

// Valid JSON that is spec-invalid (missing specversion) must still return 4xx,
// never 500.
func TestEventsHandler_SpecInvalidEvent(t *testing.T) {
	r, _ := newTestEngine()

	body := `{"type":"com.example.test","data":{"foo":"bar"}}`

	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/event", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/cloudevents+json")
	r.ServeHTTP(w, req)

	if w.Code < 400 || w.Code >= 500 {
		t.Fatalf("spec-invalid event: got status %d, want 4xx", w.Code)
	}
}

// A valid CloudEvent passes validation and is delegated to NATS processing.
// With NATS down this yields 500; with NATS up it yields 202. Either way it must
// not be misclassified as a 4xx client error.
func TestEventsHandler_ValidEventDelegated(t *testing.T) {
	r, _ := newTestEngine()

	body := `{"specversion":"1.0","id":"abc-123","source":"/test","type":"com.example.test","data":{"foo":"bar"}}`

	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/event", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/cloudevents+json")
	r.ServeHTTP(w, req)

	if w.Code == http.StatusBadRequest ||
		w.Code == http.StatusUnauthorized ||
		w.Code == http.StatusForbidden ||
		w.Code == http.StatusNotAcceptable {
		t.Fatalf("valid event w/ NATS down: got status %d, want 500", w.Code)
	}
}

// An empty body is malformed and must return 4xx; the server must stay up.
func TestEventsHandler_EmptyBody(t *testing.T) {
	r, logBuf := newTestEngine()

	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/event", strings.NewReader(""))
	req.Header.Set("Content-Type", "application/cloudevents+json")
	r.ServeHTTP(w, req)

	if w.Code != http.StatusBadRequest {
		t.Fatalf("empty body: got status %d, want 400", w.Code)
	}

	wHealth := httptest.NewRecorder()
	r.ServeHTTP(wHealth, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if wHealth.Code != http.StatusOK {
		t.Fatalf("health after empty body: got status %d, want 200", wHealth.Code)
	}

	logged := logBuf.String()
	if !strings.Contains(logged, `"level":"error"`) ||
		!strings.Contains(logged, "request_id") {
		t.Errorf("expected ERROR log with request_id for empty body, got: %q", logged)
	}
}

// A valid event body with the wrong Content-Type is a client error and must
// return 4xx, never 500.
func TestEventsHandler_WrongContentType(t *testing.T) {
	r, _ := newTestEngine()

	body := `{"specversion":"1.0","id":"abc-123","source":"/test","type":"com.example.test"}`

	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/event", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(w, req)

	if w.Code != http.StatusBadRequest {
		t.Fatalf("wrong content-type: got status %d, want 400", w.Code)
	}
}

// The rejection log must include the parsed event id when the body is valid
// JSON, so operators can correlate the failed event.
func TestEventsHandler_LogIncludesEventId(t *testing.T) {
	r, logBuf := newTestEngine()

	body := `{"type":"com.example.test","data":{"foo":"bar"},"id":"evt-9"}`

	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/event", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/cloudevents+json")
	r.ServeHTTP(w, req)

	if w.Code != http.StatusBadRequest {
		t.Fatalf("spec-invalid event: got status %d, want 400", w.Code)
	}

	logged := logBuf.String()
	if !strings.Contains(logged, `"event_id":"evt-9"`) {
		t.Errorf("expected event_id in log line, got: %q", logged)
	}
}

// A request body larger than maxRequestBodyBytes must be rejected with HTTP
// 413 before its full contents are buffered, and the overflow must be logged
// at Warn with a request id and the applied limit. The server must stay up.
func TestEventsHandler_RequestBodyTooLarge(t *testing.T) {
	r, logBuf := newTestEngine()

	// Body slightly over the 1 MiB cap.
	body := bytes.Repeat([]byte("x"), maxRequestBodyBytes+1024)

	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/event", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/cloudevents+json")
	r.ServeHTTP(w, req)

	if w.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("over-limit body: got status %d, want 413", w.Code)
	}

	// The server must remain healthy after rejecting the oversized request.
	wHealth := httptest.NewRecorder()
	r.ServeHTTP(wHealth, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if wHealth.Code != http.StatusOK {
		t.Fatalf("health after over-limit: got status %d, want 200", wHealth.Code)
	}

	logged := logBuf.String()
	if !strings.Contains(logged, `"level":"warn"`) {
		t.Errorf("expected WARN-level log line, got: %q", logged)
	}
	if !strings.Contains(logged, "request_id") {
		t.Errorf("expected request_id in log line, got: %q", logged)
	}
	if !strings.Contains(logged, "max_request_body_bytes") {
		t.Errorf("expected max_request_body_bytes in log line, got: %q", logged)
	}
	if !strings.Contains(logged, "Request body exceeds size limit") {
		t.Errorf("expected size-limit reason in log line, got: %q", logged)
	}
}

// A valid CloudEvent at/under the size limit passes the body-cap check, is
// validated, and is delegated to NATS processing. With NATS down this yields
// 500; it must not be misclassified as a 4xx client error nor rejected as
// oversized.
func TestEventsHandler_UnderLimitProcesses(t *testing.T) {
	r, _ := newTestEngine()

	body := `{"specversion":"1.0","id":"abc-123","source":"/test","type":"com.example.test","data":{"foo":"bar"}}`

	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/event", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/cloudevents+json")
	r.ServeHTTP(w, req)

	if w.Code != http.StatusInternalServerError {
		t.Fatalf("under-limit valid event: got status %d, want 500 (NATS down)", w.Code)
	}
}
