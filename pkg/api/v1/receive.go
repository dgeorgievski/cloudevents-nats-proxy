package v1

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/cloudevents/sdk-go/v2/binding"
	thttp "github.com/cloudevents/sdk-go/v2/protocol/http"
	"github.com/dgeorgievski/cloudevents-nats-proxy/pkg/logger"
	tknats "github.com/dgeorgievski/cloudevents-nats-proxy/pkg/nats"
	"github.com/gin-gonic/gin"
	"github.com/rs/zerolog"
)

var log zerolog.Logger = logger.
	MyLogger.
	With().
	Str("pkg", "api").
	Logger()

// maxRequestBodyBytes caps the size of a CloudEvent request body accepted by
// EventsHandler. It is applied per-request via http.MaxBytesReader before the
// body is buffered, so an oversized payload cannot exhaust per-request memory.
const maxRequestBodyBytes = 1 << 20 // 1 MiB

// Error codes of the structured HTTP error contract
// ({"error":{"code":"<code>","message":"<message>"}}).
const (
	codeMalformedEvent    = "malformed_event"
	codeInvalidType       = "invalid_type"
	codeUnreadableBody    = "unreadable_body"
	codeBodyTooLarge      = "body_too_large"
	codeNatsPublishFailed = "nats_publish_failed"
	codeInternalError     = "internal_error"
)

// versionTokenRe matches the CNE type version anchor: the last
// dot-separated token of a type MUST be v<major> where <major> is a positive
// integer (v1, v2, …, v10, …).
var versionTokenRe = regexp.MustCompile(`^v[1-9][0-9]*$`)

// processEvent is the indirection through which EventsHandler hands decoded
// events to the NATS publish path (pkg/nats.ProcessEvent). It is a variable so
// tests can exercise the handler without a live NATS connection.
var processEvent = tknats.ProcessEvent

// EventsHandler implements the CNE ingestion contract: it accepts CloudEvents
// 1.0 in both structured mode (application/cloudevents+json) and binary mode
// (Ce-* headers), validates the required attributes and the CNE type grammar,
// publishes to NATS with subject = event type, and answers with the structured
// JSON contract: 200 {"data":{"id","subject"}} on success, and
// {"error":{"code","message"}} with 4xx/5xx status on failure. The dataschema
// attribute is treated as an opaque identifier and never dereferenced
// (anti-SSRF). Rejected requests are logged at Error level; a bad request is a
// client error, not a process-terminating one, so the server stays up after
// any malformed input.
func EventsHandler() gin.HandlerFunc {
	return func(c *gin.Context) {
		rid := newRequestID()

		// Bound the request body before buffering it: a payload larger than
		// maxRequestBodyBytes is rejected (HTTP 413) before its full contents
		// are read into memory, preventing a per-request memory-DoS.
		c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, maxRequestBodyBytes)

		body, err := c.GetRawData()
		if err != nil {
			var maxErr *http.MaxBytesError
			if errors.As(err, &maxErr) {
				log.Warn().
					Err(err).
					Str("request_id", rid).
					Int64("max_request_body_bytes", maxRequestBodyBytes).
					Msg("Request body exceeds size limit")

				writeError(c, http.StatusRequestEntityTooLarge, codeBodyTooLarge,
					"request body exceeds the 1 MiB limit")
				return
			}

			log.Error().
				Err(err).
				Str("request_id", rid).
				Msg("Failed to read request body")

			writeError(c, http.StatusBadRequest, codeUnreadableBody, "failed to read request body")
			return
		}

		// gin buffers the body; restore it so the CloudEvents SDK can parse it
		// (structured envelope or binary payload).
		c.Request.Body = io.NopCloser(bytes.NewReader(body))

		event, err := decodeEvent(c.Request)
		if err != nil {
			logEvent(rid, body, err).Msg("Rejected malformed CloudEvent")

			writeError(c, http.StatusBadRequest, codeMalformedEvent, err.Error())
			return
		}

		if err := validateType(event.Type()); err != nil {
			logEvent(rid, body, err).Msg("Rejected event with invalid type")

			writeError(c, http.StatusBadRequest, codeInvalidType, err.Error())
			return
		}

		// Deterministic routing: ProcessEvent publishes to subject = event
		// type. NATS-side failures surface as 500 nats_publish_failed; any
		// other failure is internal.
		if err := processEvent(*event); err != nil {
			if errors.Is(err, tknats.ErrNatsPublish) {
				log.Error().
					Err(err).
					Str("request_id", rid).
					Str("event_id", event.ID()).
					Str("subject", event.Type()).
					Msg("NATS publish failed")

				writeError(c, http.StatusInternalServerError, codeNatsPublishFailed,
					"failed to publish event to NATS")
			} else {
				log.Error().
					Err(err).
					Str("request_id", rid).
					Str("event_id", event.ID()).
					Msg("Internal error processing event")

				writeError(c, http.StatusInternalServerError, codeInternalError, "internal error")
			}
			return
		}

		c.JSON(http.StatusOK, gin.H{
			"data": gin.H{
				"id":      event.ID(),
				"subject": event.Type(),
			},
		})
	}
}

// decodeEvent parses the request into a CloudEvent with the SDK's HTTP
// protocol — structured mode for application/cloudevents+json bodies, binary
// mode for Ce-* headers — and enforces the CNE required-attribute contract:
// specversion MUST be "1.0", and id, source and type MUST be non-empty.
// Optional attributes (subject, time, datacontenttype, dataschema) are passed
// through without validation; dataschema is an opaque identifier that is
// never fetched or dereferenced (anti-SSRF).
func decodeEvent(req *http.Request) (*cloudevents.Event, error) {
	normalizeDataContentTypeHeader(req)

	msg := thttp.NewMessageFromHttpRequest(req)

	event, err := binding.ToEvent(req.Context(), msg)
	if err != nil {
		return nil, fmt.Errorf("cannot parse CloudEvent: %w", err)
	}

	if event.SpecVersion() != cloudevents.VersionV1 {
		return nil, fmt.Errorf("specversion must be %q, got %q",
			cloudevents.VersionV1, event.SpecVersion())
	}
	if strings.TrimSpace(event.ID()) == "" {
		return nil, errors.New("required attribute id is missing")
	}
	if strings.TrimSpace(event.Source()) == "" {
		return nil, errors.New("required attribute source is missing")
	}
	if strings.TrimSpace(event.Type()) == "" {
		return nil, errors.New("required attribute type is missing")
	}

	return event, nil
}

// normalizeDataContentTypeHeader maps the CNE-conventional Ce-Datacontenttype
// header onto the representation the SDK's HTTP binary binding understands
// natively: the datacontenttype attribute rides on the Content-Type header,
// and the SDK rejects Ce-Datacontenttype as a spec-attribute overwrite via an
// extension. Producers that send Ce-Datacontenttype per the contract examples
// get it honored — its value moves onto Content-Type (the explicit attribute
// wins over a generic Content-Type) — instead of being rejected.
func normalizeDataContentTypeHeader(req *http.Request) {
	if dct := req.Header.Get("Ce-Datacontenttype"); dct != "" {
		req.Header.Set("Content-Type", dct)
	}
	req.Header.Del("Ce-Datacontenttype")
}

// validateType enforces the structural checks of the CNE type naming grammar:
// the type MUST have at least 4 dot-separated tokens and its last token MUST
// match ^v[1-9][0-9]*$ (a positive major version). The reverse-DNS prefix and
// the domain/event tokens are conventions and are deliberately not enforced.
func validateType(t string) error {
	tokens := strings.Split(t, ".")
	if len(tokens) < 4 {
		return fmt.Errorf("event type %q must have at least 4 dot-separated tokens", t)
	}
	if !versionTokenRe.MatchString(tokens[len(tokens)-1]) {
		return fmt.Errorf("event type %q must end with a version token matching v<major> (e.g. v1)", t)
	}
	return nil
}

// errorBody is the structured HTTP error contract:
// {"error":{"code":"<code>","message":"<message>"}}.
type errorBody struct {
	Error errorDetail `json:"error"`
}

// errorDetail carries the machine-readable code and the human-readable
// message of a rejected request.
type errorDetail struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// writeError rejects the request with the structured error contract.
func writeError(c *gin.Context, status int, code, message string) {
	c.AbortWithStatusJSON(status, errorBody{Error: errorDetail{Code: code, Message: message}})
}

// logEvent builds the structured Error log for a rejected request, tagging it
// with a request id and the event id/source/type when the body is parseable JSON.
func logEvent(rid string, body []byte, err error) *zerolog.Event {
	id, source, ceType := probeEvent(body)

	ev := log.Error().Err(err).Str("request_id", rid)
	if id != "" {
		ev.Str("event_id", id)
	}
	if source != "" {
		ev.Str("ce_source", source)
	}
	if ceType != "" {
		ev.Str("ce_type", ceType)
	}

	return ev
}

// probeEvent extracts the event id/source/type from a JSON body when present.
func probeEvent(body []byte) (id, source, ceType string) {
	var probe struct {
		ID     string `json:"id"`
		Source string `json:"source"`
		Type   string `json:"type"`
	}

	if json.Unmarshal(body, &probe) == nil {
		id, source, ceType = probe.ID, probe.Source, probe.Type
	}

	return id, source, ceType
}

// newRequestID returns a short random identifier used to correlate the logs of
// a single request.
func newRequestID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return ""
	}

	return hex.EncodeToString(b[:])
}
