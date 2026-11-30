package v1

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"sync"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/cloudevents/sdk-go/v2/binding"
	client "github.com/cloudevents/sdk-go/v2/client"
	thttp "github.com/cloudevents/sdk-go/v2/protocol/http"
	"github.com/gin-gonic/gin"
	"github.com/rs/zerolog"
	"gitlab.casa-systems.com/dimitar.georgievski/nats-events-proxy/pkg/logger"
	tknats "gitlab.casa-systems.com/dimitar.georgievski/nats-events-proxy/pkg/nats"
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

var (
	receiver *client.EventReceiver
	initErr  error
	once     sync.Once
)

// receiverOnce builds the shared CloudEvents HTTP protocol and event receiver
// exactly once. It is safe for concurrent use across requests and does not
// trigger a process-exit, so any setup failure is returned to the caller
// instead of crashing the process.
func receiverOnce() (*client.EventReceiver, error) {
	once.Do(func() {
		protocol, err := cloudevents.NewHTTP()
		if err != nil {
			initErr = err
			return
		}

		r, err := cloudevents.NewHTTPReceiveHandler(context.Background(), protocol, tknats.ProcessEvent)
		if err != nil {
			initErr = err
			return
		}

		receiver = r
	})

	return receiver, initErr
}

// EventsHandler rejects malformed CloudEvents with HTTP 4xx and logs the
// failure at Error level. A bad request is a client error, not a
// process-terminating one, so the server stays up after any malformed input.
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

				c.AbortWithStatusJSON(http.StatusRequestEntityTooLarge, gin.H{"error": "request body too large"})
				return
			}

			log.Error().
				Err(err).
				Str("request_id", rid).
				Msg("Failed to read request body")

			c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{"error": "failed to read request body"})
			return
		}

		// gin buffers the body; restore it so the CloudEvents SDK can read it
		// both for pre-validation and for the delegated ServeHTTP.
		c.Request.Body = io.NopCloser(bytes.NewReader(body))

		// Pre-validate the incoming CloudEvent with the SDK decoders so a
		// malformed request fails fast with 4xx instead of being forwarded.
		msg := thttp.NewMessageFromHttpRequest(c.Request)
		if _, derr := binding.ToEvent(c.Request.Context(), msg); derr != nil {
			logEvent(rid, body, derr).Msg("Rejected malformed CloudEvent")

			c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{"error": "malformed cloudevent request"})
			return
		}

		// ToEvent consumed the body; restore it again for the delegated handler.
		c.Request.Body = io.NopCloser(bytes.NewReader(body))

		recv, err := receiverOnce()
		if err != nil {
			log.Error().
				Err(err).
				Str("request_id", rid).
				Msg("Failed to initialize CloudEvents receiver")

			c.AbortWithStatusJSON(http.StatusInternalServerError, gin.H{"error": "internal error"})
			return
		}

		// Delegate to the SDK for NATS processing. Validation errors still map
		// to 400 and NATS-down to 500 here.
		recv.ServeHTTP(c.Writer, c.Request)
	}
}

// logEvent builds the structured Error log for a rejected request, tagging it
// with a request id and the event id/source when the body is parseable JSON.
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
