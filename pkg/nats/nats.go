package nats

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"time"

	cesqlv2 "github.com/cloudevents/sdk-go/sql/v2"
	cesqlparser "github.com/cloudevents/sdk-go/sql/v2/parser"
	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/dgeorgievski/cloudevents-nats-proxy/pkg/config"
	"github.com/dgeorgievski/cloudevents-nats-proxy/pkg/logger"
	"github.com/dgeorgievski/cloudevents-nats-proxy/pkg/notify"
	"github.com/nats-io/nats.go"
	"github.com/rs/zerolog"

	"sync/atomic"
)

// jsPublisher is the minimal slice of nats.JetStreamContext the publish path
// needs. Tests inject a mock implementing just this method.
type jsPublisher interface {
	PublishAsync(subj string, data []byte, opts ...nats.PubOpt) (nats.PubAckFuture, error)
}

type ceSqlParsed struct {
	name   string
	target string
	exp    cesqlv2.Expression
}

var (
	js              jsPublisher
	nc              *nats.Conn
	isNatsConnected atomic.Bool
	mu              sync.RWMutex
	log             zerolog.Logger = logger.
			MyLogger.
			With().
			Str("pkg", "events").
			Logger()

	inFlight sync.WaitGroup

	ceSql []ceSqlParsed
)

// jetStreamEnc returns the current JetStream context and whether it is
// available, under a read lock. It is the single accessor for the package-level
// JetStream state so Publish and Setup can be called concurrently.
func jetStreamEnc() (jsPublisher, bool) {
	mu.RLock()
	defer mu.RUnlock()
	return js, js != nil
}

// jetStreamFull returns the current full JetStream context for stream/consumer
// setup, derived from the retained connection under the same read lock. It is
// kept separate from jetStreamEnc() so the publish path can depend on the
// narrow jsPublisher interface while Setup still needs AddStream/AddConsumer.
func jetStreamFull() (nats.JetStreamContext, bool) {
	mu.RLock()
	defer mu.RUnlock()
	if nc == nil {
		return nil, false
	}
	ctx, err := nc.JetStream()
	if err != nil {
		return nil, false
	}
	return ctx, true
}

// Hand over the event to ProcessEvent and return. The counter is incremented
// before spawning so Shutdown can wait for this goroutine to finish; the
// matching decrement lives in the spawned goroutine, not in ProcessEvent —
// ProcessEvent is also called directly (e.g. by the CloudEvents SDK in the
// HTTP handler), where a blind decrement would drive the counter negative.
func ReceiveEvent(event cloudevents.Event) {
	// Increment before spawning so Shutdown can wait for this goroutine to finish.
	inFlight.Add(1)
	go func() {
		defer inFlight.Done()
		ProcessEvent(event)
	}()
}

// Process and push event into NATS strean. Called both directly (CloudEvents
// SDK, synchronously in the HTTP handler) and from ReceiveEvent's spawned
// goroutine; the in-flight counter is owned by ReceiveEvent, never here.
func ProcessEvent(event cloudevents.Event) error {
	if config.Conf.Nats.DumpEvents != nil && config.Conf.Nats.DumpEvents.PrintReqFields {
		DumpEvent(event)
		return nil
	}

	if !isNatsConnected.Load() {
		err := fmt.Errorf("NATS not connected")
		log.
			Error().
			Err(err).
			Str("id", event.ID()).
			Str("source", event.Source()).
			Str("type", event.Type()).
			Msg("ProcessEvent - NATS not connected, event dropped")
		notify.NotifyFailure("nats", "ProcessEvent - NATS not connected", err.Error())
		return err
	}

	// Obtain the JetStream context through the lock-guarded accessor so Publish
	// runs concurrently with Setup without reading the package-level global
	// without synchronization.
	jsCtx, ok := jetStreamEnc()
	if !ok {
		err := fmt.Errorf("NATS JetStream not available")
		log.
			Error().
			Err(err).
			Str("id", event.ID()).
			Str("source", event.Source()).
			Str("type", event.Type()).
			Msg("ProcessEvent - JetStream not available, event dropped")
		notify.NotifyFailure("nats", "ProcessEvent - JetStream not available", err.Error())
		return err
	}

	eventType := event.Type()
	log.
		Debug().
		Str("event", eventType).
		Msg("ProcessEvent")

	var subject string
	for _, ce := range ceSql {
		res, err := ce.exp.Evaluate(event)
		if err != nil {
			log.
				Err(err).
				Str("id", event.ID()).
				Str("name", ce.name).
				Str("target", ce.target).
				Msg("eval cel")

			notify.NotifyFailure("nats", "Process event exp eval error", err.Error())
			continue
		}

		// publish event if it evaluates correctly.
		switch t := res.(type) {
		case bool:
			// process next rule if eval fails
			if !res.(bool) {
				continue
			}

			if ce.target == "CE_TYPE" {
				subject = eventType
			} else {
				subject = ce.target
			}

			encEvent, err := json.Marshal(event)
			if err != nil {
				log.
					Err(err).
					Str("eventType", eventType).
					Msg("ProcessEvent")
				notify.NotifyFailure("nats", "Process event json marshal error", err.Error())
				return err
			}

			// ack, err := js.Publish(subject, encEvent)
			ack, err := jsCtx.PublishAsync(subject, encEvent)
			if err != nil {
				log.
					Err(err).
					Str("eventType", eventType).
					Msg("ProcessEvent async publish")
				notify.NotifyFailure("nats", "Process event publish error", err.Error())
				return err
			}

			select {
			case ok := <-ack.Ok():
				log.
					Debug().
					Str("id", event.ID()).
					Str("source", event.Source()).
					Str("type", eventType).
					Str("stream", ok.Stream).
					Bool("dup", ok.Duplicate).
					Str("reply", ack.Msg().Reply).
					Msg("event pub")

			case ko := <-ack.Err():
				log.
					Err(ko).
					Str("id", event.ID()).
					Str("source", event.Source()).
					Str("type", eventType).
					Str("reply", ack.Msg().Reply).
					Msg("event pub")
				notify.NotifyFailure("nats", "Process event ack error", ko.Error())
			}

		default:
			log.
				Debug().
				Str("id", event.ID()).
				Str("source", event.Source()).
				Str("type", eventType).
				Str("res", fmt.Sprintf("sql_type: %t | res: %v", t, res)).
				Msg("Unknown rule")
		}
	}

	return nil
}

// Used in testing. Dump the existing event
func DumpEvent(event cloudevents.Event) error {
	eventType := event.Type()
	log.
		Debug().
		Str("event", eventType).
		Msg("ProcessEvent")

	var subject string
	for _, ce := range ceSql {
		res, err := ce.exp.Evaluate(event)
		if err != nil {
			log.
				Err(err).
				Str("name", ce.name).
				Str("target", ce.target).
				Msg("eval cel")
			continue
		}

		switch t := res.(type) {
		case bool:
			// process next rule if eval fails
			if !res.(bool) {
				continue
			}

			if ce.target == "CE_TYPE" {
				subject = eventType
			} else {
				subject = ce.target
			}

			if config.Conf.Nats.DumpEvents != nil &&
				config.Conf.Nats.DumpEvents.PrintReqFields {
				log.Debug().
					Str("type", eventType).
					Str("source", event.Source()).
					Str("subject", subject).
					Msg("CloudEvent")
			}

		default:
			log.
				Debug().
				Str("res", fmt.Sprintf("type: %t | res: %v", t, res)).
				Msg("Unknown rule")
		}
	}

	return nil
}

// parseRoutingFilters parses each routing filter's CEL expression once at
// package load so evaluation is fast. Filters whose CEL fails to parse are
// logged, surfaced via notify.NotifyFailure and skipped, exactly as the boot
// path did before the extraction.
func parseRoutingFilters(filters []config.FilterRule) []ceSqlParsed {
	parsed := make([]ceSqlParsed, 0, len(filters))
	for _, e := range filters {
		expression, err := cesqlparser.Parse(e.Cel)
		if err != nil {
			log.
				Err(err).
				Str("cel", e.Cel).
				Msg("nats init")
			notify.NotifyFailure("nats", "NATS(init) routing filters parse error", err.Error())
			continue
		}
		parsed = append(parsed, ceSqlParsed{
			name:   e.Name,
			target: e.Target,
			exp:    expression,
		})
	}
	return parsed
}

func init() {
	// parse CE filters to make evaluation fast
	ceSql = parseRoutingFilters(config.Conf.Routing.Filters)

	natsAddress := fmt.Sprintf("%s:%d",
		config.Conf.Nats.Url,
		config.Conf.Nats.Port)

	log.
		Info().
		Str("address", natsAddress).
		Msg("Connecting to NATS")

	hostName, ok := os.LookupEnv("HOSTNAME")
	if !ok {
		hostName = config.Conf.Nats.ClientDefaultName
	}

	opts := nats.Options{
		Servers:        []string{natsAddress},
		Name:           hostName,
		AllowReconnect: true,
		MaxReconnect:   10,
		ReconnectWait:  5 * time.Second,
		Timeout:        4 * time.Second,
	}

	conn, err := opts.Connect()
	if err != nil {
		log.
			Err(err).
			Msg("Failed to connect to NATS")

		isNatsConnected.Store(false)

		notify.NotifyFailure("nats", "NATS(init) failed to connect", err.Error())
		return
	}
	// retain the connection so Shutdown can drain/close it
	nc = conn
	js, err = nc.JetStream()
	if err != nil {
		isNatsConnected.Store(false)
		log.
			Err(err).
			Msg("Failed to connect to stream")
		notify.NotifyFailure("nats", "NATS(init) failed JetStream", err.Error())
		return
	}

	isNatsConnected.Store(true)
}

// Shutdown drains the notify failure pool first (bounded by ctx), then waits
// for in-flight ProcessEvent calls (started via ReceiveEvent) to complete,
// bounded by ctx, then drains the connection so in-flight async publishes flush
// before exit. It is safe to call when nc is nil (e.g. in tests where init()
// could not connect).
func Shutdown(ctx context.Context) error {
	notify.Drain(ctx)
	done := make(chan struct{})
	go func() {
		inFlight.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-ctx.Done():
	}

	if nc == nil {
		return nil
	}

	nc.Drain()
	return nil
}
