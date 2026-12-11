package nats

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/dgeorgievski/cloudevents-nats-proxy/pkg/config"
	"github.com/dgeorgievski/cloudevents-nats-proxy/pkg/logger"
	"github.com/dgeorgievski/cloudevents-nats-proxy/pkg/notify"
	"github.com/nats-io/nats.go"
	"github.com/rs/zerolog"
)

// ErrNatsPublish marks the errors ProcessEvent returns when an event could not
// be published to NATS: the connection or the JetStream context is
// unavailable, or the publish (or its ack) failed. The HTTP layer maps these
// to 500 nats_publish_failed; any other ProcessEvent error is an internal
// failure (500 internal_error).
var ErrNatsPublish = errors.New("NATS publish failed")

// jsPublisher is the minimal slice of nats.JetStreamContext the publish path
// needs. Tests inject a mock implementing just this method.
type jsPublisher interface {
	PublishAsync(subj string, data []byte, opts ...nats.PubOpt) (nats.PubAckFuture, error)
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

// Hand over the event and its caller-resolved canonical subject to
// ProcessEvent, then return. The counter is incremented before spawning so
// Shutdown can wait for this goroutine to finish; the matching decrement
// lives in the spawned goroutine, not in ProcessEvent — ProcessEvent is
// also called directly (e.g. by the HTTP handler), where a blind decrement
// would drive the counter negative.
func ReceiveEvent(event cloudevents.Event, subject string) {
	// Increment before spawning so Shutdown can wait for this goroutine.
	inFlight.Add(1)
	go func() {
		defer inFlight.Done()
		ProcessEvent(event, subject)
	}()
}

// ProcessEvent publishes the event to the caller-resolved canonical NATS
// subject (issue #41): route resolution happens once, upstream in the HTTP
// handler (ResolveRoute + RouteKnown), and the resolved subject is passed
// in — the publish path never re-derives it. Every accepted event is
// published exactly once or an error is returned; NATS-side failures are
// wrapped with ErrNatsPublish so the HTTP layer can tell them from internal
// ones. Called both directly (the HTTP handler, synchronously per request)
// and from ReceiveEvent's spawned goroutine; the in-flight counter is owned
// by ReceiveEvent, never here.
func ProcessEvent(event cloudevents.Event, subject string) error {
	if config.Conf.Nats.DumpEvents != nil && config.Conf.Nats.DumpEvents.PrintReqFields {
		DumpEvent(event, subject)
		return nil
	}

	if !isNatsConnected.Load() {
		err := fmt.Errorf("%w: NATS not connected", ErrNatsPublish)
		log.
			Error().
			Err(err).
			Str("id", event.ID()).
			Str("source", event.Source()).
			Str("subject", subject).
			Msg("ProcessEvent - NATS not connected, event not published")
		notify.NotifyFailure("nats", "ProcessEvent - NATS not connected", err.Error())
		return err
	}

	// Obtain the JetStream context through the lock-guarded accessor so Publish
	// runs concurrently with Setup without reading the package-level global
	// without synchronization.
	jsCtx, ok := jetStreamEnc()
	if !ok {
		err := fmt.Errorf("%w: JetStream not available", ErrNatsPublish)
		log.
			Error().
			Err(err).
			Str("id", event.ID()).
			Str("source", event.Source()).
			Str("subject", subject).
			Msg("ProcessEvent - JetStream not available, event not published")
		notify.NotifyFailure("nats", "ProcessEvent - JetStream not available", err.Error())
		return err
	}

	log.
		Debug().
		Str("event", subject).
		Msg("ProcessEvent")

	encEvent, err := json.Marshal(event)
	if err != nil {
		err = fmt.Errorf("encode event %q: %w", subject, err)
		log.
			Error().
			Err(err).
			Str("subject", subject).
			Msg("ProcessEvent")
		notify.NotifyFailure("nats", "Process event json marshal error", err.Error())
		return err
	}

	ack, err := jsCtx.PublishAsync(subject, encEvent)
	if err != nil {
		err = fmt.Errorf("%w: %w", ErrNatsPublish, err)
		log.
			Error().
			Err(err).
			Str("subject", subject).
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
			Str("subject", subject).
			Str("stream", ok.Stream).
			Bool("dup", ok.Duplicate).
			Str("reply", ack.Msg().Reply).
			Msg("event pub")

	case ko := <-ack.Err():
		log.
			Error().
			Err(ko).
			Str("id", event.ID()).
			Str("source", event.Source()).
			Str("subject", subject).
			Str("reply", ack.Msg().Reply).
			Msg("event pub")
		notify.NotifyFailure("nats", "Process event ack error", ko.Error())
		return fmt.Errorf("%w: %w", ErrNatsPublish, ko)
	}

	return nil
}

// DumpEvent logs the event's routing fields when nats.dumpEvents.printReqFields
// is enabled. ProcessEvent short-circuits to DumpEvent in that mode (a
// testing/debug aid), so the event is logged instead of published. The
// logged subject is the caller-resolved canonical subject, mirroring the
// publish path.
func DumpEvent(event cloudevents.Event, subject string) error {
	if config.Conf.Nats.DumpEvents != nil && config.Conf.Nats.DumpEvents.PrintReqFields {
		log.Debug().
			Str("type", event.Type()).
			Str("source", event.Source()).
			Str("subject", subject).
			Msg("CloudEvent")
	}

	return nil
}

func init() {
	natsAddress := net.JoinHostPort(config.Conf.Nats.Url, strconv.Itoa(config.Conf.Nats.Port))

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
