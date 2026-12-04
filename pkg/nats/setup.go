package nats

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"time"

	"github.com/dgeorgievski/cloudevents-nats-proxy/pkg/config"
	"github.com/dgeorgievski/cloudevents-nats-proxy/pkg/notify"
	"github.com/nats-io/nats.go"
)

const (
	// defaultMaxRetries is used when SetupOptions.MaxRetries is not set.
	defaultMaxRetries = 10
	// defaultRetryPause is the base pause between connection retries; it doubles
	// on every attempt (exponential backoff).
	defaultRetryPause = 5 * time.Second

	// Client reconnect policy mirrored from the historical init() connect block.
	clientMaxReconnect   = 10
	clientReconnectWait  = 5 * time.Second
	clientConnectTimeout = 4 * time.Second

	// maxRetryPause caps the exponential backoff pause so a NATS outage cannot
	// hold boot for the full uncapped backoff sum (~85 min with the default
	// retry budget).
	maxRetryPause = 60 * time.Second
)

// SetupOptions tunes boot-time NATS setup.
type SetupOptions struct {
	// FailFast makes Setup return on the first connection failure instead of
	// retrying with exponential backoff.
	FailFast bool
	// MaxRetries is the number of retries before Setup gives up (ignored when
	// FailFast is set).
	MaxRetries int
	// RetryPause is the base pause between retries; it doubles each attempt.
	RetryPause time.Duration
	// PublishAsyncMaxPending bounds the JetStream async publish pending buffer
	// (number of outstanding async publishes). When 0, the nats.go default is
	// used.
	PublishAsyncMaxPending int
}

// Setup connects to NATS, wires self-healing reconnect callbacks and creates
// the configured streams and consumers. It is safe to call again after a
// failover: the reconnect callback re-runs SetupStreamsConsumers and marks the
// proxy connected. On the first connection failure it returns the error so the
// caller can fail fast (non-zero exit) or retry with backoff.
func Setup(ctx context.Context, opts SetupOptions) error {
	natsAddress := net.JoinHostPort(config.Conf.Nats.Url, strconv.Itoa(config.Conf.Nats.Port))

	hostName := config.Conf.Nats.ClientDefaultName
	if h, ok := os.LookupEnv("HOSTNAME"); ok && h != "" {
		hostName = h
	}

	log.Info().
		Str("address", natsAddress).
		Str("client", hostName).
		Msg("Setting up NATS")

	clientOpts := nats.Options{
		Servers:        []string{natsAddress},
		Name:           hostName,
		AllowReconnect: true,
		MaxReconnect:   clientMaxReconnect,
		ReconnectWait:  clientReconnectWait,
		Timeout:        clientConnectTimeout,
		DisconnectedCB: func(*nats.Conn) { onDisconnected() },
		ReconnectedCB:  func(*nats.Conn) { onReconnected() },
		ClosedCB:       func(nc *nats.Conn) { onClosed(nc) },
	}

	nc, err := connectWithRetry(ctx, clientOpts, opts)
	if err != nil {
		log.Error().Err(err).Msg("Failed to connect to NATS")
		notify.NotifyFailure("nats", "NATS(Setup) failed to connect", err.Error())
		return err
	}
	// Re-parse the routing filters at call time so filters set after package
	// load (e.g. by callers that configure the proxy post-init) are honored.
	// Idempotent with the init() parse: same function, same input at boot.
	ceSql = parseRoutingFilters(config.Conf.Routing.Filters)

	return wireConnection(nc, opts.PublishAsyncMaxPending)
}

// connectWithRetry connects to NATS, retrying with exponential backoff unless
// FailFast is set, in which case it returns on the first failure.
func connectWithRetry(ctx context.Context, opts nats.Options, setup SetupOptions) (*nats.Conn, error) {
	if setup.FailFast {
		return opts.Connect()
	}

	maxRetries := setup.MaxRetries
	if maxRetries <= 0 {
		maxRetries = defaultMaxRetries
	}

	pause := setup.RetryPause
	if pause <= 0 {
		pause = defaultRetryPause
	}

	var lastErr error
	for attempt := 0; attempt <= maxRetries; attempt++ {
		if attempt > 0 {
			if pause > maxRetryPause {
				pause = maxRetryPause
			}
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(pause):
			}
			pause *= 2
		}

		nc, err := opts.Connect()
		if err == nil {
			return nc, nil
		}

		lastErr = err
		log.Warn().
			Err(err).
			Int("attempt", attempt+1).
			Int("maxRetries", maxRetries).
			Msg("Retrying NATS connection")
	}

	return nil, fmt.Errorf("failed to connect to NATS after %d attempts: %w", maxRetries+1, lastErr)
}

// wireConnection builds the JetStream connection, wires the self-healing
// reconnect callbacks and stores the package-level state.
func wireConnection(conn *nats.Conn, publishAsyncMaxPending int) error {

	var jsOpts []nats.JSOpt
	if publishAsyncMaxPending > 0 {
		jsOpts = append(jsOpts, nats.PublishAsyncMaxPending(publishAsyncMaxPending))
	}

	jsCtx, err := conn.JetStream(jsOpts...)
	if err != nil {
		return fmt.Errorf("failed to get jetstream context: %w", err)
	}

	mu.Lock()
	js = jsCtx
	nc = conn
	mu.Unlock()

	isNatsConnected.Store(true)

	log.Info().
		Str("address", conn.ConnectedAddr()).
		Msg("Connected to NATS")

	if err := SetupStreamsConsumers(); err != nil {
		return fmt.Errorf("failed to set up streams/consumers: %w", err)
	}

	return nil
}

// onDisconnected is called by the nats.go client when the connection drops.
func onDisconnected() {
	isNatsConnected.Store(false)
	log.Warn().Msg("NATS connection lost")
}

// onReconnected is called by the nats.go client after a failover. It recreates
// the streams/consumers and marks the proxy connected so no more events are
// silently dropped.
func onReconnected() {
	log.Info().Msg("NATS reconnected, recreating streams/consumers")
	if e := SetupStreamsConsumers(); e != nil {
		log.Error().Err(e).Msg("Reconnect: failed to recreate streams/consumers")
		notify.NotifyFailure("nats", "Reconnect recreate streams/consumers", e.Error())
		return
	}
	isNatsConnected.Store(true)
}

// onClosed is called by the nats.go client when the connection is closed
// unexpectedly. It logs loudly (but does not exit) so an operator notices.
func onClosed(nc *nats.Conn) {
	log.Error().
		Str("address", nc.ConnectedAddr()).
		Msg("NATS connection closed unexpectedly")
	notify.NotifyFailure("nats", "NATS connection closed", "connection closed unexpectedly")
}

// SetupStreamsConsumers idempotently creates the configured streams and
// consumers from config.Conf.Nats. Streams are created before consumers
// (a consumer must belong to a stream). nats.ErrStreamNameAlreadyInUse and
// nats.ErrConsumerNameAlreadyInUse are treated as success so the call is safe
// to repeat at boot and on every reconnect. Duplicate configs (by name) are
// skipped.
func SetupStreamsConsumers() error {
	jsCtx, ok := jetStreamFull()
	if !ok {
		return fmt.Errorf("jetstream context not available")
	}

	// Create streams before consumers: a consumer must belong to a stream.
	seenStreams := make(map[string]struct{}, len(config.Conf.Nats.StreamsConfig))
	for _, sc := range config.Conf.Nats.StreamsConfig {
		if _, dup := seenStreams[sc.Name]; dup {
			log.Warn().Str("stream", sc.Name).Msg("Skipping duplicate stream config")
			continue
		}
		seenStreams[sc.Name] = struct{}{}

		cfg := streamConfig(sc)
		if _, err := jsCtx.AddStream(cfg); err != nil {
			if errors.Is(err, nats.ErrStreamNameAlreadyInUse) {
				continue
			}
			return fmt.Errorf("failed to create stream %q: %w", sc.Name, err)
		}
		log.Info().Str("stream", sc.Name).Msg("Stream ready")
	}

	seenConsumers := make(map[string]struct{}, len(config.Conf.Nats.ConsumersConfig))
	for _, cc := range config.Conf.Nats.ConsumersConfig {
		key := cc.Stream + "/" + cc.Name
		if _, dup := seenConsumers[key]; dup {
			log.Warn().Str("stream", cc.Stream).Str("consumer", cc.Name).Msg("Skipping duplicate consumer config")
			continue
		}
		seenConsumers[key] = struct{}{}

		cfg := consumerConfig(cc)
		if _, err := jsCtx.AddConsumer(cc.Stream, &cfg); err != nil {
			if errors.Is(err, nats.ErrConsumerNameAlreadyInUse) {
				continue
			}
			return fmt.Errorf("failed to create consumer %q on stream %q: %w", cc.Name, cc.Stream, err)
		}
		log.Info().
			Str("stream", cc.Stream).
			Str("consumer", cc.Name).
			Str("filter", cfg.FilterSubject).
			Msg("Consumer ready")
	}

	return nil
}

// streamConfig maps a config.StreamConfig to a nats.StreamConfig.
func streamConfig(c config.StreamConfig) *nats.StreamConfig {
	return &nats.StreamConfig{
		Name:              c.Name,
		Description:       c.Description,
		Subjects:          c.Subjects,
		Retention:         RetentionPolicy(c.Retention),
		Discard:           DiscardPolicy(c.Discard),
		MaxConsumers:      c.MaxConsumers,
		MaxMsgs:           c.MaxMsgs,
		MaxBytes:          c.MaxBytes,
		MaxAge:            c.MaxAge,
		MaxMsgsPerSubject: c.MaxMsgsPerSubject,
		MaxMsgSize:        c.MaxMsgSize,
		Storage:           StorageType(c.Storage),
		Replicas:          c.Rplicas,
		NoAck:             c.NoAck,
		Duplicates:        c.Duplicates,
		Placement:         c.Placement,
		DenyDelete:        c.DenyDelete,
		DenyPurge:         c.DenyPurge,
		AllowRollup:       c.AllowRollup,
		AllowDirect:       c.AllowDirect,
	}
}

// consumerConfig maps a config.ConsumerConfig to a nats.ConsumerConfig. The
// name is used as the durable name so the consumer survives server restarts.
func consumerConfig(c config.ConsumerConfig) nats.ConsumerConfig {
	return nats.ConsumerConfig{
		Name:            c.Name,
		Durable:         c.Name,
		Description:     c.Description,
		FilterSubject:   c.FilterSubject,
		DeliverSubject:  c.DeliverSubject,
		DeliverGroup:    c.DeliverGroup,
		DeliverPolicy:   DeliverPolicy(c.DeliverPolicy),
		AckPolicy:       AckPolicy(c.AckPolicy),
		AckWait:         c.AckWait,
		ReplayPolicy:    ReplayPolicy(c.ReplayPolicy),
		Heartbeat:       c.Heartbeat,
		FlowControl:     c.FlowControl,
		MaxDeliver:      c.MaxDeliver,
		MaxAckPending:   c.MaxAckPending,
		SampleFrequency: c.SampleFrequency,
	}
}
