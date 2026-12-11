package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	apiv1 "github.com/dgeorgievski/cloudevents-nats-proxy/pkg/api/v1"
	"github.com/dgeorgievski/cloudevents-nats-proxy/pkg/authz"
	"github.com/dgeorgievski/cloudevents-nats-proxy/pkg/config"
	"github.com/dgeorgievski/cloudevents-nats-proxy/pkg/logger"
	"github.com/dgeorgievski/cloudevents-nats-proxy/pkg/metrics"
	"github.com/dgeorgievski/cloudevents-nats-proxy/pkg/nats"
	"github.com/dgeorgievski/cloudevents-nats-proxy/pkg/notify"
	"github.com/dgeorgievski/cloudevents-nats-proxy/pkg/version"
	conlogger "github.com/gin-contrib/logger"
	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/rs/zerolog"
)

var log zerolog.Logger = logger.
	MyLogger.
	With().
	Str("pkg", "main").
	Logger()

func index(c *gin.Context) {
	c.JSON(http.StatusOK, "Welcome to the CloudEvents to NATS proxy")
}

func healthz(c *gin.Context) {
	c.String(http.StatusOK, "OK")
}

func appVersion(c *gin.Context) {
	version := map[string]string{
		"version":  version.VERSION,
		"revision": version.REVISION,
	}

	c.JSON(http.StatusOK, version)
}

// gracefulShutdown blocks until a termination signal is received, then stops the
// HTTP server (so it stops accepting new requests) and drains the event workers.
// It always returns nil: shutdown timeouts are logged, not fatal, so the process
// can exit 0 within the configured timeout.
func gracefulShutdown(sigCh <-chan os.Signal, srv *http.Server, timeout time.Duration, drain func(context.Context) error) error {
	<-sigCh

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	if err := srv.Shutdown(ctx); err != nil {
		log.Error().Err(err).Msg("http server shutdown did not complete in time")
	}
	if err := drain(ctx); err != nil {
		log.Error().Err(err).Msg("worker drain failed")
	}
	return nil
}

// newRouter builds the gin engine with the production routes and middleware.
// Extracted from main() so tests can drive the real wiring without starting a
// listener or signal handler.
func newRouter() *gin.Engine {
	r := gin.New()
	r.Use(conlogger.SetLogger(
		conlogger.WithLogger(func(_c *gin.Context, _l zerolog.Logger) zerolog.Logger {
			return log
		}),
		conlogger.WithSkipPath([]string{"/healthz", "/metrics"})))

	r.SetTrustedProxies(nil)

	r.GET("/", index)
	r.POST("/", index)
	r.GET("/healthz", healthz)
	r.GET("/version", appVersion)

	v1Group := r.Group("/api/v1")
	{
		v1Group.POST("/event", trackInFlight(apiv1.EventsHandler()))
	}

	if metrics.Enabled() {
		metrics.Register()
		r.GET("/metrics", gin.WrapH(promhttp.Handler()))
	}

	return r
}

// trackInFlight wraps the event handler so the events-in-flight gauge reflects
// events currently being processed. It preserves the handler's behavior.
func trackInFlight(next gin.HandlerFunc) gin.HandlerFunc {
	return func(c *gin.Context) {
		metrics.IncInFlight()
		defer metrics.DecInFlight()
		next(c)
	}
}

func main() {

	// Producer identity and grant enforcement (issue #40): validate the
	// authorization configuration and install the TokenReview verifier. A
	// failure here is fatal — better dead than silently 503-ing every
	// ingest request. No-op when authorization.enabled is false.
	if err := authz.Setup(); err != nil {
		log.Fatal().Err(err).Msg("Failed to set up producer authorization")
	}

	// Deterministic routing (issue #41): validate the routing configuration
	// (first-party namespaces, external-type mappings) before any NATS side
	// effect. A failure here is fatal — a config that cannot route fails
	// boot with an explicit diagnostic instead of silently answering 422 to
	// every event. Runs unconditionally: routing is not authorization.
	if err := nats.ValidateRouting(); err != nil {
		log.Fatal().Err(err).Msg("Failed to validate routing configuration")
	}

	r := newRouter()

	address := fmt.Sprintf("%s:%d",
		config.Conf.Server.Host,
		config.Conf.Server.Port)

	// Start the bounded notify worker pool so failure notifications flow
	// through the pooled, time-bounded client. Lazy enqueue covers any call
	// site that fires before this.
	notify.Start()
	if err := nats.Setup(context.Background(), nats.SetupOptions{
		FailFast:               config.Conf.Nats.Setup.FailFast,
		MaxRetries:             config.Conf.Nats.Setup.MaxRetries,
		RetryPause:             config.Conf.Nats.Setup.RetryPause,
		PublishAsyncMaxPending: config.Conf.Nats.Setup.PublishAsyncMaxPending,
	}); err != nil {
		log.Fatal().Err(err).Msg("Failed to set up NATS")
	}

	log.
		Info().
		Str("host", config.Conf.Server.Host).
		Int("port", config.Conf.Server.Port).
		Dur("shutdownTimeout", config.Conf.Server.ShutdownTimeout).
		Str("version", version.VERSION).
		Str("revision", version.REVISION).
		Bool("metrics.enabled", config.Conf.Metrics.Enabled).
		Msg("Starting server")

	srv := &http.Server{
		Addr:              address,
		Handler:           r,
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatal().Err(err).Msg("HTTP server failed")
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)

	gracefulShutdown(sigCh, srv, config.Conf.Server.ShutdownTimeout, nats.Shutdown)
	os.Exit(0)
}
