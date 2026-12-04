package metrics

import (
	"errors"
	"sync"

	"github.com/dgeorgievski/cloudevents-nats-proxy/pkg/config"
	"github.com/dgeorgievski/cloudevents-nats-proxy/pkg/logger"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/rs/zerolog"
)

var log zerolog.Logger = logger.
	MyLogger.
	With().
	Str("pkg", "metrics").
	Logger()

// eventsInFlight is the application gauge: the number of CloudEvents currently
// being processed by the HTTP event handler. It is driven from the event
// handling path in main.go and is never hardcoded.
var eventsInFlight = prometheus.NewGauge(prometheus.GaugeOpts{
	Name: "cloudevents_nats_proxy_events_in_flight",
	Help: "Number of CloudEvents currently being processed by the HTTP event handler.",
})

var once sync.Once

// Enabled reports whether the metrics endpoint is enabled by config.
func Enabled() bool {
	return config.Conf.Metrics.Enabled
}

// Register installs the Go runtime collector, the process collector and the
// application gauge into the default Prometheus registry. It is idempotent:
// safe to call from multiple call sites and test runs in one process.
func Register() {
	once.Do(func() {
		register(collectors.NewGoCollector(), "go collector")
		register(collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}), "process collector")
		register(eventsInFlight, "events-in-flight gauge")
	})
}

// register adds c to the default registry, tolerating a metric that is already
// registered (client_golang pre-registers the Go and process collectors at
// package load, and a previous Register call may have installed the gauge).
func register(c prometheus.Collector, what string) {
	if err := prometheus.Register(c); err != nil {
		var already prometheus.AlreadyRegisteredError
		if errors.As(err, &already) {
			return
		}
		log.Error().Err(err).Str("collector", what).Msg("Failed to register collector")
	}
}

// IncInFlight increments the events-in-flight gauge. Safe to call when metrics
// are disabled (the gauge simply updates an unserved metric).
func IncInFlight() {
	eventsInFlight.Inc()
}

// DecInFlight decrements the events-in-flight gauge. Pairs with IncInFlight.
func DecInFlight() {
	eventsInFlight.Dec()
}
