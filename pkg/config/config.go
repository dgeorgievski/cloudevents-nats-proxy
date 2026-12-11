package config

import (
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/rs/zerolog"
	"github.com/spf13/pflag"
	"github.com/spf13/viper"
)

type Config struct {
	Server        Server
	Nats          Nats
	Routing       Routing // NEW (issue #41)
	Notify        Notify
	Metrics       Metrics
	Authorization Authorization // NEW (issue #40)
}

// Routing configures deterministic CloudEvent→NATS route resolution
// (issue #41): first-party types derive their canonical subject from the
// type grammar; external types must carry an explicit mapping. Validated
// at boot by pkg/nats.ValidateRouting — main() fails startup on error.
type Routing struct {
	FirstParty FirstParty     `json:"firstParty"`
	Mappings   []RouteMapping `json:"mappings"`
}

// FirstParty declares the type-namespace stem(s) whose types derive
// canonical subjects. Exactly one namespace may be declared (see
// ValidateRouting): the derivation strips the namespace prefix, so
// distinct namespaces derive overlapping subject spaces.
type FirstParty struct {
	Namespaces []string `json:"namespaces"` // "."-separated stems, e.g. "io.cne"
}

// RouteMapping ties one external (non-first-party) event type to its
// canonical NATS subject. Type matching is exact — no wildcards,
// consistent with authorization externalTypes grants.
type RouteMapping struct {
	Type    string `json:"type"`
	Subject string `json:"subject"`
}

type Server struct {
	Host            string
	Port            int
	LogLevel        string
	ShutdownTimeout time.Duration
}

type Nats struct {
	Url               string
	Port              int
	ClientDefaultName string
	DumpEvents        *DumpEvents
	StreamsConfig     []StreamConfig
	ConsumersConfig   []ConsumerConfig
	Setup             Setup `json:"setup"`
}

// Setup controls boot-time NATS connection and stream/consumer self-healing.
// It is read by pkg/nats.Setup when the proxy starts.
type Setup struct {
	// FailFast makes Setup return on the first connection failure instead of
	// retrying with exponential backoff.
	FailFast bool `json:"failFast"`
	// MaxRetries is the number of retries before Setup gives up (ignored when
	// FailFast is set).
	MaxRetries int `json:"maxRetries"`
	// RetryPause is the base pause between retries; it doubles each attempt.
	RetryPause time.Duration `json:"retryPause"`
	// PublishAsyncMaxPending bounds the JetStream async publish pending buffer
	// (number of outstanding async publishes). When full, PublishAsync returns
	// an error surfaced loudly instead of the buffer growing unbounded. Zero
	// uses the default.
	PublishAsyncMaxPending int `json:"publishAsyncMaxPending"`
}

// used in testing of events.
// If enabled events are dumped to stdout
type DumpEvents struct {
	PrintReqFields bool // print type and source
}

type StreamConfig struct {
	Name              string
	Description       string
	Subjects          []string
	Retention         string
	Discard           string
	MaxConsumers      int
	MaxMsgs           int64
	MaxBytes          int64
	MaxAge            time.Duration
	MaxMsgsPerSubject int64
	MaxMsgSize        int32
	Storage           string
	Rplicas           int
	NoAck             bool
	Duplicates        time.Duration
	Placement         *nats.Placement
	DenyDelete        bool
	DenyPurge         bool
	AllowRollup       bool
	AllowDirect       bool
}

type ConsumerConfig struct {
	Name            string
	Stream          string
	Description     string
	FilterSubject   string
	DeliverSubject  string
	DeliverGroup    string
	DeliverPolicy   string
	AckPolicy       string
	AckWait         time.Duration
	ReplayPolicy    string
	Heartbeat       time.Duration
	FlowControl     bool
	MaxDeliver      int
	MaxAckPending   int
	SampleFrequency string
}

// Metrics controls the Prometheus /metrics endpoint.
// Enabled defaults to true; setting it to false mounts no /metrics route.
type Metrics struct {
	Enabled bool `json:"enabled"`
}

// Authorization controls producer identity verification and grant enforcement
// on POST /api/v1/event. Enabled defaults to true (pflag): with enforcement
// on, every ingest request must present a Kubernetes service-account token
// that resolves via the TokenReview API to a principal whose grants cover the
// event's source and type. Enabled=false disables identity and grant checks
// (dev/cluster-less use only); the route-coverage gate keeps running.
type Authorization struct {
	Enabled     bool            `json:"enabled"`
	TokenReview TokenReview     `json:"tokenReview"`
	Producers   []ProducerGrant `json:"producers"`
}

// TokenReview tunes the Kubernetes TokenReview verifier.
type TokenReview struct {
	Audience        string        `json:"audience"`        // default "cloudevents-nats-proxy"
	Timeout         time.Duration `json:"timeout"`         // default 5s
	CacheTTL        time.Duration `json:"cacheTTL"`        // default 5m, capped by token exp
	CacheMaxEntries int           `json:"cacheMaxEntries"` // default 1024
}

// ProducerGrant ties scopes to the verified principal(s) of one producer.
// A principal matches every entry whose ServiceAccounts list contains its
// username; grants across matching entries are UNIONED.
type ProducerGrant struct {
	Name            string   `json:"name"`            // human label for logs
	ServiceAccounts []string `json:"serviceAccounts"` // exact principal usernames
	Sources         []string `json:"sources"`         // source scopes ("/"-separated)
	TypeNamespaces  []string `json:"typeNamespaces"`  // first-party namespaces (".":-separated)
	ExternalTypes   []string `json:"externalTypes"`   // explicitly mapped external types (exact)
}

type Notify struct {
	AppName             string        `json:"appName"`
	ErrURL              string        `json:"errUrl"`
	Timeout             time.Duration `json:"timeout"`
	RetryCount          int           `json:"retryCount"`
	RetryMaxTime        time.Duration `json:"retryMaxTime"`
	MaxIdleConns        int           `json:"maxIdleConns"`
	MaxIdleConnsPerHost int           `json:"maxIdleConnsPerHost"`
	IdleConnTimeout     time.Duration `json:"idleConnTimeout"`
	QueueSize           int           `json:"queueSize"`
	PoolSize            int           `json:"poolSize"`
}

var (
	log  zerolog.Logger
	Conf Config
)

func init() {
	output := os.Stdout
	zerolog.CallerMarshalFunc = func(pc uintptr, file string, line int) string {
		short := file
		for i := len(file) - 1; i > 0; i-- {
			if file[i] == '/' {
				short = file[i+1:]
				break
			}
		}
		file = short
		return file + ":" + strconv.Itoa(line)
	}

	log = zerolog.New(output).
		With().
		Str("pkg", "config").
		Timestamp().
		Caller().
		Logger()

	log.Info().Msg("Parsing config file and input params")

	// input - ENV
	// TODO - some manual value mapping due to dot delimited fields of maps
	viper.SetEnvPrefix("casa_5g")
	viper.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	viper.AutomaticEnv()

	// input - CLI flags
	pflag.Int("server.port", 8080, "Service Port. Default: 8080")
	pflag.String("server.logLevel", "debug", "Set global log level - info | debug. Default: debug")
	pflag.Duration("server.shutdownTimeout", 10*time.Second, "Graceful shutdown timeout for HTTP server stop and NATS drain. Default: 10s")
	pflag.Bool("metrics.enabled", true, "Expose Prometheus /metrics endpoint. Default: true")
	pflag.Bool("authorization.enabled", true, "Enforce producer identity and grant checks on POST /api/v1/event. Default: true")

	pflag.Parse()
	viper.BindPFlags(pflag.CommandLine)

	// input - Config file
	viper.SetConfigName("config")
	viper.SetConfigType("yaml")
	viper.AddConfigPath("./etc")
	viper.AddConfigPath("/etc/nats-events-proxy/")

	if err := viper.ReadInConfig(); err != nil {
		if _, ok := err.(viper.ConfigFileNotFoundError); ok {
			log.
				Err(err).
				Msg("Config file not found")
		} else {
			log.
				Err(err).
				Str("config", viper.ConfigFileUsed()).
				Msg("Failed reading config from a file")
		}
	}

	err := viper.Unmarshal(&Conf)
	if err != nil {
		log.
			Err(err).
			Msg("Unmarshalling failed")
	}

	log.
		Info().
		Str("config", viper.ConfigFileUsed()).
		Str("host", Conf.Server.Host).
		Int("port", Conf.Server.Port).
		Dur("shutdownTimeout", Conf.Server.ShutdownTimeout).
		Str("natsUrl", Conf.Nats.Url).
		Int("natsPort", Conf.Nats.Port).
		Bool("metrics.enabled", Conf.Metrics.Enabled).
		Msg("Config loaded successfully")

}
