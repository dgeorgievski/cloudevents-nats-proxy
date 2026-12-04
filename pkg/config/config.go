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
	Server  Server
	Routing Routing `json:"routing"`
	Nats    Nats
	Notify  Notify
	Metrics Metrics
}

type Server struct {
	Host            string
	Port            int
	LogLevel        string
	ShutdownTimeout time.Duration
}

type Stream string
type Consumer string

type Nats struct {
	Url               string
	Port              int
	Stream            Stream
	Consumer          Consumer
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

type Routing struct {
	Filters []FilterRule `json:"filters"`
}

// Routing path for cloudevents
type FilterRule struct {
	Name   string `json:"name"`
	Target string `json:"target"`
	Cel    string `json:"cel,omitempty"`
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
		Int("route_filters", len(Conf.Routing.Filters)).
		Bool("metrics.enabled", Conf.Metrics.Enabled).
		Msg("Config loaded successfully")

}
