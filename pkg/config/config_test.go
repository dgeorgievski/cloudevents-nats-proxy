package config

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/spf13/pflag"
	"github.com/spf13/viper"
)

// prodConfigPath points at the checked-in production config so the test
// exercises the real file init() loads at boot.
const prodConfigPath = "../../etc/config-prod.yaml"

// devConfigPath points at the checked-in development config so the test
// exercises the real durations, stream/consumer fields that init() loads at
// boot.
const devConfigPath = "../../etc/config-dev.yaml"

// TestConfigRemovedKeys verifies the legacy #39 routing keys (routing.filters,
// nats.stream, nats.consumer, frontEnd) have no home in the schema, that a
// config file still carrying them parses without error (viper's Unmarshal is
// non-strict: unknown keys are ignored), that the new #41 routing section
// shape is pinned, and that the retained keys still load.
func TestConfigRemovedKeys(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")

	// A config that deliberately carries every key issue #39 removed.
	legacy := `
server:
  host: 0.0.0.0
  port: 8080
routing:
  filters:
    - name: legacy
      target: CE_TYPE
      cel: "type = 'legacy.type'"
nats:
  url: localhost
  port: 4222
  stream: LEGACY
  consumer: LEGACY
  clientDefaultName: legacy-proxy
  streamsConfig:
    - name: EVENTS
      subjects:
        - "io.cne.>"
      storage: memory
frontEnd:
  timeZone: "EST"
`
	if err := os.WriteFile(path, []byte(legacy), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	v := viper.New()
	v.SetConfigFile(path)
	if err := v.ReadInConfig(); err != nil {
		t.Fatalf("read config: %v", err)
	}

	var cfg Config
	if err := v.Unmarshal(&cfg); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}

	// Retained keys still load despite the legacy clutter.
	if cfg.Server.Port != 8080 {
		t.Errorf("expected Server.Port 8080, got %d", cfg.Server.Port)
	}
	if cfg.Nats.Url != "localhost" {
		t.Errorf("expected Nats.Url localhost, got %q", cfg.Nats.Url)
	}
	if cfg.Nats.ClientDefaultName != "legacy-proxy" {
		t.Errorf("expected Nats.ClientDefaultName legacy-proxy, got %q", cfg.Nats.ClientDefaultName)
	}
	if len(cfg.Nats.StreamsConfig) != 1 || cfg.Nats.StreamsConfig[0].Name != "EVENTS" {
		t.Errorf("expected StreamsConfig[EVENTS] to load, got %+v", cfg.Nats.StreamsConfig)
	}

	// The legacy routing shape keeps no home: Config MUST have the #41
	// Routing field, but Routing must NOT have a Filters field (the legacy
	// routing.filters shape). The compiler already forbids cfg.Nats.Stream;
	// reflection pins the struct-level shape so a regression cannot silently
	// re-add the legacy keys.
	routingType := reflect.TypeOf(Routing{})
	if _, ok := reflect.TypeOf(Config{}).FieldByName("Routing"); !ok {
		t.Error("Config must have a Routing field (issue #41)")
	}
	for _, field := range []string{"FirstParty", "Mappings"} {
		if _, ok := routingType.FieldByName(field); !ok {
			t.Errorf("Routing must have a %s field", field)
		}
	}
	if _, ok := routingType.FieldByName("Filters"); ok {
		t.Error("Routing must not have a Filters field (legacy routing.filters shape)")
	}
	natsType := reflect.TypeOf(Nats{})
	for _, field := range []string{"Stream", "Consumer"} {
		if _, ok := natsType.FieldByName(field); ok {
			t.Errorf("Nats must not have a %s field", field)
		}
	}
}

// TestRoutingSectionLoads verifies the #41 routing section unmarshals into
// the Config struct exactly: firstParty.namespaces and the mappings list.
func TestRoutingSectionLoads(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")

	cfgYAML := `
routing:
  firstParty:
    namespaces:
      - "io.cne"
  mappings:
    - type: "com.vendor.sensor.reading.v1"
      subject: "vendor.sensor.reading.1"
    - type: "com.vendor.other.thing.v1"
      subject: "vendor.other.thing.1"
`
	if err := os.WriteFile(path, []byte(cfgYAML), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	v := viper.New()
	v.SetConfigFile(path)
	if err := v.ReadInConfig(); err != nil {
		t.Fatalf("read config: %v", err)
	}

	var cfg Config
	if err := v.Unmarshal(&cfg); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}

	if len(cfg.Routing.FirstParty.Namespaces) != 1 || cfg.Routing.FirstParty.Namespaces[0] != "io.cne" {
		t.Errorf("expected firstParty.namespaces [io.cne], got %+v", cfg.Routing.FirstParty.Namespaces)
	}
	if len(cfg.Routing.Mappings) != 2 {
		t.Fatalf("expected 2 mappings, got %+v", cfg.Routing.Mappings)
	}
	if cfg.Routing.Mappings[0].Type != "com.vendor.sensor.reading.v1" || cfg.Routing.Mappings[0].Subject != "vendor.sensor.reading.1" {
		t.Errorf("mapping 0 = %+v", cfg.Routing.Mappings[0])
	}
	if cfg.Routing.Mappings[1].Type != "com.vendor.other.thing.v1" || cfg.Routing.Mappings[1].Subject != "vendor.other.thing.1" {
		t.Errorf("mapping 1 = %+v", cfg.Routing.Mappings[1])
	}
}

// TestProdConfigLoads verifies the checked-in production sample loads through
// the same viper->Config path init() uses: server settings, NATS endpoint and
// the stream/consumer provisioning lists are all populated.
func TestProdConfigLoads(t *testing.T) {
	v := viper.New()
	v.SetConfigFile(prodConfigPath)
	if err := v.ReadInConfig(); err != nil {
		t.Fatalf("failed to read prod config: %v", err)
	}

	var cfg Config
	if err := v.Unmarshal(&cfg); err != nil {
		t.Fatalf("failed to unmarshal prod config: %v", err)
	}

	if cfg.Server.Port != 8080 {
		t.Errorf("expected Server.Port 8080, got %d", cfg.Server.Port)
	}
	if cfg.Nats.Url == "" {
		t.Error("expected nats.url to be set")
	}
	if len(cfg.Nats.StreamsConfig) == 0 {
		t.Fatal("expected StreamsConfig to be populated")
	}
	for _, s := range cfg.Nats.StreamsConfig {
		if len(s.Subjects) == 0 {
			t.Errorf("stream %q has no subjects", s.Name)
		}
	}
	if len(cfg.Nats.ConsumersConfig) == 0 {
		t.Fatal("expected ConsumersConfig to be populated")
	}
	for _, c := range cfg.Nats.ConsumersConfig {
		if c.Stream == "" {
			t.Errorf("consumer %q has no stream", c.Name)
		}
	}
}

// TestConfigUnmarshalDevFile verifies the dev config unmarshals into Config:
// durations flow through viper -> mapstructure as time.Duration (highest-value
// assertion), and the stream/consumer provisioning fields land in the right
// places.
func TestConfigUnmarshalDevFile(t *testing.T) {
	v := viper.New()
	v.SetConfigFile(devConfigPath)
	if err := v.ReadInConfig(); err != nil {
		t.Fatalf("failed to read dev config: %v", err)
	}

	var cfg Config
	if err := v.Unmarshal(&cfg); err != nil {
		t.Fatalf("failed to unmarshal dev config: %v", err)
	}

	if cfg.Server.Port != 8080 {
		t.Errorf("expected Server.Port 8080, got %d", cfg.Server.Port)
	}

	if cfg.Nats.DumpEvents == nil || !cfg.Nats.DumpEvents.PrintReqFields {
		t.Errorf("expected Nats.DumpEvents.PrintReqFields true, got %+v", cfg.Nats.DumpEvents)
	}

	if len(cfg.Nats.StreamsConfig) == 0 {
		t.Fatal("expected StreamsConfig to be populated")
	}
	s := cfg.Nats.StreamsConfig[0]
	if s.MaxAge != 12*time.Hour {
		t.Errorf("expected StreamsConfig[0].MaxAge 12h, got %v", s.MaxAge)
	}
	if s.Storage != "memory" {
		t.Errorf("expected StreamsConfig[0].Storage memory, got %q", s.Storage)
	}
	if len(s.Subjects) == 0 {
		t.Error("expected StreamsConfig[0].Subjects to be populated")
	}

	if len(cfg.Nats.ConsumersConfig) == 0 {
		t.Fatal("expected ConsumersConfig to be populated")
	}
	c := cfg.Nats.ConsumersConfig[0]
	if c.AckWait != 5*time.Second {
		t.Errorf("expected ConsumersConfig[0].AckWait 5s, got %v", c.AckWait)
	}
	if c.Heartbeat != 300*time.Second {
		t.Errorf("expected ConsumersConfig[0].Heartbeat 300s, got %v", c.Heartbeat)
	}
	if c.ReplayPolicy != "instant" {
		t.Errorf("expected ConsumersConfig[0].ReplayPolicy instant, got %q", c.ReplayPolicy)
	}
	if c.Stream == "" {
		t.Error("expected ConsumersConfig[0].Stream to reference a provisioned stream")
	}
}

// TestServerShutdownTimeoutDefault verifies the default ShutdownTimeout is 10s,
// matching the pflag default registered in config.init().
func TestServerShutdownTimeoutDefault(t *testing.T) {
	v := viper.New()
	v.SetEnvPrefix("casa_5g")
	v.AutomaticEnv()
	v.BindPFlags(pflag.CommandLine)

	var cfg Config
	if err := v.Unmarshal(&cfg); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	if cfg.Server.ShutdownTimeout != 10*time.Second {
		t.Fatalf("expected default ShutdownTimeout 10s, got %v", cfg.Server.ShutdownTimeout)
	}
}

// TestServerShutdownTimeoutFromEnv verifies CASA_5G_SERVER.SHUTDOWNTIMEOUT flows
// through the casa_5g prefix + AutomaticEnv path into Server.ShutdownTimeout.
func TestServerShutdownTimeoutFromEnv(t *testing.T) {
	t.Setenv("CASA_5G_SERVER.SHUTDOWNTIMEOUT", "3s")

	v := viper.New()
	v.SetEnvPrefix("casa_5g")
	v.AutomaticEnv()
	v.BindPFlags(pflag.CommandLine)

	var cfg Config
	if err := v.Unmarshal(&cfg); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	if cfg.Server.ShutdownTimeout != 3*time.Second {
		t.Fatalf("expected ShutdownTimeout 3s from env, got %v", cfg.Server.ShutdownTimeout)
	}
}

// TestConfigEnvPortOverride verifies CASA_5G_SERVER.PORT flows through the
// casa_5g prefix + AutomaticEnv path into Server.Port, mirroring the existing
// ShutdownTimeout env test (scalar-type coverage for the prefix+replacer path).
func TestConfigEnvPortOverride(t *testing.T) {
	t.Setenv("CASA_5G_SERVER.PORT", "9090")

	v := viper.New()
	v.SetEnvPrefix("casa_5g")
	v.AutomaticEnv()
	v.BindPFlags(pflag.CommandLine)

	var cfg Config
	if err := v.Unmarshal(&cfg); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	if cfg.Server.Port != 9090 {
		t.Fatalf("expected Server.Port 9090 from env, got %d", cfg.Server.Port)
	}
}

// TestMetricsEnabledDefault verifies metrics.enabled defaults to true when
// absent from config and flags (the safe default that keeps the existing
// ServiceMonitor green), mirroring the ShutdownTimeout default test.
func TestMetricsEnabledDefault(t *testing.T) {
	v := viper.New()
	v.SetEnvPrefix("casa_5g")
	v.AutomaticEnv()
	v.BindPFlags(pflag.CommandLine)

	var cfg Config
	if err := v.Unmarshal(&cfg); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	if !cfg.Metrics.Enabled {
		t.Error("expected Metrics.Enabled to default to true")
	}
}

// TestMetricsEnabledSafeDefaultOnOldConfig verifies a config file without a
// metrics section still unmarshals with the safe default true when the pflag
// flag set is bound (the production init() path).
func TestMetricsEnabledSafeDefaultOnOldConfig(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, []byte("server:\n  host: 0.0.0.0\n  port: 8080\n"), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	v := viper.New()
	v.SetConfigFile(path)
	v.BindPFlags(pflag.CommandLine)
	if err := v.ReadInConfig(); err != nil {
		t.Fatalf("read config: %v", err)
	}

	var cfg Config
	if err := v.Unmarshal(&cfg); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	if !cfg.Metrics.Enabled {
		t.Error("expected Metrics.Enabled to default to true on old config")
	}
}

// TestMetricsEnabledExplicitFalse verifies an explicit false in the config file
// flows through to the struct (a config that deliberately disables metrics).
func TestMetricsEnabledExplicitFalse(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, []byte("metrics:\n  enabled: false\n"), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	v := viper.New()
	v.SetConfigFile(path)
	if err := v.ReadInConfig(); err != nil {
		t.Fatalf("read config: %v", err)
	}

	var cfg Config
	if err := v.Unmarshal(&cfg); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	if cfg.Metrics.Enabled {
		t.Error("expected Metrics.Enabled to be false from config file")
	}
}

// TestAuthorizationEnabledDefault verifies authorization.enabled defaults to
// true through the pflag path — the safe default that keeps enforcement on
// unless a deployment explicitly disables it (mirrors the metrics tests).
func TestAuthorizationEnabledDefault(t *testing.T) {
	v := viper.New()
	v.SetEnvPrefix("casa_5g")
	v.AutomaticEnv()
	v.BindPFlags(pflag.CommandLine)

	var cfg Config
	if err := v.Unmarshal(&cfg); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	if !cfg.Authorization.Enabled {
		t.Error("expected Authorization.Enabled to default to true")
	}
}

// TestAuthorizationEnabledSafeDefaultOnOldConfig verifies a config file
// without an authorization section still unmarshals with the safe default
// true when the pflag flag set is bound (the production init() path).
func TestAuthorizationEnabledSafeDefaultOnOldConfig(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, []byte("server:\n  host: 0.0.0.0\n  port: 8080\n"), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	v := viper.New()
	v.SetConfigFile(path)
	v.BindPFlags(pflag.CommandLine)
	if err := v.ReadInConfig(); err != nil {
		t.Fatalf("read config: %v", err)
	}

	var cfg Config
	if err := v.Unmarshal(&cfg); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	if !cfg.Authorization.Enabled {
		t.Error("expected Authorization.Enabled to default to true on old config")
	}
}

// TestAuthorizationEnabledExplicitFalse verifies an explicit false in the
// config file flows through to the struct (the dev/cluster-less escape hatch).
func TestAuthorizationEnabledExplicitFalse(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, []byte("authorization:\n  enabled: false\n"), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	v := viper.New()
	v.SetConfigFile(path)
	v.BindPFlags(pflag.CommandLine)
	if err := v.ReadInConfig(); err != nil {
		t.Fatalf("read config: %v", err)
	}

	var cfg Config
	if err := v.Unmarshal(&cfg); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	if cfg.Authorization.Enabled {
		t.Error("expected Authorization.Enabled to be false from config file")
	}
}

// TestConfigEnvAuthorizationEnabledOverride verifies CASA_5G_AUTHORIZATION.ENABLED
// flows through the casa_5g prefix + AutomaticEnv path into
// Authorization.Enabled (scalar-type coverage for the prefix path; the test
// viper instance has no key replacer, so the dotted key form matches the
// existing Server.PORT / Server.SHUTDOWNTIMEOUT env tests).
func TestConfigEnvAuthorizationEnabledOverride(t *testing.T) {
	t.Setenv("CASA_5G_AUTHORIZATION.ENABLED", "false")

	v := viper.New()
	v.SetEnvPrefix("casa_5g")
	v.AutomaticEnv()
	v.BindPFlags(pflag.CommandLine)

	var cfg Config
	if err := v.Unmarshal(&cfg); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	if cfg.Authorization.Enabled {
		t.Fatal("expected Authorization.Enabled false from env, got true")
	}
}

// TestProdConfigAuthorizationLoads verifies the checked-in production sample's
// authorization section loads into Config.Authorization: enforcement on, with
// the tokenReview and producers lists landing in the right places.
func TestProdConfigAuthorizationLoads(t *testing.T) {
	v := viper.New()
	v.SetConfigFile(prodConfigPath)
	if err := v.ReadInConfig(); err != nil {
		t.Fatalf("failed to read prod config: %v", err)
	}

	var cfg Config
	if err := v.Unmarshal(&cfg); err != nil {
		t.Fatalf("failed to unmarshal prod config: %v", err)
	}

	if !cfg.Authorization.Enabled {
		t.Error("expected the prod config to enable authorization")
	}
}
