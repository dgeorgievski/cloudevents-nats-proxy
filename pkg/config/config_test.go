package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	cesqlparser "github.com/cloudevents/sdk-go/sql/v2/parser"
	"github.com/spf13/pflag"
	"github.com/spf13/viper"
)

// prodConfigPath points at the checked-in production config so the test exercises
// the real routing filters that init() parses at boot.
const prodConfigPath = "../../etc/config-prod.yaml"

// TestConfigLoadsRoutingFilters verifies the production config file loads and that
// every routing filter's CEL expression parses. init() parses each filter's Cel
// with cesqlparser.Parse before boot, so this mirrors the production parsing path.
func TestConfigLoadsRoutingFilters(t *testing.T) {
	v := viper.New()
	v.SetConfigFile(prodConfigPath)
	if err := v.ReadInConfig(); err != nil {
		t.Fatalf("failed to read prod config: %v", err)
	}

	var cfg Config
	if err := v.Unmarshal(&cfg); err != nil {
		t.Fatalf("failed to unmarshal prod config: %v", err)
	}

	if len(cfg.Routing.Filters) == 0 {
		t.Fatal("expected routing filters to load from config")
	}

	for _, f := range cfg.Routing.Filters {
		if f.Name == "" || f.Target == "" || f.Cel == "" {
			t.Errorf("filter %q has empty Name/Target/Cel", f.Name)
		}
		if _, err := cesqlparser.Parse(f.Cel); err != nil {
			t.Errorf("routing filter %q CEL %q failed to parse: %v", f.Name, f.Cel, err)
		}
	}
}

// TestFilterRuleJSON verifies the routing filter struct tags round-trip through
// JSON, matching the json tags used by viper's YAML unmarshalling.
func TestFilterRuleJSON(t *testing.T) {
	const src = `{"name":"t.tekton","target":"CE_TYPE","cel":"type = 't.tekton'"}`
	var f FilterRule
	if err := json.Unmarshal([]byte(src), &f); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	if f.Name != "t.tekton" || f.Target != "CE_TYPE" || f.Cel != "type = 't.tekton'" {
		t.Errorf("unexpected filter: %+v", f)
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

// devConfigPath points at the checked-in development config so the test
// exercises the real durations, stream/consumer fields and placement that
// init() loads at boot.
const devConfigPath = "../../etc/config-dev.yaml"

// TestConfigUnmarshalDevFile verifies the dev config unmarshals into Config:
// durations flow through viper -> mapstructure as time.Duration (highest-value
// assertion), and placement/stream/consumer fields land in the right places.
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

	if len(cfg.Routing.Filters) != 4 {
		t.Fatalf("expected 4 routing filters, got %d", len(cfg.Routing.Filters))
	}
	if cfg.Routing.Filters[0].Name != "healthcat.tekton" {
		t.Errorf("expected first filter name healthcat.tekton, got %q", cfg.Routing.Filters[0].Name)
	}

	if cfg.Nats.Stream != "TEKTON" {
		t.Errorf("expected Nats.Stream TEKTON, got %q", cfg.Nats.Stream)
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
	if s.Placement == nil {
		t.Error("expected StreamsConfig[0].Placement to be populated")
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
}

// TestDevConfigFilterInvariants verifies the checked-in dev sample loads through
// the same viper->Config path init() uses (fresh instance; init() is not
// callable from a test) and pins the invariants issue #18 cares about:
// unique filter names and targets without stray trailing slashes.
func TestDevConfigFilterInvariants(t *testing.T) {
	v := viper.New()
	v.SetConfigFile(devConfigPath) // "../../etc/config-dev.yaml", already defined
	if err := v.ReadInConfig(); err != nil {
		t.Fatalf("failed to read dev config: %v", err)
	}
	var cfg Config
	if err := v.Unmarshal(&cfg); err != nil {
		t.Fatalf("failed to unmarshal dev config: %v", err)
	}

	seen := map[string]bool{}
	for _, f := range cfg.Routing.Filters {
		if f.Name == "" || f.Target == "" || f.Cel == "" {
			t.Errorf("filter %+v has empty Name/Target/Cel", f)
		}
		if seen[f.Name] {
			t.Errorf("duplicate routing filter name %q", f.Name)
		}
		seen[f.Name] = true
		if strings.HasSuffix(f.Target, "/") {
			t.Errorf("filter %q target %q has a stray trailing slash", f.Name, f.Target)
		}
		if _, err := cesqlparser.Parse(f.Cel); err != nil { // mirrors boot path parseRoutingFilters
			t.Errorf("filter %q CEL %q failed to parse: %v", f.Name, f.Cel, err)
		}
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
