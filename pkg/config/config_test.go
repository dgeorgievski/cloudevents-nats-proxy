package config

import (
	"encoding/json"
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
