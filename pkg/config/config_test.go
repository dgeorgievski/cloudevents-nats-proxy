package config

import (
	"encoding/json"
	"testing"

	cesqlparser "github.com/cloudevents/sdk-go/sql/v2/parser"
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
