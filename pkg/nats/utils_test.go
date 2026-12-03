package nats

import (
	"strings"
	"testing"

	"github.com/nats-io/nats.go"
)

// converterCase pins one input to one expected output for a policy converter.
type converterCase struct {
	name  string
	input string
	want  interface{}
}

// documentedInputs returns every keyword the converter documents, paired with
// the nats constant it must produce. Uppercase variants and empty/unknown
// strings are added by the caller so each case is checked for case-sensitivity
// and documented defaults.
func retentionCases() []converterCase {
	return []converterCase{
		{"limits", "limits", nats.LimitsPolicy},
		{"interest", "interest", nats.InterestPolicy},
		{"work", "work", nats.WorkQueuePolicy},
	}
}

func discardCases() []converterCase {
	return []converterCase{
		{"old", "old", nats.DiscardOld},
		{"new", "new", nats.DiscardNew},
	}
}

func storageCases() []converterCase {
	return []converterCase{
		{"memory", "memory", nats.MemoryStorage},
		{"file", "file", nats.FileStorage},
	}
}

func deliverCases() []converterCase {
	return []converterCase{
		{"all", "all", nats.DeliverAllPolicy},
		{"new", "new", nats.DeliverNewPolicy},
		{"subject", "subject", nats.DeliverLastPerSubjectPolicy},
		{"last", "last", nats.DeliverLastPolicy},
		{"1h", "1h", nats.DeliverByStartTimePolicy},
		{"msg_sequence", "msg_sequence", nats.DeliverByStartSequencePolicy},
	}
}

func ackCases() []converterCase {
	return []converterCase{
		{"all", "all", nats.AckAllPolicy},
		{"none", "none", nats.AckNonePolicy},
		{"explicit", "explicit", nats.AckExplicitPolicy},
	}
}

func replayCases() []converterCase {
	return []converterCase{
		{"original", "original", nats.ReplayOriginalPolicy},
		{"instant", "instant", nats.ReplayInstantPolicy},
	}
}

// defaults pins the documented fallback each converter returns for inputs it
// does not recognize (empty string, unknown string, uppercase variant of a
// documented keyword). The converters are deliberately case-sensitive.
var converterDefaults = map[string]interface{}{
	"RetentionPolicy": nats.LimitsPolicy,
	"DiscardPolicy":   nats.DiscardOld,
	"StorageType":     nats.MemoryStorage,
	"DeliverPolicy":   nats.DeliverAllPolicy,
	"AckPolicy":       nats.AckAllPolicy,
	"ReplayPolicy":    nats.ReplayInstantPolicy,
}

var converters = []struct {
	name   string
	fn     func(string) interface{}
	cases  []converterCase
	uppers []string // documented keywords rendered uppercase (must NOT match)
}{
	{"RetentionPolicy", func(s string) interface{} { return RetentionPolicy(s) }, retentionCases(), []string{"LIMITS", "INTEREST", "WORK"}},
	{"DiscardPolicy", func(s string) interface{} { return DiscardPolicy(s) }, discardCases(), []string{"OLD", "NEW"}},
	{"StorageType", func(s string) interface{} { return StorageType(s) }, storageCases(), []string{"MEMORY", "FILE"}},
	{"DeliverPolicy", func(s string) interface{} { return DeliverPolicy(s) }, deliverCases(), []string{"ALL", "NEW", "SUBJECT", "LAST", "1H", "MSG_SEQUENCE"}},
	{"AckPolicy", func(s string) interface{} { return AckPolicy(s) }, ackCases(), []string{"ALL", "NONE", "EXPLICIT"}},
	{"ReplayPolicy", func(s string) interface{} { return ReplayPolicy(s) }, replayCases(), []string{"ORIGINAL", "INSTANT"}},
}

func TestPolicyConverters(t *testing.T) {
	for _, conv := range converters {
		defaultVal := converterDefaults[conv.name]

		t.Run(conv.name+" documented keywords", func(t *testing.T) {
			for _, c := range conv.cases {
				if got := conv.fn(c.input); got != c.want {
					t.Errorf("%s(%q) = %v, want %v", conv.name, c.input, got, c.want)
				}
			}
		})

		t.Run(conv.name+" documented uppercase is case-sensitive", func(t *testing.T) {
			for _, up := range conv.uppers {
				if got := conv.fn(up); got != defaultVal {
					t.Errorf("%s(%q) = %v, want documented default %v (case-sensitive)", conv.name, up, got, defaultVal)
				}
			}
		})

		t.Run(conv.name+" empty string", func(t *testing.T) {
			if got := conv.fn(""); got != defaultVal {
				t.Errorf("%s(\"\") = %v, want documented default %v", conv.name, got, defaultVal)
			}
		})

		t.Run(conv.name+" unknown string", func(t *testing.T) {
			if got := conv.fn("definitely-not-a-keyword"); got != defaultVal {
				t.Errorf("%s(unknown) = %v, want documented default %v", conv.name, got, defaultVal)
			}
		})
	}
}

// TestPrettyStructSuccess verifies struct/map values round-trip to indented,
// key-bearing JSON.
func TestPrettyStructSuccess(t *testing.T) {
	type sample struct {
		Name string `json:"name"`
		N    int    `json:"n"`
	}
	out, err := PrettyStruct(sample{Name: "tekton", N: 3})
	if err != nil {
		t.Fatalf("PrettyStruct returned error: %v", err)
	}
	if !strings.Contains(out, `"name"`) || !strings.Contains(out, "tekton") || !strings.Contains(out, `"n"`) {
		t.Errorf("expected indented JSON with keys, got: %s", out)
	}
	if !strings.Contains(out, "    ") {
		t.Errorf("expected indented output, got: %s", out)
	}

	outMap, err := PrettyStruct(map[string]int{"a": 1, "b": 2})
	if err != nil {
		t.Fatalf("PrettyStruct(map) returned error: %v", err)
	}
	if !strings.Contains(outMap, `"a"`) || !strings.Contains(outMap, `"b"`) {
		t.Errorf("expected map keys in output, got: %s", outMap)
	}
}

// TestPrettyStructMarshalError pins the error path: values json cannot marshal
// (channels are not encodable) must surface the error and yield an empty string.
func TestPrettyStructMarshalError(t *testing.T) {
	ch := make(chan int)
	out, err := PrettyStruct(ch)
	if err == nil {
		t.Fatal("expected marshal error for a channel, got nil")
	}
	if out != "" {
		t.Errorf("expected empty string on marshal error, got %q", out)
	}
}
