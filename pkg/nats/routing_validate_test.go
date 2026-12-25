package nats

import (
	"strings"
	"testing"

	"github.com/dgeorgievski/cloudevents-nats-proxy/pkg/config"
)

// snapshotRoutingValidation snapshots and restores the config fields
// ValidateRouting reads (routing + stream subjects).
func snapshotRoutingValidation(t *testing.T) {
	t.Helper()

	savedRouting := config.Conf.Routing
	savedStreams := config.Conf.Nats.StreamsConfig
	t.Cleanup(func() {
		config.Conf.Routing = savedRouting
		config.Conf.Nats.StreamsConfig = savedStreams
	})
}

// TestValidateRouting_Valid pins the configurations boot validation must
// accept (§6.4): a single first-party namespace; namespaces plus a
// stream-covered mapping outside the derived space; mappings-only; multiple
// mappings sharing one destination; wildcard-stream coverage; and the
// empty-streamsConfig escape (coverage check skipped).
func TestValidateRouting_Valid(t *testing.T) {
	snapshotRoutingValidation(t)

	cases := []struct {
		name    string
		routing config.Routing
		streams []config.StreamConfig
	}{
		{
			name:    "single namespace",
			routing: config.Routing{FirstParty: config.FirstParty{Namespaces: []string{"io.cne"}}},
			streams: []config.StreamConfig{{Name: "EVENTS", Subjects: []string{"events.>"}}},
		},
		{
			name: "namespace plus covered mapping",
			routing: config.Routing{
				FirstParty: config.FirstParty{Namespaces: []string{"io.cne"}},
				Mappings: []config.RouteMapping{
					{Type: "com.vendor.sensor.reading.v1", Subject: "vendor.sensor.reading.1"},
				},
			},
			streams: []config.StreamConfig{
				{Name: "EVENTS", Subjects: []string{"events.>", "vendor.>"}},
			},
		},
		{
			name: "mappings only",
			routing: config.Routing{
				Mappings: []config.RouteMapping{
					{Type: "com.vendor.a.b.c.v1", Subject: "vendor.a.b.c.1"},
				},
			},
			streams: []config.StreamConfig{{Name: "EVENTS", Subjects: []string{"vendor.>"}}},
		},
		{
			name: "shared destination allowed",
			routing: config.Routing{
				Mappings: []config.RouteMapping{
					{Type: "com.vendor.a.x.v1", Subject: "vendor.shared.1"},
					{Type: "com.vendor.b.x.v1", Subject: "vendor.shared.1"},
				},
			},
			streams: []config.StreamConfig{{Name: "EVENTS", Subjects: []string{"vendor.>"}}},
		},
		{
			name: "wildcard stream tail covers mapping",
			routing: config.Routing{
				Mappings: []config.RouteMapping{
					{Type: "com.vendor.a.b.c.v1", Subject: "vendor.a.b.c.1"},
				},
			},
			streams: []config.StreamConfig{{Name: "EVENTS", Subjects: []string{">"}}},
		},
		{
			name: "empty streams skip coverage",
			routing: config.Routing{
				Mappings: []config.RouteMapping{
					{Type: "com.vendor.a.b.c.v1", Subject: "vendor.a.b.c.1"},
				},
			},
			streams: nil,
		},
		{
			name: "bare events subject is outside events.>",
			routing: config.Routing{
				FirstParty: config.FirstParty{Namespaces: []string{"io.cne"}},
				Mappings: []config.RouteMapping{
					{Type: "com.vendor.x.y.z.v1", Subject: "events"},
				},
			},
			streams: []config.StreamConfig{{Name: "EVENTS", Subjects: []string{"events"}}},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			config.Conf.Routing = tc.routing
			config.Conf.Nats.StreamsConfig = tc.streams
			if err := ValidateRouting(); err != nil {
				t.Fatalf("ValidateRouting() = %v, want nil", err)
			}
		})
	}
}

// TestValidateRouting_Errors pins the fail-fast diagnostics (§6.4 R1–R4):
// every rejection class must produce a non-nil error naming the offending
// configuration, so main() dies with an actionable message instead of
// silently half-routing.
func TestValidateRouting_Errors(t *testing.T) {
	snapshotRoutingValidation(t)

	eventsVendorStreams := []config.StreamConfig{
		{Name: "EVENTS", Subjects: []string{"events.>", "vendor.>"}},
	}

	cases := []struct {
		name       string
		routing    config.Routing
		streams    []config.StreamConfig
		wantSubstr string
	}{
		{
			name:    "R1 empty routing",
			routing: config.Routing{},
			streams: nil,
			// A pre-#41 config file (no routing section) must fail boot
			// with an explicit message instead of rejecting every event.
			wantSubstr: "routing configuration is empty",
		},
		{
			name:       "R2 empty namespace",
			routing:    config.Routing{FirstParty: config.FirstParty{Namespaces: []string{""}}},
			streams:    nil,
			wantSubstr: "must not be empty",
		},
		{
			name:       "R2 wildcard namespace token",
			routing:    config.Routing{FirstParty: config.FirstParty{Namespaces: []string{"io.cne.*"}}},
			streams:    nil,
			wantSubstr: "not a legal NATS publish token",
		},
		{
			name:       "R2 trailing-wildcard namespace token",
			routing:    config.Routing{FirstParty: config.FirstParty{Namespaces: []string{"io.cne.>"}}},
			streams:    nil,
			wantSubstr: "not a legal NATS publish token",
		},
		{
			name:       "R2 whitespace namespace token",
			routing:    config.Routing{FirstParty: config.FirstParty{Namespaces: []string{"io cne"}}},
			streams:    nil,
			wantSubstr: "not a legal NATS publish token",
		},
		{
			name:       "R2 non-ASCII namespace token",
			routing:    config.Routing{FirstParty: config.FirstParty{Namespaces: []string{"io.cün"}}},
			streams:    nil,
			wantSubstr: "not a legal NATS publish token",
		},
		{
			name: "R2 nested namespaces subsume",
			routing: config.Routing{FirstParty: config.FirstParty{
				Namespaces: []string{"io.cne", "io.cne.k8s"},
			}},
			streams: nil,
			// io.cne.dev.sensor.reading.v1 would derive events.dev.sensor.reading.1
			// under io.cne but events.sensor.reading.1 under io.cne.k8s.
			wantSubstr: "subsumes",
		},
		{
			name: "R2 disjoint namespaces collide",
			routing: config.Routing{FirstParty: config.FirstParty{
				Namespaces: []string{"io.cne", "com.acme"},
			}},
			streams: nil,
			// <io.cne>.<d>.<e>.v<m> and <com.acme>.<d>.<e>.v<m> derive the
			// SAME subject events.<d>.<e>.<m>.
			wantSubstr: "ownership collision",
		},
		{
			name: "R3 duplicate mapping type",
			routing: config.Routing{
				Mappings: []config.RouteMapping{
					{Type: "com.vendor.a.b.c.v1", Subject: "vendor.a.b.c.1"},
					{Type: "com.vendor.a.b.c.v1", Subject: "vendor.other.1"},
				},
			},
			streams: eventsVendorStreams,
			// The diagnostic must name both indices.
			wantSubstr: "index 0",
		},
		{
			name: "R3 mapped type under namespace",
			routing: config.Routing{
				FirstParty: config.FirstParty{Namespaces: []string{"io.cne"}},
				Mappings: []config.RouteMapping{
					{Type: "io.cne.k8s.deployment-state.v1", Subject: "vendor.x.1"},
				},
			},
			streams:    eventsVendorStreams,
			wantSubstr: "conflicting ownership",
		},
		{
			name: "R3 wildcard mapping type key",
			routing: config.Routing{
				Mappings: []config.RouteMapping{
					{Type: "com.vendor.*.reading.v1", Subject: "vendor.literal.1"},
				},
			},
			streams:    eventsVendorStreams,
			wantSubstr: "not a legal NATS publish token",
		},
		{
			name: "R3 mapping type with whitespace",
			routing: config.Routing{
				Mappings: []config.RouteMapping{
					{Type: "com.vendor.sensor reading.v1", Subject: "vendor.x.1"},
				},
			},
			streams:    eventsVendorStreams,
			wantSubstr: "not a legal NATS publish token",
		},
		{
			name: "R3 short-grammar mapping type",
			routing: config.Routing{
				Mappings: []config.RouteMapping{
					{Type: "legacy-three-token", Subject: "vendor.x.1"},
				},
			},
			streams:    eventsVendorStreams,
			wantSubstr: "at least 4 dot-separated tokens",
		},
		{
			name: "R3 mapping type without version anchor",
			routing: config.Routing{
				Mappings: []config.RouteMapping{
					{Type: "com.vendor.a.b.v0", Subject: "vendor.x.1"},
				},
			},
			streams:    eventsVendorStreams,
			wantSubstr: "version token",
		},
		{
			name: "R3 subject with whitespace",
			routing: config.Routing{
				Mappings: []config.RouteMapping{
					{Type: "com.vendor.a.b.c.v1", Subject: "vendor.sensor reading.1"},
				},
			},
			streams:    eventsVendorStreams,
			wantSubstr: "not a valid literal NATS subject",
		},
		{
			name: "R3 subject with wildcard token",
			routing: config.Routing{
				Mappings: []config.RouteMapping{
					{Type: "com.vendor.a.b.c.v1", Subject: "vendor.>.x"},
				},
			},
			streams:    eventsVendorStreams,
			wantSubstr: "not a valid literal NATS subject",
		},
		{
			name: "R3 subject inside derived space",
			routing: config.Routing{
				Mappings: []config.RouteMapping{
					{Type: "com.vendor.a.b.c.v1", Subject: "events.foo.1"},
				},
			},
			streams:    eventsVendorStreams,
			wantSubstr: "derived events. subject space",
		},
		{
			name: "R3 subject outside every stream",
			routing: config.Routing{
				Mappings: []config.RouteMapping{
					{Type: "com.vendor.a.b.c.v1", Subject: "elsewhere.a.b.c.1"},
				},
			},
			streams:    eventsVendorStreams,
			wantSubstr: "outside every configured stream subject",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			config.Conf.Routing = tc.routing
			config.Conf.Nats.StreamsConfig = tc.streams
			err := ValidateRouting()
			if err == nil {
				t.Fatalf("ValidateRouting() = nil, want an error containing %q", tc.wantSubstr)
			}
			if !strings.Contains(err.Error(), tc.wantSubstr) {
				t.Errorf("ValidateRouting() error %q does not contain %q", err.Error(), tc.wantSubstr)
			}
		})
	}
}
