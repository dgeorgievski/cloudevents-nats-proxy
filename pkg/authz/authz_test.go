package authz

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/dgeorgievski/cloudevents-nats-proxy/pkg/config"
)

// setProducers swaps the configured producer grants for the test's values and
// restores the previous list on cleanup (mirrors the snapshot/restore pattern
// the pkg/nats tests use for config.Conf.Nats.*).
func setProducers(t *testing.T, producers []config.ProducerGrant) {
	t.Helper()

	saved := config.Conf.Authorization.Producers
	config.Conf.Authorization.Producers = producers
	t.Cleanup(func() { config.Conf.Authorization.Producers = saved })
}

// setVerifier swaps the package verifier for a stub and restores the previous
// value on cleanup.
func setVerifier(t *testing.T, v Verifier) {
	t.Helper()

	saved := verifier
	verifier = v
	t.Cleanup(func() { verifier = saved })
}

// --- Segment-boundary matching (spec §3) --------------------------------------

// TestMatchScope pins the segment-boundary algorithm: matching is whole-token
// only — there is no partial-token prefix matching anywhere.
func TestMatchScope(t *testing.T) {
	cases := []struct {
		name           string
		pattern, value string
		sep            byte
		want           bool
	}{
		// Type namespaces (sep '.'): the look-alike prefix is the core
		// segment-boundary guarantee.
		{"look-alike prefix rejected", "com.example.team1.*", "com.example.team10.x", '.', false},
		{"wildcard covers deeper tokens", "com.example.team1.*", "com.example.team1.a.b.c.v1", '.', true},
		{"wildcard covers single token", "io.cne.*", "io.cne.k8s", '.', true},
		{"trailing wildcard needs one or more tokens", "io.cne.*", "io.cne", '.', false},
		{"exact pattern matches itself", "io.cne.team1", "io.cne.team1", '.', true},
		{"exact pattern rejects longer value", "io.cne.team1", "io.cne.team1.foo.v1", '.', false},
		{"exact pattern rejects look-alike extension", "io.cne.team1", "io.cne.team1x.v1", '.', false},
		{"matching is case-sensitive", "io.cne.team1.*", "IO.CNE.team1.x", '.', false},
		{"value tokens are compared whole", "io.cne.team1.*", "io.cne.team1x.y", '.', false},

		// Source scopes (sep '/').
		{"source look-alike namespace rejected", "/apis/namespaces/team1/*", "/apis/namespaces/team10/clone-build-1", '/', false},
		{"source wildcard covers", "/apis/namespaces/team1/*", "/apis/namespaces/team1/clone-build-1", '/', true},
		{"source wildcard needs one token", "/apis/namespaces/team1/*", "/apis/namespaces/team1", '/', false},
		{"exact source scope", "/demo/quickstart", "/demo/quickstart", '/', true},
		{"source scope rejects different prefix", "/demo/*", "/vendor/quickstart", '/', false},

		// Empty pattern/value never match: strings.Split("", sep) yields [""],
		// which a bare "*" pattern would otherwise wrongly cover.
		{"bare wildcard rejects empty value", "*", "", '/', false},
		{"wildcard rejects empty type value", "io.cne.*", "", '.', false},
		{"empty pattern never matches", "", "io.cne.x", '.', false},
		{"wildcard rejects empty source value", "/demo/*", "", '/', false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := matchScope(tc.pattern, tc.value, tc.sep); got != tc.want {
				t.Errorf("matchScope(%q, %q, %q) = %v, want %v", tc.pattern, tc.value, string(tc.sep), got, tc.want)
			}
		})
	}
}

// --- Boot validation (spec §3) --------------------------------------------------

// TestValidate pins the misconfiguration rules Validate enforces at boot: dead
// entries, mispositioned wildcards, and wildcarded external types are rejected;
// a valid configuration passes.
func TestValidate(t *testing.T) {
	valid := config.ProducerGrant{
		Name:            "team1",
		ServiceAccounts: []string{"system:serviceaccount:app-health-5g:team1"},
		Sources:         []string{"/apis/namespaces/team1/*"},
		TypeNamespaces:  []string{"io.cne.team1.*"},
	}

	cases := []struct {
		name      string
		producer  config.ProducerGrant
		wantError bool
	}{
		{"valid entry passes", valid, false},
		{"empty serviceAccounts rejected", config.ProducerGrant{
			Name: "x", Sources: []string{"/s/*"}, TypeNamespaces: []string{"io.cne.x.*"},
		}, true},
		{"empty sources rejected", config.ProducerGrant{
			Name: "x", ServiceAccounts: []string{"sa:x"}, TypeNamespaces: []string{"io.cne.x.*"},
		}, true},
		{"entry with no type grants rejected", config.ProducerGrant{
			Name: "x", ServiceAccounts: []string{"sa:x"}, Sources: []string{"/s/*"},
		}, true},
		{"wildcard mid-pattern rejected", config.ProducerGrant{
			Name: "x", ServiceAccounts: []string{"sa:x"}, Sources: []string{"/s/*"},
			TypeNamespaces: []string{"io.cne.*.x"},
		}, true},
		{"wildcard embedded in token rejected", config.ProducerGrant{
			Name: "x", ServiceAccounts: []string{"sa:x"}, Sources: []string{"/s/*"},
			TypeNamespaces: []string{"io.cne.demo*"},
		}, true},
		{"wildcard in source mid-pattern rejected", config.ProducerGrant{
			Name: "x", ServiceAccounts: []string{"sa:x"}, Sources: []string{"/apis/*/team1/*"},
			TypeNamespaces: []string{"io.cne.x.*"},
		}, true},
		{"empty scope pattern rejected", config.ProducerGrant{
			Name: "x", ServiceAccounts: []string{"sa:x"}, Sources: []string{""},
			TypeNamespaces: []string{"io.cne.x.*"},
		}, true},
		{"externalTypes with wildcard rejected", config.ProducerGrant{
			Name: "x", ServiceAccounts: []string{"sa:x"}, Sources: []string{"/s/*"},
			ExternalTypes: []string{"com.vendor.*.v1"},
		}, true},
		{"empty externalTypes entry rejected", config.ProducerGrant{
			Name: "x", ServiceAccounts: []string{"sa:x"}, Sources: []string{"/s/*"},
			ExternalTypes: []string{""},
		}, true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			setProducers(t, []config.ProducerGrant{tc.producer})

			err := Validate()
			if tc.wantError && err == nil {
				t.Error("Validate() = nil, want error")
			}
			if !tc.wantError && err != nil {
				t.Errorf("Validate() = %v, want nil", err)
			}
		})
	}
}

// --- Grant evaluation (spec §4) ---------------------------------------------------

// TestAuthorizeEvent pins the grant decision: grants are keyed solely on the
// TokenReview-attested username; source and type are claims evaluated against
// the matched entries' scopes.
func TestAuthorizeEvent(t *testing.T) {
	setProducers(t, []config.ProducerGrant{
		{
			Name:            "team1",
			ServiceAccounts: []string{"system:serviceaccount:app-health-5g:team1-producer"},
			Sources:         []string{"/apis/namespaces/team1/*"},
			TypeNamespaces:  []string{"io.cne.team1.*"},
		},
	})

	granted := &Principal{Username: "system:serviceaccount:app-health-5g:team1-producer"}

	t.Run("granted source and type pass", func(t *testing.T) {
		if err := AuthorizeEvent(granted, "/apis/namespaces/team1/build-7", "io.cne.team1.commit.v1"); err != nil {
			t.Errorf("AuthorizeEvent(granted) = %v, want nil", err)
		}
	})

	t.Run("principal without an entry is forbidden", func(t *testing.T) {
		err := AuthorizeEvent(&Principal{Username: "system:serviceaccount:app-health-5g:stranger"},
			"/apis/namespaces/team1/build-7", "io.cne.team1.commit.v1")
		if !errors.Is(err, ErrForbidden) {
			t.Fatalf("stranger principal: got %v, want ErrForbidden", err)
		}
		if !strings.Contains(err.Error(), "no configured grants") {
			t.Errorf("error message must distinguish the no-entry outcome, got %q", err.Error())
		}
	})

	t.Run("out-of-scope source is forbidden", func(t *testing.T) {
		err := AuthorizeEvent(granted, "/apis/namespaces/team2/build-7", "io.cne.team1.commit.v1")
		if !errors.Is(err, ErrForbidden) {
			t.Fatalf("out-of-scope source: got %v, want ErrForbidden", err)
		}
		if !strings.Contains(err.Error(), "source scopes") {
			t.Errorf("error message must distinguish the source outcome, got %q", err.Error())
		}
	})

	t.Run("look-alike source scope is rejected", func(t *testing.T) {
		// Segment boundary: /apis/namespaces/team1/* must not cover team10.
		err := AuthorizeEvent(granted, "/apis/namespaces/team10/clone-build-1", "io.cne.team1.commit.v1")
		if !errors.Is(err, ErrForbidden) {
			t.Fatalf("look-alike source: got %v, want ErrForbidden", err)
		}
	})

	t.Run("foreign type namespace is forbidden", func(t *testing.T) {
		err := AuthorizeEvent(granted, "/apis/namespaces/team1/build-7", "io.cne.team2.brand-new.v1")
		if !errors.Is(err, ErrForbidden) {
			t.Fatalf("foreign namespace: got %v, want ErrForbidden", err)
		}
		if !strings.Contains(err.Error(), "not granted") {
			t.Errorf("error message must distinguish the type outcome, got %q", err.Error())
		}
	})

	t.Run("nil principal is forbidden", func(t *testing.T) {
		if err := AuthorizeEvent(nil, "/s", "io.cne.team1.commit.v1"); !errors.Is(err, ErrForbidden) {
			t.Errorf("nil principal: got %v, want ErrForbidden", err)
		}
	})
}

// TestAuthorizeEventExternalTypes pins the external-type mapping: exact string
// match only; an unmapped external type is forbidden.
func TestAuthorizeEventExternalTypes(t *testing.T) {
	setProducers(t, []config.ProducerGrant{
		{
			Name:            "vendor",
			ServiceAccounts: []string{"system:serviceaccount:app-health-5g:vendor-producer"},
			Sources:         []string{"/vendor/*"},
			ExternalTypes:   []string{"com.vendor.sensor.reading.v1"},
		},
	})

	principal := &Principal{Username: "system:serviceaccount:app-health-5g:vendor-producer"}

	if err := AuthorizeEvent(principal, "/vendor/gateway/eu-west", "com.vendor.sensor.reading.v1"); err != nil {
		t.Errorf("mapped external type: got %v, want nil", err)
	}

	err := AuthorizeEvent(principal, "/vendor/gateway/eu-west", "com.vendor.sensor.writing.v1")
	if !errors.Is(err, ErrForbidden) {
		t.Errorf("unmapped external type: got %v, want ErrForbidden", err)
	}
}

// TestAuthorizeEventUnion pins the union semantics: a principal matching
// several entries may use the union of their scopes.
func TestAuthorizeEventUnion(t *testing.T) {
	sa := "system:serviceaccount:app-health-5g:multi"
	setProducers(t, []config.ProducerGrant{
		{
			Name:            "entry-a",
			ServiceAccounts: []string{sa},
			Sources:         []string{"/alpha/*"},
			TypeNamespaces:  []string{"io.cne.alpha.*"},
		},
		{
			Name:            "entry-b",
			ServiceAccounts: []string{sa},
			Sources:         []string{"/beta/*"},
			TypeNamespaces:  []string{"io.cne.beta.*"},
		},
	})

	principal := &Principal{Username: sa}

	// Source from entry-a, type from entry-b: the union must authorize.
	if err := AuthorizeEvent(principal, "/beta/run-1", "io.cne.beta.result.v1"); err != nil {
		t.Errorf("union of entries: got %v, want nil", err)
	}
	if err := AuthorizeEvent(principal, "/alpha/run-1", "io.cne.alpha.result.v1"); err != nil {
		t.Errorf("entry-a scopes: got %v, want nil", err)
	}
	// Cross-claim (source from one entry's scope, type outside both) is still
	// forbidden: each claim is evaluated against the union, not waived.
	if err := AuthorizeEvent(principal, "/alpha/run-1", "io.cne.gamma.result.v1"); !errors.Is(err, ErrForbidden) {
		t.Errorf("type outside the union: got %v, want ErrForbidden", err)
	}
}

// --- Credential resolution (spec §2) ------------------------------------------------

// stubVerifier is a configurable Verifier stub for the Authenticate tests.
type stubVerifier struct {
	principal *Principal
	err       error
	calls     int
}

func (s *stubVerifier) Verify(_ context.Context, _ string) (*Principal, error) {
	s.calls++
	return s.principal, s.err
}

// TestAuthenticate pins the credential resolution contract: empty credentials
// answer ErrInvalidToken ("missing"), a nil verifier fails closed with
// ErrUnavailable, and the verifier's sentinel errors pass through unchanged.
func TestAuthenticate(t *testing.T) {
	ctx := context.Background()

	t.Run("empty token is invalid", func(t *testing.T) {
		setVerifier(t, &stubVerifier{principal: &Principal{Username: "sa:x"}})

		for _, token := range []string{"", "   "} {
			_, err := Authenticate(ctx, token)
			if !errors.Is(err, ErrInvalidToken) {
				t.Errorf("Authenticate(%q) = %v, want ErrInvalidToken", token, err)
			}
			if !strings.Contains(err.Error(), "missing") {
				t.Errorf("error must say the credential is missing, got %q", err.Error())
			}
		}
	})

	t.Run("nil verifier is unavailable", func(t *testing.T) {
		setVerifier(t, nil)

		_, err := Authenticate(ctx, "some-token")
		if !errors.Is(err, ErrUnavailable) {
			t.Errorf("Authenticate with nil verifier = %v, want ErrUnavailable", err)
		}
	})

	t.Run("verifier errors map to the right sentinel", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			err  error
			want error
		}{
			{"invalid token", fmt.Errorf("%w: expired", ErrInvalidToken), ErrInvalidToken},
			{"unavailable", fmt.Errorf("%w: api unreachable", ErrUnavailable), ErrUnavailable},
		} {
			t.Run(tc.name, func(t *testing.T) {
				setVerifier(t, &stubVerifier{err: tc.err})

				_, err := Authenticate(ctx, "some-token")
				if !errors.Is(err, tc.want) {
					t.Errorf("Authenticate = %v, want %v", err, tc.want)
				}
			})
		}
	})

	t.Run("verified principal is returned", func(t *testing.T) {
		stub := &stubVerifier{principal: &Principal{
			Username: "system:serviceaccount:app-health-5g:events-producer",
			Groups:   []string{"system:serviceaccounts", "system:authenticated"},
		}}
		setVerifier(t, stub)

		p, err := Authenticate(ctx, "producer-token")
		if err != nil {
			t.Fatalf("Authenticate = %v, want nil", err)
		}
		if p.Username != "system:serviceaccount:app-health-5g:events-producer" {
			t.Errorf("username = %q", p.Username)
		}
		if stub.calls != 1 {
			t.Errorf("verifier calls = %d, want 1", stub.calls)
		}
	})
}

// --- Setup (spec §2) ------------------------------------------------------------------

// TestSetupDisabledNoop verifies Setup is a no-op when authorization is
// disabled: it must not read in-cluster files or install a verifier.
func TestSetupDisabledNoop(t *testing.T) {
	savedEnabled := config.Conf.Authorization.Enabled
	savedVerifier := verifier
	t.Cleanup(func() {
		config.Conf.Authorization.Enabled = savedEnabled
		verifier = savedVerifier
	})

	config.Conf.Authorization.Enabled = false

	if err := Setup(); err != nil {
		t.Fatalf("Setup with authorization disabled = %v, want nil", err)
	}
}
