package v1

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/dgeorgievski/cloudevents-nats-proxy/pkg/authz"
	"github.com/dgeorgievski/cloudevents-nats-proxy/pkg/config"
	tknats "github.com/dgeorgievski/cloudevents-nats-proxy/pkg/nats"
	"github.com/gin-gonic/gin"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats-server/v2/test"
	nats "github.com/nats-io/nats.go"
)

// producerPrincipal is the TokenReview-attested principal the authz tests
// authenticate as: the demo producer identity the dev overlay grants.
var producerPrincipal = &authz.Principal{
	Username: "system:serviceaccount:app-health-5g:events-producer",
	Groups:   []string{"system:serviceaccounts", "system:authenticated"},
}

// strangerPrincipal is a verified principal with no configured grants — it
// proves grants follow the attested identity, never the request claims.
var strangerPrincipal = &authz.Principal{
	Username: "system:serviceaccount:app-health-5g:stranger",
}

// demoGrant is the grant shape the dev overlay ships (spec §3): the demo
// producer may publish any /demo/* source under any io.cne.* type.
func demoGrant() config.ProducerGrant {
	return config.ProducerGrant{
		Name:            "dev-demo-producer",
		ServiceAccounts: []string{producerPrincipal.Username},
		Sources:         []string{"/demo/*", "/apis/namespaces/*", "https://ci.example.internal/pipeline/*"},
		TypeNamespaces:  []string{"io.cne.*"},
	}
}

// enableAuthorizationWith turns producer identity enforcement on with the
// given producer grants and restores the previous Authorization config on
// cleanup.
func enableAuthorizationWith(t *testing.T, producers ...config.ProducerGrant) {
	t.Helper()

	saved := config.Conf.Authorization
	config.Conf.Authorization = config.Authorization{Enabled: true, Producers: producers}
	t.Cleanup(func() { config.Conf.Authorization = saved })
}

// stubAuthenticate swaps the authenticate seam for a stub returning the given
// principal or error, and restores the real seam on cleanup.
func stubAuthenticate(t *testing.T, p *authz.Principal, err error) {
	t.Helper()

	old := authenticate
	authenticate = func(context.Context, string) (*authz.Principal, error) { return p, err }
	t.Cleanup(func() { authenticate = old })
}

// stubStreams sets the configured streams the RouteKnown gate consults and
// restores the previous value on cleanup.
func stubStreams(t *testing.T, subjects ...string) {
	t.Helper()

	saved := config.Conf.Nats.StreamsConfig
	config.Conf.Nats.StreamsConfig = []config.StreamConfig{{Name: "TEST", Subjects: subjects}}
	t.Cleanup(func() { config.Conf.Nats.StreamsConfig = saved })
}

// structuredEvent builds a structured-mode CloudEvent body with the given
// required attributes.
func structuredEvent(id, source, ceType string) string {
	return fmt.Sprintf(
		`{"specversion":"1.0","id":%q,"source":%q,"type":%q,"data":{"foo":"bar"}}`,
		id, source, ceType)
}

// binaryHeaders builds the Ce-* headers of a binary-mode request with the
// given required attributes; the body is the payload.
func binaryHeaders(id, source, ceType string) map[string]string {
	return map[string]string{
		"Ce-Specversion": "1.0",
		"Ce-Id":          id,
		"Ce-Source":      source,
		"Ce-Type":        ceType,
		"Content-Type":   "application/json",
	}
}

// producerAuth returns the headers of a request authenticated as the demo
// producer: the bearer credential (extracted by gate 1 before the stubbed
// verifier runs) merged with any extra headers.
func producerAuth(extra map[string]string) map[string]string {
	h := map[string]string{"Authorization": "Bearer producer-token"}
	for k, v := range extra {
		h[k] = v
	}
	return h
}

// errorDetailOf decodes the structured error contract from a recorder.
func errorDetailOf(t *testing.T, w *httptest.ResponseRecorder) errorResponse {
	t.Helper()

	var body errorResponse
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatalf("response is not the structured error contract: %v (body: %s)", err, w.Body.String())
	}
	return body
}

// assertHealth checks the probes stay open — identity enforcement must never
// touch /healthz.
func assertHealth(t *testing.T, r *gin.Engine) {
	t.Helper()

	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if w.Code != http.StatusOK {
		t.Errorf("/healthz during enforcement: got status %d, want 200", w.Code)
	}
}

// --- (a) Unauthenticated outcomes (spec §4) ------------------------------------------

// TestEventsHandler_Unauthenticated pins the 401/503 identity outcomes:
// missing header, non-Bearer scheme, empty token, verifier rejection and
// verifier outage. In every case nothing reaches the publish path and the
// probes stay open.
func TestEventsHandler_Unauthenticated(t *testing.T) {
	cases := []struct {
		name       string
		headers    map[string]string
		stubErr    error
		wantStatus int
		wantCode   string
	}{
		{
			name:       "missing Authorization header",
			headers:    nil,
			stubErr:    nil,
			wantStatus: http.StatusUnauthorized,
			wantCode:   codeUnauthenticated,
		},
		{
			name:       "non-Bearer scheme",
			headers:    map[string]string{"Authorization": "Basic dXNlcjpwYXNz"},
			stubErr:    nil,
			wantStatus: http.StatusUnauthorized,
			wantCode:   codeUnauthenticated,
		},
		{
			name:       "empty bearer token",
			headers:    map[string]string{"Authorization": "Bearer "},
			stubErr:    nil,
			wantStatus: http.StatusUnauthorized,
			wantCode:   codeUnauthenticated,
		},
		{
			name:       "verifier rejects the token",
			headers:    map[string]string{"Authorization": "Bearer bad-token"},
			stubErr:    fmt.Errorf("%w: expired", authz.ErrInvalidToken),
			wantStatus: http.StatusUnauthorized,
			wantCode:   codeUnauthenticated,
		},
		{
			name:       "verifier infrastructure failure is fail-closed",
			headers:    map[string]string{"Authorization": "Bearer any-token"},
			stubErr:    fmt.Errorf("%w: API server unreachable", authz.ErrUnavailable),
			wantStatus: http.StatusServiceUnavailable,
			wantCode:   codeIdentityUnavailable,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			enableAuthorizationWith(t, demoGrant())
			stubAuthenticate(t, nil, tc.stubErr)
			stubStreams(t, "events.>", "vendor.>")
			stubRouting(t, []string{"io.cne"})

			r, _ := newTestEngine()
			got := captureEvents(t)

			w := postEvent(r, []byte(validStructuredEvent), tc.headers)

			assertError(t, w, tc.wantStatus, tc.wantCode)
			if len(*got) != 0 {
				t.Errorf("unauthenticated request must not reach the publish path, got %d events", len(*got))
			}
			assertHealth(t, r)
		})
	}
}

// TestEventsHandler_IdentityGateRunsBeforeBodyCap pins the ordering guarantee:
// gate 1 runs before the body cap / GetRawData, so an unauthenticated request
// is rejected without buffering — an oversized unauthenticated body answers
// 401, never 413.
func TestEventsHandler_IdentityGateRunsBeforeBodyCap(t *testing.T) {
	enableAuthorizationWith(t, demoGrant())
	stubAuthenticate(t, nil, nil)

	r, _ := newTestEngine()
	got := captureEvents(t)

	body := bytes.Repeat([]byte("x"), maxRequestBodyBytes+1024)
	w := postEvent(r, body, map[string]string{"Content-Type": "application/cloudevents+json"})

	assertError(t, w, http.StatusUnauthorized, codeUnauthenticated)
	if len(*got) != 0 {
		t.Errorf("unauthenticated request must not reach the publish path, got %d events", len(*got))
	}
}

// --- (b) Forbidden outcomes (spec §4) ----------------------------------------------------

// TestEventsHandler_Forbidden pins the 403 grant outcomes with their
// distinguishing messages: no producer entry, source outside scopes, foreign
// type namespace, unmapped external type. In every case the publish recorder
// stays empty — rejections never touch NATS.
func TestEventsHandler_Forbidden(t *testing.T) {
	cases := []struct {
		name      string
		body      string
		producers []config.ProducerGrant
		wantMsg   string
	}{
		{
			name:      "authenticated producer with no entry",
			body:      structuredEvent("evt-1", "/demo/run-1", "io.cne.k8s.deployment-state.v1"),
			producers: nil,
			wantMsg:   "no configured grants",
		},
		{
			name:      "source outside the producer's scopes",
			body:      structuredEvent("evt-2", "/vendor/gateway-1", "io.cne.k8s.deployment-state.v1"),
			producers: []config.ProducerGrant{demoGrant()},
			wantMsg:   "source scopes",
		},
		{
			name:      "foreign type namespace",
			body:      structuredEvent("evt-3", "/demo/run-1", "com.example.telemetry.reading.v1"),
			producers: []config.ProducerGrant{demoGrant()},
			wantMsg:   "not granted",
		},
		{
			name: "unmapped external type",
			body: structuredEvent("evt-4", "/vendor/gateway-1", "com.vendor.sensor.writing.v1"),
			producers: []config.ProducerGrant{{
				Name:            "vendor",
				ServiceAccounts: []string{producerPrincipal.Username},
				Sources:         []string{"/vendor/*"},
				ExternalTypes:   []string{"com.vendor.sensor.reading.v1"},
			}},
			wantMsg: "not granted",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			enableAuthorizationWith(t, tc.producers...)
			stubAuthenticate(t, producerPrincipal, nil)
			stubStreams(t, "events.>", "vendor.>")
			stubRouting(t, []string{"io.cne"})

			r, _ := newTestEngine()
			got := captureEvents(t)

			w := postEvent(r, []byte(tc.body), producerAuth(map[string]string{"Content-Type": "application/cloudevents+json"}))

			assertError(t, w, http.StatusForbidden, codeForbidden)
			if detail := errorDetailOf(t, w); !strings.Contains(detail.Error.Message, tc.wantMsg) {
				t.Errorf("error message = %q, want it to contain %q", detail.Error.Message, tc.wantMsg)
			}
			if len(*got) != 0 {
				t.Errorf("forbidden request must not reach the publish path, got %d events", len(*got))
			}
			assertHealth(t, r)
		})
	}
}

// --- (c) Routable-but-unroutable and distinguishability (spec §4) --------------------------

// TestEventsHandler_NoRoute pins the 422 outcome: a valid, authorized event
// with no canonical destination — here an external type the producer is
// granted but no mapping covers — answers 422 no_route BEFORE any publish
// (the recorder stays empty).
func TestEventsHandler_NoRoute(t *testing.T) {
	enableAuthorizationWith(t, config.ProducerGrant{
		Name:            "vendor",
		ServiceAccounts: []string{producerPrincipal.Username},
		Sources:         []string{"/vendor/*"},
		TypeNamespaces:  []string{"com.vendor.*"},
	})
	stubAuthenticate(t, producerPrincipal, nil)
	// Streams cover the routable spaces, but no mapping exists for the
	// authorized com.vendor type — resolution fails before coverage.
	stubStreams(t, "events.>", "vendor.>")
	stubRouting(t, []string{"io.cne"})

	r, _ := newTestEngine()
	got := captureEvents(t)

	w := postEvent(r, []byte(structuredEvent("evt-1", "/vendor/gateway-1", "com.vendor.sensor.reading.v1")),
		producerAuth(map[string]string{"Content-Type": "application/cloudevents+json"}))

	assertError(t, w, http.StatusUnprocessableEntity, codeNoRoute)
	if len(*got) != 0 {
		t.Errorf("no_route must be a pre-publish rejection, got %d events", len(*got))
	}
	assertHealth(t, r)
}

// TestEventsHandler_OutcomesDistinguishable asserts the four security/routing
// outcomes are mutually distinguishable status+code pairs of the same handler:
// 401 unauthenticated, 403 forbidden, 422 no_route, 503 identity_unavailable.
func TestEventsHandler_OutcomesDistinguishable(t *testing.T) {
	// One grant shape covers an io.cne type for the producer; the vendor
	// grant covers an external type no mapping routes.
	enableAuthorizationWith(t,
		demoGrant(),
		config.ProducerGrant{
			Name:            "vendor",
			ServiceAccounts: []string{producerPrincipal.Username},
			Sources:         []string{"/vendor/*"},
			TypeNamespaces:  []string{"com.vendor.*"},
		})
	stubStreams(t, "events.>", "vendor.>")
	stubRouting(t, []string{"io.cne"})

	r, _ := newTestEngine()

	type outcome struct {
		status int
		code   string
	}
	seen := map[outcome]string{}

	record := func(name string, w *httptest.ResponseRecorder) {
		t.Helper()
		detail := errorDetailOf(t, w)
		out := outcome{w.Code, detail.Error.Code}
		if prev, dup := seen[out]; dup {
			t.Errorf("outcomes %q and %q are not distinguishable: both %d %q", prev, name, out.status, out.code)
		}
		seen[out] = name
	}

	// 401 unauthenticated: no credential.
	stubAuthenticate(t, nil, nil)
	w := postEvent(r, []byte(structuredEvent("evt-1", "/demo/run-1", "io.cne.k8s.deployment-state.v1")), nil)
	assertError(t, w, http.StatusUnauthorized, codeUnauthenticated)
	record("401", w)

	// 403 forbidden: verified identity without grants.
	stubAuthenticate(t, strangerPrincipal, nil)
	w = postEvent(r, []byte(structuredEvent("evt-2", "/demo/run-1", "io.cne.k8s.deployment-state.v1")),
		map[string]string{"Authorization": "Bearer stranger-token", "Content-Type": "application/cloudevents+json"})
	assertError(t, w, http.StatusForbidden, codeForbidden)
	record("403", w)

	// 422 no_route: authorized but unroutable.
	stubAuthenticate(t, producerPrincipal, nil)
	w = postEvent(r, []byte(structuredEvent("evt-3", "/vendor/gateway-1", "com.vendor.sensor.reading.v1")),
		map[string]string{"Authorization": "Bearer producer-token", "Content-Type": "application/cloudevents+json"})
	assertError(t, w, http.StatusUnprocessableEntity, codeNoRoute)
	record("422", w)

	// 503 identity_unavailable: verifier outage.
	stubAuthenticate(t, nil, fmt.Errorf("%w: API server unreachable", authz.ErrUnavailable))
	w = postEvent(r, []byte(structuredEvent("evt-4", "/demo/run-1", "io.cne.k8s.deployment-state.v1")),
		map[string]string{"Authorization": "Bearer producer-token", "Content-Type": "application/cloudevents+json"})
	assertError(t, w, http.StatusServiceUnavailable, codeIdentityUnavailable)
	record("503", w)

	if len(seen) != 4 {
		t.Errorf("expected 4 distinguishable outcomes, got %d: %v", len(seen), seen)
	}
}

// --- No-conferral: grants follow the identity, never the claims (spec §4) ------------------

// TestEventsHandler_AttributeSwapNoConferral pins that no combination of event
// attributes confers another producer's grants: lookup is keyed solely on the
// TokenReview-attested username. Optional-attribute mutations never change a
// verdict; binary- and structured-mode requests with identical identity+claims
// get identical verdicts; a second producer's identity presenting the first
// producer's claims is forbidden.
func TestEventsHandler_AttributeSwapNoConferral(t *testing.T) {
	enableAuthorizationWith(t, demoGrant())
	stubAuthenticate(t, producerPrincipal, nil)
	stubStreams(t, "events.>", "vendor.>")
	stubRouting(t, []string{"io.cne"})
	// Stub the publish path so the 200-verdict cases do not need a live NATS.
	captureEvents(t)

	grantedSource := "/demo/run-1"
	grantedType := "io.cne.k8s.deployment-state.v1"

	r, _ := newTestEngine()

	// Baseline: granted (source, type) → 200.
	baseline := postEvent(r, []byte(structuredEvent("evt-base", grantedSource, grantedType)),
		producerAuth(map[string]string{"Content-Type": "application/cloudevents+json"}))
	assertSuccess(t, baseline, "evt-base", "events.k8s.deployment-state.1")

	t.Run("swapping the type to a foreign namespace is forbidden", func(t *testing.T) {
		w := postEvent(r, []byte(structuredEvent("evt-1", grantedSource, "com.example.telemetry.reading.v1")),
			producerAuth(map[string]string{"Content-Type": "application/cloudevents+json"}))
		assertError(t, w, http.StatusForbidden, codeForbidden)
	})

	t.Run("swapping the source out of scope is forbidden", func(t *testing.T) {
		w := postEvent(r, []byte(structuredEvent("evt-2", "/vendor/gateway-1", grantedType)),
			producerAuth(map[string]string{"Content-Type": "application/cloudevents+json"}))
		assertError(t, w, http.StatusForbidden, codeForbidden)
	})

	t.Run("optional attribute mutations never change the verdict", func(t *testing.T) {
		variants := []string{
			// subject changed
			`{"specversion":"1.0","id":"evt-v1","source":"` + grantedSource + `","type":"` + grantedType + `","subject":"someone-else","data":{"foo":"bar"}}`,
			// id changed
			`{"specversion":"1.0","id":"a-completely-different-id","source":"` + grantedSource + `","type":"` + grantedType + `","data":{"foo":"bar"}}`,
			// time added
			`{"specversion":"1.0","id":"evt-v3","source":"` + grantedSource + `","type":"` + grantedType + `","time":"2026-12-09T14:30:00Z","data":{"foo":"bar"}}`,
			// extension added
			`{"specversion":"1.0","id":"evt-v4","source":"` + grantedSource + `","type":"` + grantedType + `","customextension":"x","data":{"foo":"bar"}}`,
			// datacontenttype and data changed
			`{"specversion":"1.0","id":"evt-v5","source":"` + grantedSource + `","type":"` + grantedType + `","datacontenttype":"application/xml","data":"<other>payload</other>"}`,
		}
		for i, body := range variants {
			w := postEvent(r, []byte(body), producerAuth(map[string]string{"Content-Type": "application/cloudevents+json"}))
			if w.Code != http.StatusOK {
				t.Errorf("variant %d: got status %d, want 200 — verdict must match the baseline (body: %s)",
					i+1, w.Code, w.Body.String())
			}
		}
	})

	t.Run("binary and structured mode with identical claims get identical verdicts", func(t *testing.T) {
		// Accepted shape in both modes.
		wStructured := postEvent(r, []byte(structuredEvent("evt-b1", grantedSource, grantedType)),
			producerAuth(map[string]string{"Content-Type": "application/cloudevents+json"}))
		wBinary := postEvent(r, []byte(`{"foo":"bar"}`), producerAuth(binaryHeaders("evt-b2", grantedSource, grantedType)))
		if wStructured.Code != http.StatusOK || wBinary.Code != http.StatusOK {
			t.Errorf("granted claims: structured=%d binary=%d, want both 200", wStructured.Code, wBinary.Code)
		}

		// Rejected shape in both modes: the foreign type is refused regardless
		// of the encoding.
		wStructuredBad := postEvent(r, []byte(structuredEvent("evt-b3", grantedSource, "com.example.telemetry.reading.v1")),
			producerAuth(map[string]string{"Content-Type": "application/cloudevents+json"}))
		wBinaryBad := postEvent(r, []byte(`{"foo":"bar"}`),
			producerAuth(binaryHeaders("evt-b4", grantedSource, "com.example.telemetry.reading.v1")))
		assertError(t, wStructuredBad, http.StatusForbidden, codeForbidden)
		assertError(t, wBinaryBad, http.StatusForbidden, codeForbidden)
	})

	t.Run("a second producer's identity cannot confer the first producer's grants", func(t *testing.T) {
		stubAuthenticate(t, strangerPrincipal, nil)

		w := postEvent(r, []byte(structuredEvent("evt-x", grantedSource, grantedType)),
			map[string]string{"Authorization": "Bearer stranger-token", "Content-Type": "application/cloudevents+json"})

		assertError(t, w, http.StatusForbidden, codeForbidden)
		detail := errorDetailOf(t, w)
		if !strings.Contains(detail.Error.Message, "no configured grants") {
			t.Errorf("error message = %q, want the no-grants distinction", detail.Error.Message)
		}
	})
}

// --- Zero-config new types (spec §5) ----------------------------------------------------------

// TestEventsHandler_ZeroConfigNewType pins the zero-config property: a
// producer under an existing type-namespace grant may introduce a
// never-before-configured type with no config edit, no grant change and no
// redeployment — it lands on its derived canonical subject — while the same
// producer outside its namespace is refused.
func TestEventsHandler_ZeroConfigNewType(t *testing.T) {
	enableAuthorizationWith(t, config.ProducerGrant{
		Name:            "team1",
		ServiceAccounts: []string{producerPrincipal.Username},
		Sources:         []string{"/demo/*"},
		TypeNamespaces:  []string{"io.cne.team1.*"},
	})
	stubAuthenticate(t, producerPrincipal, nil)
	stubStreams(t, "events.>")
	stubRouting(t, []string{"io.cne"})

	r, _ := newTestEngine()
	got := captureEvents(t)

	// First submission: a type within the granted namespace.
	w1 := postEvent(r, []byte(structuredEvent("evt-1", "/demo/run-1", "io.cne.team1.event.one.v1")),
		producerAuth(map[string]string{"Content-Type": "application/cloudevents+json"}))
	assertSuccess(t, w1, "evt-1", "events.team1.event.one.1")

	// Second submission: a NEVER-before-configured type. Config and grants are
	// byte-identical between the two calls (nothing was edited in between).
	w2 := postEvent(r, []byte(structuredEvent("evt-2", "/demo/run-1", "io.cne.team1.brand-new-event.v1")),
		producerAuth(map[string]string{"Content-Type": "application/cloudevents+json"}))
	assertSuccess(t, w2, "evt-2", "events.team1.brand-new-event.1")

	// The same producer outside its namespace is refused.
	w3 := postEvent(r, []byte(structuredEvent("evt-3", "/demo/run-1", "io.cne.team2.brand-new-event.v1")),
		producerAuth(map[string]string{"Content-Type": "application/cloudevents+json"}))
	assertError(t, w3, http.StatusForbidden, codeForbidden)

	if len(*got) != 2 {
		t.Fatalf("expected exactly 2 published events, got %d", len(*got))
	}
	if (*got)[1].event.Type() != "io.cne.team1.brand-new-event.v1" {
		t.Errorf("published event type = %q, want the new type verbatim", (*got)[1].event.Type())
	}
	if (*got)[1].subject != "events.team1.brand-new-event.1" {
		t.Errorf("published subject = %q, want the derived subject of the new type", (*got)[1].subject)
	}
}

// TestEventsHandler_ExternalTypeRouting pins the external-type routing
// outcomes at the handler level: a producer granted an external type WITH a
// mapping publishes exactly once to the configured subject; the same
// producer with the type UNMAPPED answers 422 no_route with zero publishes —
// the issue's "otherwise passes validation and authorization" case.
func TestEventsHandler_ExternalTypeRouting(t *testing.T) {
	vendorGrant := config.ProducerGrant{
		Name:            "vendor",
		ServiceAccounts: []string{producerPrincipal.Username},
		Sources:         []string{"/vendor/*"},
		ExternalTypes:   []string{"com.vendor.sensor.reading.v1"},
	}

	t.Run("granted and mapped publishes to the configured subject", func(t *testing.T) {
		enableAuthorizationWith(t, vendorGrant)
		stubAuthenticate(t, producerPrincipal, nil)
		stubStreams(t, "events.>", "vendor.>")
		stubRouting(t, nil, config.RouteMapping{Type: "com.vendor.sensor.reading.v1", Subject: "vendor.sensor.reading.1"})

		r, _ := newTestEngine()
		got := captureEvents(t)

		w := postEvent(r, []byte(structuredEvent("evt-ext-1", "/vendor/gateway-1", "com.vendor.sensor.reading.v1")),
			producerAuth(map[string]string{"Content-Type": "application/cloudevents+json"}))
		assertSuccess(t, w, "evt-ext-1", "vendor.sensor.reading.1")
		if len(*got) != 1 {
			t.Fatalf("expected exactly 1 publish, got %d", len(*got))
		}
		if (*got)[0].subject != "vendor.sensor.reading.1" {
			t.Errorf("published subject = %q, want the configured subject", (*got)[0].subject)
		}
		if (*got)[0].event.Type() != "com.vendor.sensor.reading.v1" {
			t.Errorf("published envelope type = %q, want the original external type", (*got)[0].event.Type())
		}
	})

	t.Run("granted but unmapped answers 422 with zero publishes", func(t *testing.T) {
		enableAuthorizationWith(t, vendorGrant)
		stubAuthenticate(t, producerPrincipal, nil)
		stubStreams(t, "events.>", "vendor.>")
		stubRouting(t, nil) // no mappings at all

		r, _ := newTestEngine()
		got := captureEvents(t)

		w := postEvent(r, []byte(structuredEvent("evt-ext-2", "/vendor/gateway-1", "com.vendor.sensor.reading.v1")),
			producerAuth(map[string]string{"Content-Type": "application/cloudevents+json"}))
		assertError(t, w, http.StatusUnprocessableEntity, codeNoRoute)
		if len(*got) != 0 {
			t.Errorf("unmapped external type must not reach the publish path, got %d events", len(*got))
		}
	})
}

// --- Integration: enforcement against embedded NATS (spec §7) -----------------------------------

// TestEventsHandler_AuthzIntegration drives the handler with enforcement on
// against an embedded JetStream server (the pattern of
// main_integration_test.go): rejected requests leave the EVENTS stream
// untouched, accepted ones are captured under their resolved canonical
// subject (derived or mapped), and the probes stay open throughout.
func TestEventsHandler_AuthzIntegration(t *testing.T) {
	opts := &server.Options{
		Host:      "127.0.0.1",
		Port:      -1,
		NoLog:     true,
		NoSigs:    true,
		JetStream: true,
		StoreDir:  t.TempDir(),
		// Pin a fixed JetStream memory/disk budget — required under -race on
		// darwin (see pkg/nats/setup_test.go for the rationale).
		JetStreamMaxMemory: 1024 * 1024 * 1024,
		JetStreamMaxStore:  1024 * 1024 * 1024,
	}
	srv := test.RunServer(opts)
	t.Cleanup(srv.Shutdown)

	addr, ok := srv.Addr().(*net.TCPAddr)
	if !ok {
		t.Fatalf("unexpected server address type %T", srv.Addr())
	}

	// Snapshot and restore every config field this test mutates (Notify
	// settings are deliberately left alone, as in main_integration_test.go).
	savedUrl := config.Conf.Nats.Url
	savedPort := config.Conf.Nats.Port
	savedClientName := config.Conf.Nats.ClientDefaultName
	savedDump := config.Conf.Nats.DumpEvents
	savedStreams := config.Conf.Nats.StreamsConfig
	savedConsumers := config.Conf.Nats.ConsumersConfig
	savedRouting := config.Conf.Routing
	t.Cleanup(func() {
		config.Conf.Nats.Url = savedUrl
		config.Conf.Nats.Port = savedPort
		config.Conf.Nats.ClientDefaultName = savedClientName
		config.Conf.Nats.DumpEvents = savedDump
		config.Conf.Nats.StreamsConfig = savedStreams
		config.Conf.Nats.ConsumersConfig = savedConsumers
		config.Conf.Routing = savedRouting
	})

	config.Conf.Nats.Url = "127.0.0.1"
	config.Conf.Nats.Port = addr.Port
	config.Conf.Nats.ClientDefaultName = "authz-integration-client"
	config.Conf.Nats.DumpEvents = nil
	config.Conf.Nats.StreamsConfig = []config.StreamConfig{
		{
			Name:     "EVENTS",
			Subjects: []string{"events.>", "vendor.>"},
			Storage:  "memory",
			Rplicas:  1,
		},
	}
	config.Conf.Nats.ConsumersConfig = nil
	// Routing stub: io.cne first-party types derive their canonical
	// subject; the vendor external type carries an explicit mapping.
	config.Conf.Routing = config.Routing{
		FirstParty: config.FirstParty{Namespaces: []string{"io.cne"}},
		Mappings: []config.RouteMapping{
			{Type: "com.vendor.sensor.reading.v1", Subject: "vendor.sensor.reading.1"},
		},
	}

	if err := tknats.Setup(context.Background(), tknats.SetupOptions{FailFast: true}); err != nil {
		t.Fatalf("nats.Setup failed: %v", err)
	}
	defer func() { tknats.Shutdown(context.Background()) }()

	r := gin.New()
	r.POST("/event", EventsHandler())
	r.GET("/healthz", func(c *gin.Context) { c.String(http.StatusOK, "OK") })
	ts := httptest.NewServer(r)
	defer ts.Close()

	probe, err := nats.Connect(srv.ClientURL(), nats.Name("authz-integration-probe"), nats.Timeout(5*time.Second))
	if err != nil {
		t.Fatalf("probe connect: %v", err)
	}
	defer probe.Close()
	pjs, err := probe.JetStream()
	if err != nil {
		t.Fatalf("probe jetstream context: %v", err)
	}

	streamMsgs := func() uint64 {
		t.Helper()
		info, err := pjs.StreamInfo("EVENTS")
		if err != nil {
			t.Fatalf("StreamInfo(EVENTS): %v", err)
		}
		return info.State.Msgs
	}

	// post sends a request and returns the response plus its raw body.
	post := func(body string, headers map[string]string) (*http.Response, string) {
		t.Helper()
		req, err := http.NewRequest(http.MethodPost, ts.URL+"/event", strings.NewReader(body))
		if err != nil {
			t.Fatalf("build request: %v", err)
		}
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("POST /event: %v", err)
		}
		defer resp.Body.Close()
		raw, err := readAll(resp)
		if err != nil {
			t.Fatalf("read response body: %v", err)
		}
		return resp, raw
	}

	// decodeError parses the structured error contract.
	decodeError := func(raw string) errorResponse {
		t.Helper()
		var body errorResponse
		if err := json.Unmarshal([]byte(raw), &body); err != nil {
			t.Fatalf("response is not the structured error contract: %v (body: %s)", err, raw)
		}
		return body
	}

	// Enforcement on with the demo grant plus a vendor grant (for the
	// authorized-but-unroutable case). The identity seam is stubbed — the
	// TokenReview API is cluster-only — while the grant path is the real one.
	enableAuthorizationWith(t,
		demoGrant(),
		config.ProducerGrant{
			Name:            "vendor",
			ServiceAccounts: []string{producerPrincipal.Username},
			Sources:         []string{"/vendor/*"},
			TypeNamespaces:  []string{"com.vendor.*"},
		})
	stubAuthenticate(t, producerPrincipal, nil)

	t.Run("unauthenticated request is rejected and JetStream is untouched", func(t *testing.T) {
		before := streamMsgs()

		resp, raw := post(structuredEvent("authz-unauth-1", "/demo/run-1", "io.cne.integration.event.v1"), nil)
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("got HTTP %d, want 401 (body: %s)", resp.StatusCode, raw)
		}
		if detail := decodeError(raw); detail.Error.Code != codeUnauthenticated {
			t.Errorf("code = %q, want %q", detail.Error.Code, codeUnauthenticated)
		}

		if msgs := streamMsgs(); msgs != before {
			t.Errorf("EVENTS Msgs changed from %d to %d after a 401", before, msgs)
		}
	})

	t.Run("forbidden claims are rejected and JetStream is untouched", func(t *testing.T) {
		before := streamMsgs()

		rejections := []struct {
			name string
			body string
			msg  string
		}{
			{"source outside scopes",
				structuredEvent("authz-forbid-1", "/stranger/run-1", "io.cne.integration.event.v1"),
				"source scopes"},
			{"foreign type namespace",
				structuredEvent("authz-forbid-2", "/demo/run-1", "com.example.telemetry.reading.v1"),
				"not granted"},
		}
		for _, rej := range rejections {
			resp, raw := post(rej.body, producerAuth(map[string]string{"Content-Type": "application/cloudevents+json"}))
			if resp.StatusCode != http.StatusForbidden {
				t.Errorf("%s: got HTTP %d, want 403 (body: %s)", rej.name, resp.StatusCode, raw)
				continue
			}
			detail := decodeError(raw)
			if detail.Error.Code != codeForbidden {
				t.Errorf("%s: code = %q, want %q", rej.name, detail.Error.Code, codeForbidden)
			}
			if !strings.Contains(detail.Error.Message, rej.msg) {
				t.Errorf("%s: message = %q, want it to contain %q", rej.name, detail.Error.Message, rej.msg)
			}
			if msgs := streamMsgs(); msgs != before {
				t.Errorf("%s: EVENTS Msgs changed from %d to %d after a 403", rej.name, before, msgs)
			}
		}
	})

	t.Run("authorized event is published and captured under its derived subject", func(t *testing.T) {
		before := streamMsgs()
		eventType := "io.cne.integration.authz.v1"
		wantSubject := "events.integration.authz.1"
		resp, raw := post(structuredEvent("authz-ok-1", "/demo/run-1", eventType),
			producerAuth(map[string]string{"Content-Type": "application/cloudevents+json"}))
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("got HTTP %d, want 200 (body: %s)", resp.StatusCode, raw)
		}

		// Bounded poll: the publish is acked before the handler responds, but
		// poll rather than assert synchronously.
		deadline := time.Now().Add(5 * time.Second)
		for streamMsgs() <= before {
			if time.Now().After(deadline) {
				t.Fatalf("EVENTS stream did not grow past %d within 5s", before)
			}
			time.Sleep(100 * time.Millisecond)
		}

		sub, err := pjs.PullSubscribe(wantSubject, "")
		if err != nil {
			t.Fatalf("PullSubscribe(%s): %v", wantSubject, err)
		}
		fetched, err := sub.Fetch(1, nats.MaxWait(5*time.Second))
		if err != nil {
			t.Fatalf("Fetch(%s): %v", wantSubject, err)
		}
		if len(fetched) != 1 {
			t.Fatalf("expected 1 fetched message on %s, got %d", wantSubject, len(fetched))
		}
		if fetched[0].Subject != wantSubject {
			t.Errorf("fetched subject = %q, want %q", fetched[0].Subject, wantSubject)
		}
		if !strings.Contains(string(fetched[0].Data), "authz-ok-1") {
			t.Errorf("fetched payload missing event id, got: %s", fetched[0].Data)
		}
	})

	t.Run("zero-config new type routes with config untouched", func(t *testing.T) {
		// No config or grant edit happens between this submission and the
		// previous one — the type is simply new, and derivation needs no
		// per-type configuration.
		newType := "io.cne.integration.brand-new-event.v1"
		wantSubject := "events.integration.brand-new-event.1"
		resp, raw := post(structuredEvent("authz-new-1", "/demo/run-1", newType),
			producerAuth(map[string]string{"Content-Type": "application/cloudevents+json"}))
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("got HTTP %d, want 200 (body: %s)", resp.StatusCode, raw)
		}

		deadline := time.Now().Add(5 * time.Second)
		var captured bool
		for !captured {
			sub, err := pjs.PullSubscribe(wantSubject, "")
			if err != nil {
				t.Fatalf("PullSubscribe(%s): %v", wantSubject, err)
			}
			fetched, err := sub.Fetch(1, nats.MaxWait(time.Second))
			if err == nil && len(fetched) == 1 {
				captured = true
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("new type %q was not captured within 5s", newType)
			}
		}
	})

	t.Run("mapped external event publishes exactly once retaining its envelope", func(t *testing.T) {
		before := streamMsgs()

		// The vendor grant covers com.vendor.* and the routing stub maps
		// this exact external type to its configured subject.
		resp, raw := post(structuredEvent("authz-mapped-1", "/vendor/gateway-1", "com.vendor.sensor.reading.v1"),
			producerAuth(map[string]string{"Content-Type": "application/cloudevents+json"}))
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("got HTTP %d, want 200 (body: %s)", resp.StatusCode, raw)
		}

		deadline := time.Now().Add(5 * time.Second)
		for streamMsgs() < before+1 {
			if time.Now().After(deadline) {
				t.Fatalf("EVENTS stream did not grow past %d within 5s", before)
			}
			time.Sleep(100 * time.Millisecond)
		}
		// Exactly-once: the mapped publish adds exactly one message.
		if msgs := streamMsgs(); msgs != before+1 {
			t.Errorf("EVENTS Msgs = %d, want exactly %d (one publish)", msgs, before+1)
		}

		sub, err := pjs.PullSubscribe("vendor.sensor.reading.1", "")
		if err != nil {
			t.Fatalf("PullSubscribe(vendor.sensor.reading.1): %v", err)
		}
		fetched, err := sub.Fetch(1, nats.MaxWait(5*time.Second))
		if err != nil {
			t.Fatalf("Fetch(vendor.sensor.reading.1): %v", err)
		}
		if len(fetched) != 1 {
			t.Fatalf("expected 1 fetched message, got %d", len(fetched))
		}
		// The published envelope is the CloudEvent JSON as-is: the original
		// external type and source are retained.
		var envelope struct {
			Type   string `json:"type"`
			Source string `json:"source"`
			ID     string `json:"id"`
		}
		if err := json.Unmarshal(fetched[0].Data, &envelope); err != nil {
			t.Fatalf("fetched payload is not CloudEvent JSON: %v", err)
		}
		if envelope.Type != "com.vendor.sensor.reading.v1" {
			t.Errorf("envelope type = %q, want the original external type", envelope.Type)
		}
		if envelope.Source != "/vendor/gateway-1" {
			t.Errorf("envelope source = %q, want the original source", envelope.Source)
		}
		if envelope.ID != "authz-mapped-1" {
			t.Errorf("envelope id = %q, want authz-mapped-1", envelope.ID)
		}
	})

	t.Run("authorized but unmapped external type answers 422 without publishing", func(t *testing.T) {
		before := streamMsgs()

		// The vendor grant covers com.vendor.*, but this sibling type has
		// no mapping — authorized, yet unroutable.
		resp, raw := post(structuredEvent("authz-noroute-1", "/vendor/gateway-1", "com.vendor.sensor.writing.v1"),
			producerAuth(map[string]string{"Content-Type": "application/cloudevents+json"}))
		if resp.StatusCode != http.StatusUnprocessableEntity {
			t.Fatalf("got HTTP %d, want 422 (body: %s)", resp.StatusCode, raw)
		}
		if detail := decodeError(raw); detail.Error.Code != codeNoRoute {
			t.Errorf("code = %q, want %q", detail.Error.Code, codeNoRoute)
		}

		if msgs := streamMsgs(); msgs != before {
			t.Errorf("EVENTS Msgs changed from %d to %d after a 422", before, msgs)
		}
	})

	t.Run("probes stay open during enforcement", func(t *testing.T) {
		resp, err := http.Get(ts.URL + "/healthz")
		if err != nil {
			t.Fatalf("GET /healthz: %v", err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Errorf("/healthz during enforcement: got HTTP %d, want 200", resp.StatusCode)
		}
	})
}

// readAll drains an HTTP response body into a string.
func readAll(resp *http.Response) (string, error) {
	buf := new(bytes.Buffer)
	if _, err := buf.ReadFrom(resp.Body); err != nil {
		return "", err
	}
	return buf.String(), nil
}
