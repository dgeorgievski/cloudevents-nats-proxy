// Package authz implements producer identity verification and grant
// enforcement for the CNE ingestion contract (issue #40): a producer presents
// a Kubernetes ServiceAccount-bound token as `Authorization: Bearer <token>`;
// the proxy verifies it via the cluster's TokenReview API and consults the
// configured producer grants before any event reaches the publish path.
// Verification is stdlib-only (net/http) — no client-go, no new modules.
package authz

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/dgeorgievski/cloudevents-nats-proxy/pkg/config"
	"github.com/dgeorgievski/cloudevents-nats-proxy/pkg/logger"
	"github.com/rs/zerolog"
)

var log zerolog.Logger = logger.
	MyLogger.
	With().
	Str("pkg", "authz").
	Logger()

// Sentinel errors of the authorization layer. The HTTP layer maps them to
// distinct response codes: ErrInvalidToken -> 401 unauthenticated,
// ErrUnavailable -> 503 identity_unavailable, ErrForbidden -> 403 forbidden.
var (
	// ErrInvalidToken marks a credential the API server refused: missing,
	// malformed, expired, or not authenticated.
	ErrInvalidToken = errors.New("invalid token")
	// ErrUnavailable marks verifier infrastructure failures (API server
	// unreachable, timeout, non-2xx, missing in-cluster context). These are
	// fail-closed: the request is rejected with a retryable 503, never
	// published.
	ErrUnavailable = errors.New("identity verification unavailable")
	// ErrForbidden marks a grant rejection: the principal is verified but the
	// event's source or type falls outside its configured scopes.
	ErrForbidden = errors.New("forbidden")
)

// Principal is the API-server-attested producer identity. Username is the
// TokenReview status.user.username (e.g.
// system:serviceaccount:app-health-5g:events-producer); Groups are carried for
// logging, never grant-matched.
type Principal struct {
	Username string
	Groups   []string
}

// Verifier resolves a presented credential to its verified principal.
type Verifier interface {
	Verify(ctx context.Context, token string) (*Principal, error)
}

// verifier is the package-level verifier installed by Setup when
// authorization is enabled. A nil verifier (misuse; Setup guarantees one when
// enabled) makes Authenticate fail closed with ErrUnavailable.
var verifier Verifier

// In-cluster paths of the auto-mounted ServiceAccount credential.
const (
	inClusterTokenPath = "/var/run/secrets/kubernetes.io/serviceaccount/token"
	inClusterCAPath    = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"
)

// Setup validates the authorization configuration and installs the package
// verifier. It is a no-op when authorization.enabled is false. When enabled
// it derives the TokenReviewer options from config.Conf.Authorization plus
// the in-cluster defaults; a missing in-cluster credential is an error, so
// main() fails startup instead of silently 503-ing every request. The boot
// time read is the fail-fast check; the reviewer additionally re-reads the
// projected token on every cache-miss verification, because kubelet rotates
// it (~hourly) and a frozen boot-time bearer would 401 every TokenReview
// call after the first rotation.
func Setup() error {
	if !config.Conf.Authorization.Enabled {
		log.Info().Msg("Producer identity and grant enforcement disabled")
		return nil
	}

	if err := Validate(); err != nil {
		return fmt.Errorf("invalid authorization configuration: %w", err)
	}

	opts := TokenReviewerOptions{
		APIURL:          tokenReviewAPIURL(),
		ClientToken:     "",
		ClientTokenPath: inClusterTokenPath,
		CACertPEM:       nil,
		Audience:        config.Conf.Authorization.TokenReview.Audience,
		Timeout:         config.Conf.Authorization.TokenReview.Timeout,
		CacheTTL:        config.Conf.Authorization.TokenReview.CacheTTL,
		CacheMaxEntries: config.Conf.Authorization.TokenReview.CacheMaxEntries,
	}

	clientToken, err := os.ReadFile(inClusterTokenPath)
	if err != nil {
		return fmt.Errorf("read in-cluster service-account token %s: %w", inClusterTokenPath, err)
	}
	opts.ClientToken = strings.TrimSpace(string(clientToken))

	caCert, err := os.ReadFile(inClusterCAPath)
	if err != nil {
		return fmt.Errorf("read in-cluster CA certificate %s: %w", inClusterCAPath, err)
	}
	opts.CACertPEM = caCert

	reviewer, err := NewTokenReviewer(opts)
	if err != nil {
		return err
	}

	verifier = reviewer
	log.Info().
		Str("audience", opts.Audience).
		Str("apiURL", opts.APIURL).
		Msg("Producer identity verification enabled")

	return nil
}

// tokenReviewAPIURL derives the Kubernetes API server URL from the in-cluster
// service environment variables, falling back to the well-known internal DNS
// name when they are absent.
func tokenReviewAPIURL() string {
	host := os.Getenv("KUBERNETES_SERVICE_HOST")
	port := os.Getenv("KUBERNETES_SERVICE_PORT")
	if host == "" || port == "" {
		return "https://kubernetes.default.svc"
	}
	return "https://" + host + ":" + port
}

// Authenticate resolves a presented credential to its verified principal.
// An empty or whitespace-only credential answers ErrInvalidToken ("missing");
// a nil package verifier (misuse) answers ErrUnavailable. The verifier's own
// sentinel errors are passed through unchanged.
func Authenticate(ctx context.Context, token string) (*Principal, error) {
	if strings.TrimSpace(token) == "" {
		return nil, fmt.Errorf("%w: missing credential", ErrInvalidToken)
	}

	v := verifier
	if v == nil {
		return nil, fmt.Errorf("%w: no verifier installed", ErrUnavailable)
	}

	return v.Verify(ctx, token)
}

// AuthorizeEvent consults the configured producer grants for the verified
// principal: entries whose ServiceAccounts list contains p.Username exactly,
// with their grants UNIONED. It returns an ErrForbidden-wrapped error whose
// message distinguishes the failed claim (no entry / source / type). Lookup
// is keyed solely on the TokenReview-attested username — no event attribute
// (source, type, subject, id, time, extensions, data) selects or confers
// grants; those are claims evaluated against the principal's grants.
func AuthorizeEvent(p *Principal, source, eventType string) error {
	if p == nil {
		return fmt.Errorf("%w: no verified principal", ErrForbidden)
	}

	var matched bool
	var sources, typeNamespaces, externalTypes []string
	for _, g := range config.Conf.Authorization.Producers {
		for _, sa := range g.ServiceAccounts {
			if sa != p.Username {
				continue
			}
			matched = true
			sources = append(sources, g.Sources...)
			typeNamespaces = append(typeNamespaces, g.TypeNamespaces...)
			externalTypes = append(externalTypes, g.ExternalTypes...)
			break
		}
	}

	if !matched {
		return fmt.Errorf("%w: producer %q has no configured grants", ErrForbidden, p.Username)
	}

	sourceOK := false
	for _, scope := range sources {
		if matchScope(scope, source, '/') {
			sourceOK = true
			break
		}
	}
	if !sourceOK {
		return fmt.Errorf("%w: event source %q is outside the producer's source scopes", ErrForbidden, source)
	}

	typeOK := false
	for _, ns := range typeNamespaces {
		if matchScope(ns, eventType, '.') {
			typeOK = true
			break
		}
	}
	if !typeOK {
		for _, et := range externalTypes {
			if et == eventType {
				typeOK = true
				break
			}
		}
	}
	if !typeOK {
		return fmt.Errorf("%w: event type %q is not granted for this producer", ErrForbidden, eventType)
	}

	return nil
}

// Validate checks the configured producer grants at boot (run by Setup when
// authorization is enabled; main() fails startup on error — security config
// must not silently half-apply):
//
//  1. every producer entry needs non-empty ServiceAccounts and Sources, and at
//     least one type grant (TypeNamespaces or ExternalTypes) — an entry that
//     can never authorize anything is a misconfiguration;
//  2. every sources/typeNamespaces pattern is non-empty and may carry a "*"
//     token ONLY as the last token, alone (a "*" anywhere else — or embedded
//     in a token like "demo*" — is a config error, not a literal);
//  3. every externalTypes entry is non-empty and contains no "*" (exact-match
//     only);
//  4. no case folding, no trimming — exact matching throughout.
func Validate() error {
	for i, g := range config.Conf.Authorization.Producers {
		if len(g.ServiceAccounts) == 0 {
			return fmt.Errorf("producers[%d] (%q): serviceAccounts must not be empty", i, g.Name)
		}
		if len(g.Sources) == 0 {
			return fmt.Errorf("producers[%d] (%q): sources must not be empty", i, g.Name)
		}
		if len(g.TypeNamespaces)+len(g.ExternalTypes) == 0 {
			return fmt.Errorf("producers[%d] (%q): typeNamespaces and externalTypes must not both be empty", i, g.Name)
		}

		for _, scope := range g.Sources {
			if err := validateScopePattern(scope, '/'); err != nil {
				return fmt.Errorf("producers[%d] (%q): invalid source scope %q: %w", i, g.Name, scope, err)
			}
		}
		for _, ns := range g.TypeNamespaces {
			if err := validateScopePattern(ns, '.'); err != nil {
				return fmt.Errorf("producers[%d] (%q): invalid type namespace %q: %w", i, g.Name, ns, err)
			}
		}
		for _, et := range g.ExternalTypes {
			if et == "" {
				return fmt.Errorf("producers[%d] (%q): externalTypes entries must not be empty", i, g.Name)
			}
			if strings.Contains(et, "*") {
				return fmt.Errorf("producers[%d] (%q): externalTypes entries must not contain %q (exact match only): %q", i, g.Name, "*", et)
			}
		}
	}

	return nil
}

// validateScopePattern checks a single sources/typeNamespaces pattern: a "*"
// token is allowed only as the last token, alone.
func validateScopePattern(pattern string, sep byte) error {
	if pattern == "" {
		return errors.New("pattern must not be empty")
	}

	tokens := strings.Split(pattern, string(sep))
	for i, tok := range tokens {
		last := i == len(tokens)-1
		if strings.Contains(tok, "*") && !(last && tok == "*") {
			return fmt.Errorf("token %q is invalid: %q is only allowed as the last token, alone", tok, "*")
		}
	}

	return nil
}

// matchScope reports whether value is covered by pattern under segment
// boundary matching: tokens are compared whole (exact, case-sensitive),
// there is no partial-token prefix matching anywhere. A trailing "*" matches
// ONE OR MORE tokens beyond the stem, never zero; a pattern without a
// trailing "*" matches exactly (token-for-token, equal length). An empty
// pattern or value never matches — strings.Split("", sep) yields [""], which
// a bare "*" pattern would otherwise wrongly cover.
//
// Types use sep='.' and source scopes use sep='/'.
func matchScope(pattern, value string, sep byte) bool {
	if pattern == "" || value == "" {
		return false
	}
	p := strings.Split(pattern, string(sep))
	v := strings.Split(value, string(sep))

	if p[len(p)-1] == "*" {
		if len(v) < len(p) {
			// Trailing "*" matches one or more tokens beyond the stem, never zero.
			return false
		}
		p = p[:len(p)-1]
	} else if len(p) != len(v) {
		// An exact pattern matches token-for-token at equal length only.
		return false
	}

	for i := range p {
		if p[i] != v[i] {
			return false
		}
	}

	return true
}
