package authz

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"time"
)

// TokenReview tuning defaults (zero-value fallbacks, mirroring the
// nats.setup.retryPause handling in pkg/nats).
const (
	defaultAudience        = "cloudevents-nats-proxy"
	defaultTimeout         = 5 * time.Second
	defaultCacheTTL        = 5 * time.Minute
	defaultCacheMaxEntries = 1024

	// expSkew is the safety margin subtracted from a token's exp claim when
	// capping the cache TTL: a cached positive result can never outlive the
	// credential's real validity window.
	expSkew = 30 * time.Second

	// tokenReviewPath is the cluster-scoped TokenReview endpoint.
	tokenReviewPath = "/apis/authentication.k8s.io/v1/tokenreviews"

	// maxConcurrentVerifications bounds the number of in-flight TokenReview
	// API calls. Identity gate runs before body parsing and negative results
	// are never cached, so without this bound every request with a unique
	// bearer token spawns one outbound POST — unbounded goroutine/FD growth
	// and control-plane load billed to the proxy's own credential. Overflow
	// fails closed with ErrUnavailable (503 identity_unavailable).
	maxConcurrentVerifications = 64

	// maxResponseBytes caps a TokenReview response read (64 KiB); the API
	// answer is tiny, so anything larger is truncated and fails to decode —
	// ErrUnavailable, fail-closed.
	maxResponseBytes = 64 << 10
)

// TokenReviewerOptions tunes the TokenReviewer. Zero values fall back to the
// package defaults (see the *Default constants).
type TokenReviewerOptions struct {
	// APIURL is the Kubernetes API server base URL (e.g.
	// https://10.0.0.1:443 or https://kubernetes.default.svc).
	APIURL string
	// ClientToken is the proxy's own auto-mounted ServiceAccount token, sent
	// as the bearer credential of the TokenReview call. It seeds the bearer
	// until the first refresh from ClientTokenPath.
	ClientToken string
	// ClientTokenPath is the projected ServiceAccount token file. When set,
	// the bearer is re-read from this path on every cache-miss verification
	// so kubelet's ~hourly rotation is picked up without a pod restart.
	ClientTokenPath string
	// CACertPEM is the cluster CA bundle for the API server TLS
	// verification; empty falls back to the system pool.
	CACertPEM []byte
	// Audience is the audience the producer token is verified against
	// (empty -> defaultAudience).
	Audience string
	// Timeout bounds a single TokenReview call (0 -> defaultTimeout).
	Timeout time.Duration
	// CacheTTL caps how long a positive verification result is cached
	// (0 -> defaultCacheTTL), additionally capped by the token's exp claim.
	CacheTTL time.Duration
	// CacheMaxEntries bounds the cache size (0 -> defaultCacheMaxEntries).
	CacheMaxEntries int
}

// TokenReviewer verifies producer tokens against the Kubernetes TokenReview
// API, attesting the principal (status.user.username) — never a self-claimed
// header. Verification results are cached per unique token (SHA-256-keyed,
// positive-only); invalid tokens are re-checked every time so revocation is
// immediate.
type TokenReviewer struct {
	apiURL      string
	clientToken string
	audience    string
	timeout     time.Duration
	cacheTTL    time.Duration
	httpClient  *http.Client
	cache       tokenCache

	// clientTokenMu guards clientToken, which is refreshed from
	// clientTokenPath on every cache-miss verification.
	clientTokenMu sync.Mutex
	// clientTokenPath is the projected ServiceAccount token file; empty
	// disables reload and pins clientToken for the process lifetime.
	clientTokenPath string
	// verifySem bounds the number of in-flight TokenReview API calls
	// (see maxConcurrentVerifications).
	verifySem chan struct{}
}

// NewTokenReviewer builds a TokenReviewer from the given options, applying the
// package defaults for zero values and wiring the cluster CA when provided.
func NewTokenReviewer(opts TokenReviewerOptions) (*TokenReviewer, error) {
	if opts.APIURL == "" {
		return nil, fmt.Errorf("TokenReviewerOptions.APIURL must not be empty")
	}
	if opts.Audience == "" {
		opts.Audience = defaultAudience
	}
	if opts.Timeout <= 0 {
		opts.Timeout = defaultTimeout
	}
	if opts.CacheTTL <= 0 {
		opts.CacheTTL = defaultCacheTTL
	}
	if opts.CacheMaxEntries <= 0 {
		opts.CacheMaxEntries = defaultCacheMaxEntries
	}

	transport := http.DefaultTransport.(*http.Transport).Clone()
	if len(opts.CACertPEM) > 0 {
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(opts.CACertPEM) {
			return nil, fmt.Errorf("CACertPEM is not a valid PEM certificate bundle")
		}
		transport.TLSClientConfig = &tls.Config{RootCAs: pool}
	}

	// The cluster API is reached directly; never inherit the host's
	// environment proxy settings.
	transport.Proxy = nil

	return &TokenReviewer{
		apiURL:          strings.TrimRight(opts.APIURL, "/"),
		clientToken:     opts.ClientToken,
		clientTokenPath: opts.ClientTokenPath,
		audience:        opts.Audience,
		timeout:         opts.Timeout,
		cacheTTL:        opts.CacheTTL,
		httpClient:      &http.Client{Transport: transport},
		verifySem:       make(chan struct{}, maxConcurrentVerifications),
		cache: tokenCache{
			entries:    map[string]cacheEntry{},
			maxEntries: opts.CacheMaxEntries,
		},
	}, nil
}

// refreshClientToken re-reads the projected ServiceAccount token from
// clientTokenPath (no-op when the path is unset). Kubelet rotates the
// projected token roughly hourly; a reviewer that kept the boot-time token
// forever would 401 every TokenReview call after the first rotation. A failed
// or empty re-read keeps the last known token — the API response surfaces a
// truly broken credential.
func (r *TokenReviewer) refreshClientToken() {
	if r.clientTokenPath == "" {
		return
	}
	data, err := os.ReadFile(r.clientTokenPath)
	if err != nil {
		return
	}
	token := strings.TrimSpace(string(data))
	if token == "" {
		return
	}
	r.clientTokenMu.Lock()
	r.clientToken = token
	r.clientTokenMu.Unlock()
}

// bearer returns the current proxy-side bearer credential.
func (r *TokenReviewer) bearer() string {
	r.clientTokenMu.Lock()
	defer r.clientTokenMu.Unlock()
	return r.clientToken
}

// Verify attests the presented token via the TokenReview API. A cached
// positive result short-circuits the API call; failures are never cached.
// Cache misses re-read the proxy's own ServiceAccount token (rotation) and
// contend for the in-flight call bound; overflow fails closed.
func (r *TokenReviewer) Verify(ctx context.Context, token string) (*Principal, error) {
	if strings.TrimSpace(token) == "" {
		return nil, fmt.Errorf("%w: missing credential", ErrInvalidToken)
	}

	// The raw token is never a map key and never logged: the cache key is its
	// SHA-256 hash.
	key := cacheKey(token)
	if p, ok := r.cache.get(key); ok {
		return p, nil
	}

	principal, err := r.tokenReview(ctx, token)
	if err != nil {
		return nil, err
	}

	r.cache.set(key, principal, r.ttlFor(token))
	return principal, nil
}

// tokenReviewRequest / tokenReviewResponse mirror the wire shape of the
// authentication.k8s.io/v1 TokenReview API.
type tokenReviewRequest struct {
	APIVersion string    `json:"apiVersion"`
	Kind       string    `json:"kind"`
	Spec       tokenSpec `json:"spec"`
}

type tokenSpec struct {
	Token     string   `json:"token"`
	Audiences []string `json:"audiences"`
}

type tokenReviewResponse struct {
	Status struct {
		Authenticated bool `json:"authenticated"`
		User          struct {
			Username string   `json:"username"`
			Groups   []string `json:"groups"`
		} `json:"user"`
	} `json:"status"`
}

// tokenReview performs the API call. Failures to reach or parse the response
// are ErrUnavailable (fail-closed); an explicit authenticated:false is
// ErrInvalidToken. Only cache-miss verifications reach here, so the outbound
// call sees a freshly re-read proxy bearer and a free concurrency slot.
func (r *TokenReviewer) tokenReview(ctx context.Context, token string) (*Principal, error) {
	r.refreshClientToken()

	// Bound the in-flight TokenReview calls: the semaphore is acquired around
	// the outbound call only (cache hits never reach here) and released via
	// defer, so a slot is never held longer than the per-call timeout.
	select {
	case r.verifySem <- struct{}{}:
		defer func() { <-r.verifySem }()
	default:
		return nil, fmt.Errorf("%w: too many concurrent TokenReview verifications in flight", ErrUnavailable)
	}

	body, err := json.Marshal(tokenReviewRequest{
		APIVersion: "authentication.k8s.io/v1",
		Kind:       "TokenReview",
		Spec: tokenSpec{
			Token:     token,
			Audiences: []string{r.audience},
		},
	})
	if err != nil {
		return nil, fmt.Errorf("%w: marshal TokenReview request: %w", ErrUnavailable, err)
	}

	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.apiURL+tokenReviewPath, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("%w: build TokenReview request: %w", ErrUnavailable, err)
	}
	req.Header.Set("Content-Type", "application/json")
	if bearer := r.bearer(); bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}

	resp, err := r.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%w: TokenReview API call failed: %w", ErrUnavailable, err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if err != nil {
		return nil, fmt.Errorf("%w: read TokenReview response: %w", ErrUnavailable, err)
	}

	// The producer token rides in the request body and yields
	// authenticated:false when it is bad; a 401/403 on the call itself is
	// about the CALLER — the proxy's own ServiceAccount credential.
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return nil, fmt.Errorf("%w: TokenReview API rejected the proxy's own ServiceAccount credential (HTTP %d): the in-cluster token may be missing, expired, or rejected", ErrUnavailable, resp.StatusCode)
	}

	// The TokenReview API answers creates with 201 (and 200 on some API
	// server versions); anything else is an infrastructure failure.
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		return nil, fmt.Errorf("%w: TokenReview API returned HTTP %d", ErrUnavailable, resp.StatusCode)
	}

	var tr tokenReviewResponse
	if err := json.Unmarshal(respBody, &tr); err != nil {
		return nil, fmt.Errorf("%w: decode TokenReview response: %w", ErrUnavailable, err)
	}

	if !tr.Status.Authenticated {
		return nil, fmt.Errorf("%w: TokenReview reported the token as not authenticated", ErrInvalidToken)
	}
	if tr.Status.User.Username == "" {
		return nil, fmt.Errorf("%w: TokenReview attested no username", ErrInvalidToken)
	}

	return &Principal{
		Username: tr.Status.User.Username,
		Groups:   tr.Status.User.Groups,
	}, nil
}

// ttlFor computes the cache TTL for a token: min(cacheTTL, exp − now − skew),
// where exp is read from the JWT payload claim. The signature is never
// verified — TokenReview is the verification; the claim is used solely for
// cache eviction. A token without a decodable exp (legacy inline tokens) uses
// cacheTTL only.
func (r *TokenReviewer) ttlFor(token string) time.Duration {
	ttl := r.cacheTTL

	if exp, ok := tokenExpiry(token); ok {
		if remaining := time.Until(exp) - expSkew; remaining < ttl {
			ttl = remaining
		}
	}

	return ttl
}

// tokenExpiry decodes the exp claim of a JWT-style token (base64url payload,
// signature never verified). It reports false for anything not decodable.
func tokenExpiry(token string) (time.Time, bool) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return time.Time{}, false
	}

	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return time.Time{}, false
	}

	var claims struct {
		Exp float64 `json:"exp"`
	}
	if err := json.Unmarshal(payload, &claims); err != nil || claims.Exp <= 0 {
		return time.Time{}, false
	}

	return time.Unix(int64(claims.Exp), 0), true
}

// cacheKey returns the hex SHA-256 of the token: the raw token is never a map
// key and is never logged.
func cacheKey(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

// cacheEntry is a cached positive verification result with its absolute
// expiry.
type cacheEntry struct {
	principal *Principal
	expiresAt time.Time
}

// tokenCache is a mutex-guarded, positive-only TTL cache keyed by the
// token's SHA-256 hash. Invalid results are never stored, so revocation is
// immediate.
type tokenCache struct {
	mu         sync.Mutex
	entries    map[string]cacheEntry
	maxEntries int
}

// get returns the cached principal for key when a non-expired entry exists.
// The caller receives a shallow copy (Groups cloned) so the cache is
// mutation-proof.
func (c *tokenCache) get(key string) (*Principal, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	e, ok := c.entries[key]
	if !ok || !time.Now().Before(e.expiresAt) {
		return nil, false
	}

	return &Principal{Username: e.principal.Username, Groups: slices.Clone(e.principal.Groups)}, true
}

// set stores a positive result under key with the given TTL. A non-positive
// TTL (the token is at or past its exp−skew horizon) skips the cache. On
// insert the cache sweeps expired entries and, while still over cap, evicts
// the shortest-remaining-TTL entry (linear scan; the cap is small by design).
func (c *tokenCache) set(key string, p *Principal, ttl time.Duration) {
	if ttl <= 0 {
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	now := time.Now()
	for k, e := range c.entries {
		if !now.Before(e.expiresAt) {
			delete(c.entries, k)
		}
	}

	for len(c.entries) >= c.maxEntries {
		var victim string
		var victimExpiry time.Time
		first := true
		for k, e := range c.entries {
			if first || e.expiresAt.Before(victimExpiry) {
				victim, victimExpiry, first = k, e.expiresAt, false
			}
		}
		if first {
			// Unreachable while len(c.entries) >= maxEntries >= 1, kept as a
			// guard so a zero cap can never loop forever.
			break
		}
		delete(c.entries, victim)
	}

	c.entries[key] = cacheEntry{principal: p, expiresAt: now.Add(ttl)}
}
