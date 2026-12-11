package authz

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeTokenReviewServer is a fake Kubernetes TokenReview API server: it
// counts calls, records the request's bearer credential and audiences, and
// answers with a configurable status / authentication result.
type fakeTokenReviewServer struct {
	server        *httptest.Server
	calls         atomic.Int32
	lastAuthz     string
	lastAudiences []string
	status        int
	authenticated bool
	username      string
	groups        []string
}

func newFakeTokenReviewServer(t *testing.T) *fakeTokenReviewServer {
	t.Helper()

	f := &fakeTokenReviewServer{
		status:        http.StatusCreated,
		authenticated: true,
		username:      "system:serviceaccount:app-health-5g:events-producer",
		groups:        []string{"system:serviceaccounts", "system:authenticated"},
	}
	f.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.calls.Add(1)
		f.lastAuthz = r.Header.Get("Authorization")

		var req tokenReviewRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err == nil {
			f.lastAudiences = req.Spec.Audiences
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(f.status)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status": map[string]any{
				"authenticated": f.authenticated,
				"user": map[string]any{
					"username": f.username,
					"groups":   f.groups,
				},
			},
		})
	}))
	t.Cleanup(f.server.Close)

	return f
}

// newTestReviewer builds a TokenReviewer pointed at the fake API server.
func newTestReviewer(t *testing.T, apiURL string, mutate func(*TokenReviewerOptions)) *TokenReviewer {
	t.Helper()

	opts := TokenReviewerOptions{
		APIURL:      apiURL,
		ClientToken: "cne-client-token",
		Audience:    defaultAudience,
	}
	if mutate != nil {
		mutate(&opts)
	}

	r, err := NewTokenReviewer(opts)
	if err != nil {
		t.Fatalf("NewTokenReviewer: %v", err)
	}
	return r
}

// fakeJWT builds a JWT-shaped token carrying the given exp claim. The
// signature segment is a placeholder — tokenExpiry never verifies signatures.
func fakeJWT(t *testing.T, exp int64) string {
	t.Helper()

	header := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"RS256","typ":"JWT"}`))
	payload := base64.RawURLEncoding.EncodeToString(
		[]byte(fmt.Sprintf(`{"exp":%d,"sub":"producer"}`, exp)))
	return header + "." + payload + ".c2lnbmF0dXJl"
}

// --- Verification outcomes (spec §2) -------------------------------------------------

// TestTokenReviewerVerifyAuthenticated pins the attestation path: the
// response's status.user becomes the Principal, the configured audience rides
// in the request spec, and the proxy's own client token is the bearer
// credential of the TokenReview call.
func TestTokenReviewerVerifyAuthenticated(t *testing.T) {
	api := newFakeTokenReviewServer(t)
	r := newTestReviewer(t, api.server.URL, nil)

	p, err := r.Verify(context.Background(), "producer-token")
	if err != nil {
		t.Fatalf("Verify = %v, want nil", err)
	}
	if p.Username != api.username {
		t.Errorf("username = %q, want %q", p.Username, api.username)
	}
	if len(p.Groups) != len(api.groups) {
		t.Errorf("groups = %v, want %v", p.Groups, api.groups)
	}

	if api.lastAuthz != "Bearer cne-client-token" {
		t.Errorf("TokenReview bearer = %q, want the client token", api.lastAuthz)
	}
	if len(api.lastAudiences) != 1 || api.lastAudiences[0] != defaultAudience {
		t.Errorf("TokenReview audiences = %v, want [%s]", api.lastAudiences, defaultAudience)
	}
}

// TestTokenReviewerVerifyCustomAudience pins that the configured audience (not
// a hardcoded constant) rides in the TokenReview request.
func TestTokenReviewerVerifyCustomAudience(t *testing.T) {
	api := newFakeTokenReviewServer(t)
	r := newTestReviewer(t, api.server.URL, func(o *TokenReviewerOptions) {
		o.Audience = "custom-audience"
	})

	if _, err := r.Verify(context.Background(), "producer-token"); err != nil {
		t.Fatalf("Verify = %v, want nil", err)
	}
	if len(api.lastAudiences) != 1 || api.lastAudiences[0] != "custom-audience" {
		t.Errorf("TokenReview audiences = %v, want [custom-audience]", api.lastAudiences)
	}
}

// TestTokenReviewerVerifyNotAuthenticated maps status.authenticated:false to
// ErrInvalidToken (the 401 class).
func TestTokenReviewerVerifyNotAuthenticated(t *testing.T) {
	api := newFakeTokenReviewServer(t)
	api.authenticated = false
	r := newTestReviewer(t, api.server.URL, nil)

	_, err := r.Verify(context.Background(), "producer-token")
	if !errors.Is(err, ErrInvalidToken) {
		t.Errorf("Verify with authenticated:false = %v, want ErrInvalidToken", err)
	}
}

// TestTokenReviewerVerifyServerError maps an API failure to ErrUnavailable
// (the fail-closed 503 class).
func TestTokenReviewerVerifyServerError(t *testing.T) {
	api := newFakeTokenReviewServer(t)
	api.status = http.StatusInternalServerError
	r := newTestReviewer(t, api.server.URL, nil)

	_, err := r.Verify(context.Background(), "producer-token")
	if !errors.Is(err, ErrUnavailable) {
		t.Errorf("Verify with HTTP 500 = %v, want ErrUnavailable", err)
	}
}

// TestTokenReviewerVerifyTimeout maps a client timeout to ErrUnavailable.
func TestTokenReviewerVerifyTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(300 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)

	r := newTestReviewer(t, srv.URL, func(o *TokenReviewerOptions) { o.Timeout = 50 * time.Millisecond })

	_, err := r.Verify(context.Background(), "producer-token")
	if !errors.Is(err, ErrUnavailable) {
		t.Errorf("Verify with timeout = %v, want ErrUnavailable", err)
	}
}

// TestTokenReviewerVerifyEmptyToken rejects an empty credential without any
// API call.
func TestTokenReviewerVerifyEmptyToken(t *testing.T) {
	api := newFakeTokenReviewServer(t)
	r := newTestReviewer(t, api.server.URL, nil)

	if _, err := r.Verify(context.Background(), "  "); !errors.Is(err, ErrInvalidToken) {
		t.Errorf("Verify with empty token = %v, want ErrInvalidToken", err)
	}
	if n := api.calls.Load(); n != 0 {
		t.Errorf("API calls = %d, want 0 for an empty credential", n)
	}
}

// --- Caching (spec §2) ------------------------------------------------------------------

// TestTokenReviewerCachePositive pins the cost amortization: a second Verify
// for the same token hits the cache — exactly one API call.
func TestTokenReviewerCachePositive(t *testing.T) {
	api := newFakeTokenReviewServer(t)
	r := newTestReviewer(t, api.server.URL, nil)

	for i := range 3 {
		if _, err := r.Verify(context.Background(), "producer-token"); err != nil {
			t.Fatalf("Verify #%d = %v, want nil", i+1, err)
		}
	}
	if n := api.calls.Load(); n != 1 {
		t.Errorf("API calls = %d, want 1 (positive results are cached)", n)
	}
}

// TestTokenReviewerCacheKeyedPerToken pins that the cache is keyed per unique
// token (SHA-256 of the raw token): two tokens mean two API calls.
func TestTokenReviewerCacheKeyedPerToken(t *testing.T) {
	api := newFakeTokenReviewServer(t)
	r := newTestReviewer(t, api.server.URL, nil)

	for _, token := range []string{"token-a", "token-b"} {
		if _, err := r.Verify(context.Background(), token); err != nil {
			t.Fatalf("Verify(%q) = %v", token, err)
		}
	}
	if n := api.calls.Load(); n != 2 {
		t.Errorf("API calls = %d, want 2 (distinct tokens are distinct cache keys)", n)
	}

	// Re-verifying either token hits its cached entry.
	if _, err := r.Verify(context.Background(), "token-a"); err != nil {
		t.Fatalf("re-Verify(token-a) = %v", err)
	}
	if n := api.calls.Load(); n != 2 {
		t.Errorf("API calls after re-verify = %d, want 2", n)
	}
}

// TestTokenReviewerCacheTTLcappedByExp pins the cache-eviction cap: a token
// whose exp claim is near must not be cached for the full CacheTTL — the TTL
// is min(cacheTTL, exp − now − skew).
func TestTokenReviewerCacheTTLcappedByExp(t *testing.T) {
	api := newFakeTokenReviewServer(t)
	r := newTestReviewer(t, api.server.URL, nil)

	// exp = now + 40s → capped TTL = 40s − 30s skew = 10s, far below the
	// 5m default CacheTTL.
	token := fakeJWT(t, time.Now().Add(40*time.Second).Unix())
	if _, err := r.Verify(context.Background(), token); err != nil {
		t.Fatalf("Verify = %v, want nil", err)
	}

	entry, ok := r.cache.entries[cacheKey(token)]
	if !ok {
		t.Fatal("positive result was not cached")
	}
	ttl := time.Until(entry.expiresAt)
	if ttl <= 0 || ttl > 11*time.Second {
		t.Errorf("cached TTL = %v, want ≈10s (exp − 30s skew), got a value outside (0, 11s]", ttl)
	}
	if ttl >= time.Minute {
		t.Errorf("cached TTL = %v, must be capped well below the 5m default CacheTTL", ttl)
	}
}

// TestTokenReviewerCacheMaxEntries pins the size bound: on insert the cache
// sweeps expired entries and evicts the shortest-remaining-TTL entry while
// over cap.
func TestTokenReviewerCacheMaxEntries(t *testing.T) {
	api := newFakeTokenReviewServer(t)
	r := newTestReviewer(t, api.server.URL, func(o *TokenReviewerOptions) {
		o.CacheMaxEntries = 2
	})

	tokens := []string{"token-1", "token-2", "token-3"}
	for _, token := range tokens {
		if _, err := r.Verify(context.Background(), token); err != nil {
			t.Fatalf("Verify(%q) = %v", token, err)
		}
	}

	if n := len(r.cache.entries); n > 2 {
		t.Errorf("cache size = %d, want ≤ 2 (CacheMaxEntries)", n)
	}
	if _, ok := r.cache.entries[cacheKey("token-3")]; !ok {
		t.Error("the most recently verified token must survive eviction")
	}
}

// TestTokenReviewerNegativeNotCached pins that invalid results are never
// cached: revocation/invalidation is immediate — every attempt re-hits the
// API.
func TestTokenReviewerNegativeNotCached(t *testing.T) {
	api := newFakeTokenReviewServer(t)
	api.authenticated = false
	r := newTestReviewer(t, api.server.URL, nil)

	for i := range 2 {
		if _, err := r.Verify(context.Background(), "bad-token"); !errors.Is(err, ErrInvalidToken) {
			t.Fatalf("Verify #%d = %v, want ErrInvalidToken", i+1, err)
		}
	}
	if n := api.calls.Load(); n != 2 {
		t.Errorf("API calls = %d, want 2 (negative results are never cached)", n)
	}
}

// --- Construction (spec §2) ---------------------------------------------------------------

// TestNewTokenReviewerDefaults pins the zero-value fallbacks and the
// construction-time validation.
func TestNewTokenReviewerDefaults(t *testing.T) {
	r, err := NewTokenReviewer(TokenReviewerOptions{APIURL: "https://kubernetes.default.svc"})
	if err != nil {
		t.Fatalf("NewTokenReviewer = %v, want nil", err)
	}
	if r.audience != defaultAudience {
		t.Errorf("audience = %q, want %q", r.audience, defaultAudience)
	}
	if r.timeout != defaultTimeout {
		t.Errorf("timeout = %v, want %v", r.timeout, defaultTimeout)
	}
	if r.cacheTTL != defaultCacheTTL {
		t.Errorf("cacheTTL = %v, want %v", r.cacheTTL, defaultCacheTTL)
	}
	if r.cache.maxEntries != defaultCacheMaxEntries {
		t.Errorf("cacheMaxEntries = %d, want %d", r.cache.maxEntries, defaultCacheMaxEntries)
	}

	if _, err := NewTokenReviewer(TokenReviewerOptions{}); err == nil {
		t.Error("NewTokenReviewer with empty APIURL = nil, want error")
	}
	if _, err := NewTokenReviewer(TokenReviewerOptions{
		APIURL:    "https://kubernetes.default.svc",
		CACertPEM: []byte("not a certificate"),
	}); err == nil {
		t.Error("NewTokenReviewer with invalid CACertPEM = nil, want error")
	}
}

// TestTokenExpiry pins the exp-claim extraction used solely for cache
// eviction: a decodable exp is read, anything else reports false.
func TestTokenExpiry(t *testing.T) {
	exp := time.Now().Add(time.Hour).Unix()

	if got, ok := tokenExpiry(fakeJWT(t, exp)); !ok || got.Unix() != exp {
		t.Errorf("tokenExpiry(JWT with exp) = %v, %v, want %v, true", got, ok, exp)
	}
	// Legacy inline token: not JWT-shaped.
	if _, ok := tokenExpiry("legacy-inline-token"); ok {
		t.Error("tokenExpiry(inline token) = ok, want false")
	}
	// JWT-shaped but undecodable payload.
	if _, ok := tokenExpiry("a.!!!not-base64!!!.c"); ok {
		t.Error("tokenExpiry(garbage payload) = ok, want false")
	}
}

// --- Proxy-side credential (F1: rotation triage) -----------------------------------

// TestTokenReviewerClientTokenRotatesFromPath pins the rotation fix: the
// bearer is re-read from ClientTokenPath on every cache-miss verification,
// so a kubelet-rotated projected token is picked up without a pod restart.
func TestTokenReviewerClientTokenRotatesFromPath(t *testing.T) {
	api := newFakeTokenReviewServer(t)

	dir := t.TempDir()
	tokenPath := filepath.Join(dir, "token")
	if err := os.WriteFile(tokenPath, []byte("boot-token"), 0o600); err != nil {
		t.Fatalf("seed token file: %v", err)
	}

	r := newTestReviewer(t, api.server.URL, func(o *TokenReviewerOptions) {
		o.ClientToken = "boot-token"
		o.ClientTokenPath = tokenPath
	})

	ctx := context.Background()
	if _, err := r.Verify(ctx, "producer-token-one"); err != nil {
		t.Fatalf("first Verify: %v", err)
	}
	if api.lastAuthz != "Bearer boot-token" {
		t.Fatalf("first call bearer = %q, want %q", api.lastAuthz, "Bearer boot-token")
	}

	// kubelet rotates the projected token; the next cache miss must ride the
	// NEW bearer.
	if err := os.WriteFile(tokenPath, []byte("rotated-token"), 0o600); err != nil {
		t.Fatalf("rotate token file: %v", err)
	}
	if _, err := r.Verify(ctx, "producer-token-two"); err != nil {
		t.Fatalf("second Verify: %v", err)
	}
	if api.lastAuthz != "Bearer rotated-token" {
		t.Fatalf("second call bearer = %q, want %q", api.lastAuthz, "Bearer rotated-token")
	}
}

// TestTokenReviewerOwnCredentialRejected pins the triage contract: the
// producer token rides in the request body and yields authenticated:false,
// so a 401/403 on the call itself is about the CALLER — the proxy's own
// ServiceAccount credential — and the error message says so explicitly.
func TestTokenReviewerOwnCredentialRejected(t *testing.T) {
	api := newFakeTokenReviewServer(t)
	api.status = http.StatusUnauthorized
	r := newTestReviewer(t, api.server.URL, nil)

	_, err := r.Verify(context.Background(), "producer-token")
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("Verify with HTTP 401 = %v, want ErrUnavailable", err)
	}
	if !strings.Contains(err.Error(), "ServiceAccount") {
		t.Errorf("error %q does not name the proxy's own ServiceAccount credential", err)
	}
}

// --- Concurrency bound (F2) -----------------------------------------------------------

// TestTokenReviewerVerifyConcurrencyBound pins the amplification bound:
// in-flight TokenReview calls are capped by the semaphore; overflow fails
// closed with ErrUnavailable promptly instead of spawning unbounded outbound
// calls, and every permit is released once the calls drain.
func TestTokenReviewerVerifyConcurrencyBound(t *testing.T) {
	release := make(chan struct{})
	entered := make(chan struct{}, maxConcurrentVerifications)
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		entered <- struct{}{}
		<-release
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status": map[string]any{
				"authenticated": true,
				"user":          map[string]any{"username": "system:serviceaccount:ns:producer"},
			},
		})
	}))
	t.Cleanup(api.Close)

	r := newTestReviewer(t, api.URL, func(o *TokenReviewerOptions) {
		o.Timeout = 30 * time.Second
	})

	// Saturate the semaphore: one blocked Verify goroutine per permit.
	var wg sync.WaitGroup
	for i := range maxConcurrentVerifications {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, _ = r.Verify(context.Background(), fmt.Sprintf("producer-token-%d", i))
		}(i)
	}
	for range maxConcurrentVerifications {
		select {
		case <-entered:
		case <-time.After(10 * time.Second):
			t.Fatal("fake API never received all in-flight TokenReview calls")
		}
	}

	// Overflow must fail closed promptly, not block or spawn an unbounded call.
	done := make(chan error, 1)
	go func() {
		_, err := r.Verify(context.Background(), "overflow-token")
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, ErrUnavailable) {
			t.Fatalf("overflow Verify = %v, want ErrUnavailable", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("overflow Verify blocked instead of failing closed")
	}

	// Release and assert the goroutines drain and no permit leaks.
	close(release)
	wg.Wait()
	if n := len(r.verifySem); n != 0 {
		t.Fatalf("semaphore leaked %d permits after drain", n)
	}
}
