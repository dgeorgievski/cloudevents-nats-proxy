package notify

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dgeorgievski/cloudevents-nats-proxy/pkg/config"
	"github.com/dgeorgievski/cloudevents-nats-proxy/pkg/logger"
)

// sinkMode selects how the test notify endpoint behaves.
type sinkMode int32

const (
	sinkOK         sinkMode = iota // respond 200 immediately
	sinkHang                       // never respond (blocks until the client times out)
	sinkFailThenOK                 // respond 5xx for the first N posts, then 200
)

var (
	testSink     *httptest.Server
	testSinkMu   sync.Mutex
	testSinkMode atomic.Int32
	testPosts    atomic.Int64 // successful (200) posts received
	testConns    atomic.Int64 // connections accepted (any mode)
	testFailN    atomic.Int64 // fail-then-ok: fail the first N posts
	testFailCt   atomic.Int64 // posts served so far (fail-then-ok)
)

// startTestSink (re)creates the test notify endpoint and points config at it.
func startTestSink() {
	testSinkMu.Lock()
	defer testSinkMu.Unlock()
	if testSink != nil {
		ts := testSink
		go ts.Close() // a hung worker holds an active connection, which blocks Server.Close(); tear down off the test path
	}
	testSink = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		testConns.Add(1)
		switch sinkMode(testSinkMode.Load()) {
		case sinkHang:
			// net/http defers its client-disconnect detection (the background read
			// that cancels the request context) until the request body is fully
			// consumed, so drain it here. Then block until the client disconnects
			// (resty's client timeout cancels the request context), so no response
			// is ever written.
			io.Copy(io.Discard, r.Body)
			<-r.Context().Done()
			return
		case sinkFailThenOK:
			if testFailCt.Add(1) <= testFailN.Load() {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
		}
		testPosts.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	config.Conf.Notify.ErrURL = testSink.URL
}

// setSinkMode sets the test sink mode and clears all counters.
func setSinkMode(mode sinkMode) {
	testSinkMode.Store(int32(mode))
	testPosts.Store(0)
	testConns.Store(0)
	testFailCt.Store(0)
	testFailN.Store(0)
}

// resetPool tears down the current pool (stopping its workers) and rebuilds a
// fresh one from the given size/queue. Test-only: the notify pool is a package
// singleton with one-shot lifecycle, so each test starts from a clean pool.
func resetPool(size, queue int) {
	Close() // closes done, workers drain + exit, workerWg.Wait()
	p = &pool{
		tasks: make(chan task, queue),
		done:  make(chan struct{}),
		size:  size,
		queue: queue,
		log:   logger.MyLogger.With().Str("pkg", "notify").Logger(),
	}
}

// waitFor polls cond until it returns true or the timeout elapses.
func waitFor(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !cond() {
		t.Fatalf("condition not met within %v", timeout)
	}
}

// TestWithDefaultBounds verifies the documented fallback: unset or <= 0 config
// values fall back to the pool defaults, positive values are kept as-is.
func TestWithDefaultBounds(t *testing.T) {
	cases := []struct {
		name string
		v    time.Duration
		def  time.Duration
		want time.Duration
	}{
		{"zero falls back", 0, time.Second, time.Second},
		{"negative falls back", -time.Millisecond, time.Second, time.Second},
		{"positive kept", 500 * time.Millisecond, time.Second, 500 * time.Millisecond},
	}
	for _, tc := range cases {
		if got := withDefault(tc.v, tc.def); got != tc.want {
			t.Errorf("%s: withDefault(%v, %v) = %v, want %v", tc.name, tc.v, tc.def, got, tc.want)
		}
	}

	icases := []struct {
		name string
		v    int
		def  int
		want int
	}{
		{"zero falls back", 0, 8, 8},
		{"negative falls back", -1, 8, 8},
		{"positive kept", 3, 8, 3},
	}
	for _, tc := range icases {
		if got := withDefaultI(tc.v, tc.def); got != tc.want {
			t.Errorf("%s: withDefaultI(%d, %d) = %d, want %d", tc.name, tc.v, tc.def, got, tc.want)
		}
	}
}

// TestFiniteTimeoutOnHungEndpoint verifies the client timeout bounds a POST to a
// hung endpoint: Drain (which waits for the in-flight post) returns well within
// the ctx window rather than blocking indefinitely.
func TestFiniteTimeoutOnHungEndpoint(t *testing.T) {
	startTestSink()
	setSinkMode(sinkHang)
	config.Conf.Notify = config.Notify{
		ErrURL:       testSink.URL,
		AppName:      "test",
		Timeout:      100 * time.Millisecond,
		RetryCount:   2,
		RetryMaxTime: 50 * time.Millisecond,
		PoolSize:     2,
		QueueSize:    4,
	}
	resetPool(2, 4)
	Start()

	NotifyFailure("nats", "finite-timeout", "hung")

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	start := time.Now()
	Drain(ctx)
	elapsed := time.Since(start)

	if elapsed >= 3*time.Second {
		t.Fatalf("Drain blocked until the ctx deadline; the POST timeout is not finite, elapsed=%v", elapsed)
	}
	if elapsed > 1*time.Second {
		t.Fatalf("POST not bounded by the client timeout; elapsed=%v (want << 3s ctx)", elapsed)
	}
	if elapsed < 50*time.Millisecond {
		t.Fatalf("Drain returned instantly (%v); expected it to wait for the bounded POST", elapsed)
	}
	if got := testConns.Load(); got < 1 {
		t.Fatalf("expected the hung POST to reach the sink, got %d connections", got)
	}
	if got := testPosts.Load(); got != 0 {
		t.Fatalf("hung sink must serve 0 successful responses, got %d", got)
	}
	Close()
}

// TestNonBlockingEnqueueOnFullQueue verifies enqueue never blocks: with the
// queue full and the worker permanently stuck on a hung POST, extras must return
// immediately and the drop counter must increment. A blocking pool stalls here.
func TestNonBlockingEnqueueOnFullQueue(t *testing.T) {
	startTestSink()
	setSinkMode(sinkHang)
	config.Conf.Notify = config.Notify{
		ErrURL:    testSink.URL,
		AppName:   "test",
		Timeout:   250 * time.Millisecond,
		PoolSize:  1,
		QueueSize: 2,
	}
	resetPool(1, 2)
	Start()

	// Occupy the single worker with a long hung POST (RetryCount=0 => a single
	// 250ms POST) so the queue stays full for the whole burst.
	NotifyFailure("nats", "occupy", "hung")

	const extra = 4
	for range extra {
		start := time.Now()
		NotifyFailure("nats", "extra", "hung")
		if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
			Close()
			t.Fatalf("enqueue blocked on a full queue: NotifyFailure took %v (want non-blocking return)", elapsed)
		}
	}

	if dropped := p.dropped.Load(); dropped < 1 {
		Close()
		t.Fatalf("full queue must drop tasks and increment the drop counter, dropped=%d", dropped)
	}
	Close()
}

// TestBoundedGoroutinesUnderRepeatedFailures verifies the worker pool stays
// bounded: after triggering many failures against a hung endpoint, live
// goroutines saturate at ~PoolSize + O(1) and do NOT scale with the error count,
// then return to baseline after Drain.
func TestBoundedGoroutinesUnderRepeatedFailures(t *testing.T) {
	startTestSink()
	setSinkMode(sinkHang)
	config.Conf.Notify = config.Notify{
		ErrURL:       testSink.URL,
		AppName:      "test",
		Timeout:      30 * time.Millisecond,
		RetryCount:   1,
		RetryMaxTime: 10 * time.Millisecond,
		PoolSize:     4,
		QueueSize:    32,
	}
	resetPool(4, 32)
	Start()

	base := runtime.NumGoroutine()

	const n = 100
	enqueueDone := make(chan struct{})
	go func() {
		for range n {
			NotifyFailure("nats", "leak", "hung")
		}
		close(enqueueDone)
	}()

	select {
	case <-enqueueDone:
	case <-time.After(4 * time.Second):
		Close()
		t.Fatalf("enqueue stalled after many failures: the pool is not bounded/non-blocking (enqueued against hung sink)")
	}

	// Goroutines must saturate at ~PoolSize + O(1), never scale with n.
	for range 15 {
		if g := runtime.NumGoroutine(); g > base+25 {
			var b []byte
			for sz := 1 << 20; ; sz *= 2 {
				b = make([]byte, sz)
				n := runtime.Stack(b, true)
				if n < sz {
					b = b[:n]
					break
				}
			}
			s := string(b)
			t.Logf("HIGH g=%d base=%d handlers=%d pool=%d net=%d", g, base,
				strings.Count(s, "pool_test.go:49"),
				strings.Count(s, "pkg/notify/pool.go"),
				strings.Count(s, "net/http"))
			Close()
			t.Fatalf("goroutine count %d scales with the error count (want ~PoolSize+O(1)=%d)", g, base+8)
		}
		time.Sleep(20 * time.Millisecond)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	Drain(ctx)
	time.Sleep(300 * time.Millisecond)
	if runtime.NumGoroutine() > base+10 {
		var bb []byte
		for sz := 1 << 20; ; sz *= 2 {
			bb = make([]byte, sz)
			m := runtime.Stack(bb, true)
			if m < sz {
				bb = bb[:m]
				break
			}
		}
		t.Logf("AFTER_DRAIN_DUMP (after 300ms):\n%s", string(bb))
	}

	if got := runtime.NumGoroutine(); got > base+10 {
		t.Fatalf("goroutines did not return to baseline after Drain: got %d, base %d", got, base)
	}
	Close()

	// Give any lingering net/http handler goroutines a moment to unwind, then
	// assert they have.
	waitFor(t, 2*time.Second, func() bool {
		return runtime.NumGoroutine() <= base+10
	})
}

// TestDrainFlushesQueued verifies Drain flushes all queued + in-flight posts
// before returning when the ctx is not exceeded.
func TestDrainFlushesQueued(t *testing.T) {
	startTestSink()
	setSinkMode(sinkOK)
	config.Conf.Notify = config.Notify{
		ErrURL:       testSink.URL,
		AppName:      "test",
		Timeout:      100 * time.Millisecond,
		RetryCount:   1,
		RetryMaxTime: 20 * time.Millisecond,
		PoolSize:     2,
		QueueSize:    16,
	}
	resetPool(2, 16)
	Start()

	// n == QueueSize: every post fits the buffer, so none is dropped at enqueue.
	// That isolates this assertion on Drain flushing the queue from the
	// enqueue-drop behavior covered by TestNonBlockingEnqueueOnFullQueue.
	const n = 16
	for range n {
		NotifyFailure("nats", "flush", "msg")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	Drain(ctx)

	if got := testPosts.Load(); got != n {
		Close()
		t.Fatalf("Drain should flush all %d queued posts, got %d", n, got)
	}
	Close()
}

// TestDrainBoundedByCtx verifies Drain returns (does not hang) when the ctx
// deadline is exceeded, even with a hung notify endpoint.
func TestDrainBoundedByCtx(t *testing.T) {
	startTestSink()
	setSinkMode(sinkHang)
	config.Conf.Notify = config.Notify{
		ErrURL:       testSink.URL,
		AppName:      "test",
		Timeout:      200 * time.Millisecond,
		RetryCount:   1,
		RetryMaxTime: 50 * time.Millisecond,
		PoolSize:     2,
		QueueSize:    8,
	}
	resetPool(2, 8)
	Start()

	for range 4 {
		NotifyFailure("nats", "hang", "hung")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	start := time.Now()
	Drain(ctx)
	elapsed := time.Since(start)

	if elapsed >= 400*time.Millisecond {
		Close()
		t.Fatalf("Drain hung past the ctx deadline, elapsed=%v (want bounded by ctx)", elapsed)
	}
	if elapsed < 100*time.Millisecond {
		Close()
		t.Fatalf("Drain returned too early (%v); expected it to wait toward the ctx deadline", elapsed)
	}
	Close()
}

// TestFailThenOKRetries verifies the retry path: a sink that fails the first
// post then succeeds results in a successful notification after resty retries.
func TestFailThenOKRetries(t *testing.T) {
	startTestSink()
	setSinkMode(sinkFailThenOK)
	testFailN.Store(1) // fail the first post, succeed after
	config.Conf.Notify = config.Notify{
		ErrURL:       testSink.URL,
		AppName:      "test",
		Timeout:      100 * time.Millisecond,
		RetryCount:   2,
		RetryMaxTime: 50 * time.Millisecond,
		PoolSize:     1,
		QueueSize:    4,
	}
	resetPool(1, 4)
	Start()

	NotifyFailure("nats", "retry", "hung")

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	Drain(ctx)

	if got := testPosts.Load(); got < 1 {
		Close()
		t.Fatalf("expected a successful post after retry, got %d successful / %d total connections", got, testConns.Load())
	}
	Close()
}

// TestStartCreatesTaskChannel exercises the real Start()/init() path (not
// resetPool): a pool built like the package-level var p — no task channel yet —
// must have its channel allocated on Start so failures are posted, not dropped.
func TestStartCreatesTaskChannel(t *testing.T) {
	startTestSink()
	setSinkMode(sinkOK)
	config.Conf.Notify = config.Notify{
		ErrURL:       testSink.URL,
		AppName:      "test",
		Timeout:      100 * time.Millisecond,
		RetryCount:   1,
		RetryMaxTime: 20 * time.Millisecond,
		PoolSize:     2,
		QueueSize:    8,
	}
	Close()
	// Rebuild the pool exactly like the package-level var p: no task channel yet.
	p = &pool{
		done:  make(chan struct{}),
		size:  config.Conf.Notify.PoolSize,
		queue: config.Conf.Notify.QueueSize,
		log:   logger.MyLogger.With().Str("pkg", "notify").Logger(),
	}

	Start()
	defer Close()

	NotifyFailure("nats", "realpath", "msg")

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	Drain(ctx)

	if got := testPosts.Load(); got < 1 {
		t.Fatalf("Start()/init() must allocate the task channel and post failures, got %d posts", got)
	}
}
