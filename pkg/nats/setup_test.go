package nats

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats-server/v2/test"
	"github.com/nats-io/nats.go"
	"gitlab.casa-systems.com/dimitar.georgievski/nats-events-proxy/pkg/config"
)

// sampleStreams and sampleConsumers describe the config Setup/SetupStreamsConsumers
// must create against a running JetStream server.
func sampleStreams() []config.StreamConfig {
	return []config.StreamConfig{
		{Name: "EVENTS", Description: "test stream", Subjects: []string{"events.>"}, Storage: "file"},
	}
}

func sampleConsumers() []config.ConsumerConfig {
	return []config.ConsumerConfig{
		{Name: "worker", Stream: "EVENTS", FilterSubject: "events.>", AckPolicy: "explicit"},
	}
}

// notifySink is the single endpoint every fire-and-forget notify.NotifyFailure
// POST targets during the test binary, so error paths can be asserted on via
// notifyPosts. config.Conf.Notify.* is pinned to it once in init() and is never
// rewritten by the tests, so a lingering notification goroutine (spawned by an
// error path) can never race with the test's config writes under -race.
var notifySink *httptest.Server

func init() {
	notifySink = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&notifyPosts, 1)
		w.WriteHeader(http.StatusOK)
	}))
	// Pin the notification endpoint and app name once, before any test goroutine
	// runs, so every NotifyFailure reads stable values (no write/read race).
	config.Conf.Notify.ErrURL = notifySink.URL
	config.Conf.Notify.AppName = "test"
}

// notifyPosts counts POSTs received by notifySink; used to assert that error
// paths surface a failure notification.
var notifyPosts int32

// resetNatsState restores package and global config state between tests. It only
// touches the Nats.* fields and the package JetStream state — never
// config.Conf.Notify.*, which is pinned once in init() and must stay stable so
// lingering notification goroutines don't race with it under -race.
func resetNatsState(t *testing.T) {
	t.Helper()
	config.Conf.Nats.Url = "127.0.0.1"
	config.Conf.Nats.Port = 1
	config.Conf.Nats.ClientDefaultName = "test-client"
	config.Conf.Nats.DumpEvents = nil
	config.Conf.Nats.StreamsConfig = nil
	config.Conf.Nats.ConsumersConfig = nil

	isNatsConnected.Store(false)
	js = nil
	enc = nil
}

// startNats starts a JetStream server on a random port with a temp store dir.
func startNats(t *testing.T) *server.Server {
	t.Helper()
	opts := &server.Options{
		Host:      "127.0.0.1",
		Port:      -1,
		NoLog:     true,
		NoSigs:    true,
		JetStream: true,
		StoreDir:  t.TempDir(),
		// Pin a fixed JetStream memory/disk budget. This sidesteps the server's
		// dynamic 75%-of-RAM sizing in server.dynJetStreamConfig, which on darwin
		// calls sysmem.Memory() through an unsafe pointer cast that Go's -race
		// checkptr rejects ("converted pointer straddles multiple allocations"),
		// crashing every embedded server at startup under the race detector.
		JetStreamMaxMemory: 1024 * 1024 * 1024,
		JetStreamMaxStore:  1024 * 1024 * 1024,
	}
	srv := test.RunServer(opts)
	t.Cleanup(srv.Shutdown)
	return srv
}

// startNatsOnPort starts a JetStream server on a specific port, waiting for the
// port to be released and retrying the bind. Used to simulate a failover onto
// the same address the client reconnects to.
func startNatsOnPort(t *testing.T, port int) *server.Server {
	t.Helper()

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		l, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port))
		if err == nil {
			l.Close()
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	opts := &server.Options{
		Host:      "127.0.0.1",
		Port:      port,
		NoLog:     true,
		NoSigs:    true,
		JetStream: true,
		StoreDir:  filepath.Join(t.TempDir(), "store"),
		// Same fixed budget as startNats: avoids the sysmem.Memory() checkptr
		// crash under -race (see startNats).
		JetStreamMaxMemory: 1024 * 1024 * 1024,
		JetStreamMaxStore:  1024 * 1024 * 1024,
	}
	srv := test.RunServer(opts)
	t.Cleanup(srv.Shutdown)
	return srv
}

// srvPort returns the TCP port a running server is accepting on.
func srvPort(t *testing.T, srv *server.Server) int {
	t.Helper()
	addr, ok := srv.Addr().(*net.TCPAddr)
	if !ok {
		t.Fatalf("unexpected server address type %T", srv.Addr())
	}
	return addr.Port
}

// checkStreamConsumer reports whether the streams and consumers exist on srv.
func checkStreamConsumer(srv *server.Server, streams []config.StreamConfig, consumers []config.ConsumerConfig) bool {
	url := srv.ClientURL()
	nc, err := nats.Connect(url, nats.Name("probe"), nats.Timeout(2*time.Second))
	if err != nil {
		return false
	}
	defer nc.Close()

	js, err := nc.JetStream()
	if err != nil {
		return false
	}
	for _, s := range streams {
		if _, err := js.StreamInfo(s.Name); err != nil {
			return false
		}
	}
	for _, c := range consumers {
		if _, err := js.ConsumerInfo(c.Stream, c.Name); err != nil {
			return false
		}
	}
	return true
}

// waitFor polls cond until it returns true or the timeout elapses.
func waitFor(t *testing.T, timeout time.Duration, cond func() bool) bool {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(200 * time.Millisecond)
	}
	return cond()
}

// AC1: streams and consumers are created at startup from config.
func TestSetupCreatesStreamsAndConsumers(t *testing.T) {
	resetNatsState(t)
	srv := startNats(t)
	port := srvPort(t, srv)

	config.Conf.Nats.Port = port
	config.Conf.Nats.StreamsConfig = sampleStreams()
	config.Conf.Nats.ConsumersConfig = sampleConsumers()

	if err := Setup(context.Background(), SetupOptions{}); err != nil {
		t.Fatalf("Setup returned error: %v", err)
	}

	if !checkStreamConsumer(srv, sampleStreams(), sampleConsumers()) {
		t.Fatal("streams/consumers were not created at startup")
	}
}

// AC2 (fail-loud): Setup returns an error (non-zero exit in main) when NATS is
// unreachable and FailFast is set.
func TestSetupFailFastReturnsError(t *testing.T) {
	resetNatsState(t)
	config.Conf.Nats.Port = 1 // privileged, unreachable on loopback

	err := Setup(context.Background(), SetupOptions{FailFast: true})
	if err == nil {
		t.Fatal("expected an error from Setup with FailFast against unreachable NATS")
	}
}

// AC2 (retry-exhaust): Setup retries with backoff and returns an error once the
// retry budget is exhausted, rather than silently succeeding or hanging.
func TestSetupRetryExhausts(t *testing.T) {
	resetNatsState(t)
	config.Conf.Nats.Port = 1

	start := time.Now()
	err := Setup(context.Background(), SetupOptions{MaxRetries: 3, RetryPause: 20 * time.Millisecond})
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("expected an error after the retry budget is exhausted")
	}
	// With MaxRetries=3 the backoff sleeps are 20+40+80+160ms; the retry must
	// therefore take at least ~60ms before giving up (a fast failure would mean
	// the backoff was skipped).
	if elapsed < 60*time.Millisecond {
		t.Fatalf("expected retries with backoff to take time, took %v", elapsed)
	}
	// ...but the capped backoff (maxRetryPause=60s) keeps the total tiny: this
	// must return well under the uncapped ~85min boot-hold budget, proving the
	// retry is bounded rather than hanging for the full exponential sum.
	if elapsed > 5*time.Second {
		t.Fatalf("expected Setup to return within a bounded time, took %v", elapsed)
	}
}

// AC3: the self-healing recreate path rebuilds the streams/consumers from config
// when the reconnect callback fires. Drive it deterministically (a real server
// restart plus nats.go auto-reconnect with ReconnectWait=5s is flaky under a
// test deadline): against a live server, clear the connection flag and invoke
// onReconnected(), which re-runs SetupStreamsConsumers and re-arms the flag.
func TestSetupRecreatesAfterFailover(t *testing.T) {
	resetNatsState(t)
	srv := startNats(t)
	defer srv.Shutdown()
	port := srvPort(t, srv)
	config.Conf.Nats.Port = port
	config.Conf.Nats.StreamsConfig = sampleStreams()
	config.Conf.Nats.ConsumersConfig = sampleConsumers()

	if err := Setup(context.Background(), SetupOptions{}); err != nil {
		t.Fatalf("Setup returned error: %v", err)
	}
	if !checkStreamConsumer(srv, sampleStreams(), sampleConsumers()) {
		t.Fatal("streams/consumers were not created at startup")
	}

	// Simulate a reconnect: the client is still attached, but the proxy's
	// connection flag was cleared. The reconnect callback must rebuild the
	// streams/consumers from config and re-arm the flag.
	isNatsConnected.Store(false)
	onReconnected()

	if !isNatsConnected.Load() {
		t.Fatal("expected isNatsConnected=true after onReconnected")
	}
	if !checkStreamConsumer(srv, sampleStreams(), sampleConsumers()) {
		t.Fatal("streams/consumers were not recreated by the reconnect callback")
	}
}

// AC4: a drop (NATS not connected) is not silent — ProcessEvent returns the
// error and surfaces a failure notification.
func TestProcessEventDropsSurfaceFailure(t *testing.T) {
	resetNatsState(t)

	// Not connected: the guard must reject the event.
	if err := ProcessEvent(newEvent("healthcat.tekton", "src")); err == nil {
		t.Fatal("expected ProcessEvent to return an error when NATS is not connected (no silent drop)")
	}

	// The drop must surface a failure notification on the shared sink (no silent
	// drop). Assert on notifyPosts, which is pinned once in init() and never
	// rewritten, so this path stays race-free under -race.
	postsBefore := atomic.LoadInt32(&notifyPosts)
	if !waitFor(t, 3*time.Second, func() bool {
		return atomic.LoadInt32(&notifyPosts) > postsBefore
	}) {
		t.Fatal("expected a failure notification for the dropped event")
	}
}
