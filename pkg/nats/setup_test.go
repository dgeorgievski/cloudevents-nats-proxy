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

// resetNatsState restores package and global config state between tests and
// points the fire-and-forget NotifyFailure at a discard server so error paths
// (which call go notify.NotifyFailure) never hit an empty URL.
func resetNatsState(t *testing.T) {
	t.Helper()
	discard := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	t.Cleanup(discard.Close)

	config.Conf = config.Config{}
	config.Conf.Notify.ErrURL = discard.URL
	config.Conf.Notify.AppName = "test"
	config.Conf.Nats.Url = "127.0.0.1"
	config.Conf.Nats.Port = 1
	config.Conf.Nats.ClientDefaultName = "test-client"
	config.Conf.Nats.DumpEvents = nil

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
	// Three retries with a 20ms base pause must wait at least 20+40ms before
	// giving up; a fast failure here would mean retries were skipped.
	if elapsed < 60*time.Millisecond {
		t.Fatalf("expected retries with backoff to take time, took %v", elapsed)
	}
}

// AC3: after a NATS restart/failover onto the same address, streams/consumers
// are recreated by the reconnect callback.
func TestSetupRecreatesAfterFailover(t *testing.T) {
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

	// Failover: stop the server and bring one back on the same address.
	srv.Shutdown()
	srv2 := startNatsOnPort(t, port)

	if !waitFor(t, 30*time.Second, func() bool {
		return checkStreamConsumer(srv2, sampleStreams(), sampleConsumers())
	}) {
		t.Fatal("streams/consumers were not recreated after failover")
	}
}

// AC4: a drop (NATS not connected) is not silent — ProcessEvent returns the
// error and surfaces a failure notification.
func TestProcessEventDropsSurfaceFailure(t *testing.T) {
	resetNatsState(t)

	var failures int32
	failServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&failures, 1)
		w.WriteHeader(http.StatusOK)
	}))
	defer failServer.Close()
	config.Conf.Notify.ErrURL = failServer.URL

	// Not connected: the guard must reject the event.
	if err := ProcessEvent(newEvent("healthcat.tekton", "src")); err == nil {
		t.Fatal("expected ProcessEvent to return an error when NATS is not connected (no silent drop)")
	}

	if !waitFor(t, 3*time.Second, func() bool {
		return atomic.LoadInt32(&failures) >= 1
	}) {
		t.Fatal("expected a failure notification for the dropped event")
	}
}
