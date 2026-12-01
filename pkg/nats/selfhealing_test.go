package nats

import (
	"context"
	"sync"
	"testing"
	"time"

	"gitlab.casa-systems.com/dimitar.georgievski/nats-events-proxy/pkg/config"
)

// closeEnc safely closes the package-level encoded conn, if any, so a test
// releases its NATS connection before the embedded server is shut down.
func closeEnc() {
	mu.RLock()
	e := enc
	mu.RUnlock()
	if e != nil {
		e.Close()
	}
}

// AC5: the isNatsConnected flag is cleared when the connection drops and
// re-armed by the reconnect callback, so the proxy never believes it is
// connected across an outage (and never publishes to a stale connection).
//
// onReconnected() re-arms the flag only after SetupStreamsConsumers() succeeds,
// which needs a live JetStream context — so a running server is required. The
// connection callbacks are invoked directly (not via a background nats.go
// reconnect), so this is deterministic and free of the reconnect-callback race.
func TestIsNatsConnectedFlagReconnect(t *testing.T) {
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
	defer closeEnc()

	// After a successful Setup the proxy is armed and ready to publish.
	if !isNatsConnected.Load() {
		t.Fatal("expected isNatsConnected=true after Setup")
	}

	// A connection drop must clear the flag so no event is published to a stale
	// connection during the outage.
	onDisconnected()
	if isNatsConnected.Load() {
		t.Fatal("expected isNatsConnected=false after disconnect")
	}

	// The reconnect callback re-creates streams/consumers and re-arms the flag,
	// so publishing can resume with no further outage.
	onReconnected()
	if !isNatsConnected.Load() {
		t.Fatal("expected isNatsConnected=true after reconnect")
	}
}

// AC6: under -race, ProcessEvent (publish) and SetupStreamsConsumers (the
// self-healing recreate path) must run concurrently without a data race on the
// package-level JetStream state (guarded by the mu in jetStreamEnc()).
//
// One running server, ~2s of concurrent goroutines. ProcessEvent with no routing
// filters returns without publishing (never touches the server); SetupStreamsConsumers
// is the sole AddStream caller so its server calls never overlap (avoiding a
// nats-server-side race on the same stream, which would be a test artifact). No
// reconnect callback and no cross-test notify race.
func TestProcessEventSetupConcurrentNoRace(t *testing.T) {
	resetNatsState(t)
	srv := startNats(t)
	defer srv.Shutdown()
	config.Conf.Nats.Port = srvPort(t, srv)
	config.Conf.Nats.StreamsConfig = sampleStreams()
	config.Conf.Nats.ConsumersConfig = sampleConsumers()

	if err := Setup(context.Background(), SetupOptions{}); err != nil {
		t.Fatalf("Setup returned error: %v", err)
	}

	var (
		wg   sync.WaitGroup
		stop = make(chan struct{})
	)

	// ProcessEvent reads the shared JetStream state (read lock) and the
	// isNatsConnected flag. With no routing filters it returns without publishing.
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					// ProcessEvent defers inFlight.Done() (Shutdown drain), so balance
					// each direct call here — this test invokes ProcessEvent directly,
					// bypassing ReceiveEvent's inFlight.Add(1).
					inFlight.Add(1)
					_ = ProcessEvent(newEvent("healthcat.tekton", "src"))
				}
			}
		}()
	}

	// SetupStreamsConsumers (the self-healing recreate path) also reads the shared
	// JetStream state via the same read lock. It is the only caller of AddStream,
	// so its server calls never overlap; this exercises the mu-guarded
	// jetStreamEnc() path under -race without tripping a nats-server-side race.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				_ = SetupStreamsConsumers()
			}
		}
	}()

	time.Sleep(2 * time.Second)
	close(stop)
	wg.Wait()
}
