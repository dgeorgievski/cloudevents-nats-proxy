package nats

import (
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/dgeorgievski/cloudevents-nats-proxy/pkg/config"
	"github.com/nats-io/nats.go"
)

// mockPublisher is a test stand-in for the narrow jsPublisher interface installed
// as the package js. It records every PublishAsync call and returns a
// configurable ack/error so the publish path can be exercised without a server.
type mockPublisher struct {
	mu     sync.Mutex
	calls  []mockCall
	pubErr error // returned synchronously by PublishAsync
	ackErr error // delivered on the ack future's Err() channel
}

type mockCall struct {
	subject string
	data    []byte
}

func (m *mockPublisher) PublishAsync(subj string, data []byte, opts ...nats.PubOpt) (nats.PubAckFuture, error) {
	m.mu.Lock()
	m.calls = append(m.calls, mockCall{subject: subj, data: append([]byte(nil), data...)})
	m.mu.Unlock()
	if m.pubErr != nil {
		return nil, m.pubErr
	}
	return &mockAckFuture{err: m.ackErr}, nil
}

func (m *mockPublisher) subjects() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]string, 0, len(m.calls))
	for _, c := range m.calls {
		out = append(out, c.subject)
	}
	return out
}

func (m *mockPublisher) calls0() []mockCall {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]mockCall(nil), m.calls...)
}

// mockAckFuture delivers exactly one outcome: a successful ack on Ok() when
// err is nil, otherwise the error on Err(). Exactly one channel is ever armed,
// so ProcessEvent's select is deterministic.
type mockAckFuture struct {
	err error
}

func (f *mockAckFuture) Ok() <-chan *nats.PubAck {
	ch := make(chan *nats.PubAck, 1)
	if f.err == nil {
		ch <- &nats.PubAck{Stream: "TEST", Duplicate: false}
	}
	return ch
}

func (f *mockAckFuture) Err() <-chan error {
	ch := make(chan error, 1)
	if f.err != nil {
		ch <- f.err
	}
	return ch
}

func (f *mockAckFuture) Msg() *nats.Msg {
	return &nats.Msg{Subject: "test", Reply: "test.reply"}
}

// installPublishMock wires the package-level publish state for a test: a mock
// installed as js and the connected flag armed, with DumpEvents disabled.
// Every mutated piece of package state is restored via t.Cleanup.
func installPublishMock(t *testing.T, pubErr error, ackErr error) *mockPublisher {
	t.Helper()

	oldJS := js
	oldConnected := isNatsConnected.Load()
	oldDump := config.Conf.Nats.DumpEvents

	mock := &mockPublisher{pubErr: pubErr, ackErr: ackErr}

	config.Conf.Nats.DumpEvents = nil
	isNatsConnected.Store(true)
	mu.Lock()
	js = mock
	mu.Unlock()

	t.Cleanup(func() {
		config.Conf.Nats.DumpEvents = oldDump
		isNatsConnected.Store(oldConnected)
		mu.Lock()
		js = oldJS
		mu.Unlock()
	})

	return mock
}

// callProcessEvent invokes ProcessEvent directly with the caller-resolved
// subject; the in-flight counter is owned by ReceiveEvent, so direct calls
// need no manual Add.
func callProcessEvent(t *testing.T, e cloudevents.Event, subject string) error {
	t.Helper()
	return ProcessEvent(e, subject)
}

// TestProcessEventPublishesToGivenSubject pins the publish-path contract
// (issue #41): ProcessEvent publishes exactly once to the GIVEN
// caller-resolved subject, for any input — the no-drop / no-fan-out contract
// now lives in ResolveRoute + the handler gates, so the publish path itself
// is unconditional. The published payload is the marshalled CloudEvent
// envelope (id and type carried through).
func TestProcessEventPublishesToGivenSubject(t *testing.T) {
	mock := installPublishMock(t, nil, nil)

	cases := []struct {
		eventType string
		subject   string
	}{
		{"io.cne.k8s.deployment-state.v1", "events.k8s.deployment-state.1"},
		{"io.cne.testing.result.v1", "events.testing.result.1"},
		{"com.vendor.sensor.reading.v1", "vendor.sensor.reading.1"},
		// Non-conforming types: the publish path still forwards to the given
		// subject; validation and resolution are upstream's job.
		{"foo", "events.foo.x.1"},
	}

	for _, tc := range cases {
		if err := callProcessEvent(t, newEvent(tc.eventType, "src"), tc.subject); err != nil {
			t.Fatalf("ProcessEvent(%q, %q) returned error: %v", tc.eventType, tc.subject, err)
		}
	}

	calls := mock.calls0()
	if len(calls) != len(cases) {
		t.Fatalf("expected exactly one publish per event (%d), got %d", len(cases), len(calls))
	}
	for i, tc := range cases {
		if calls[i].subject != tc.subject {
			t.Errorf("publish %d: subject %q, want %q", i, calls[i].subject, tc.subject)
		}
	}

	data := string(calls[0].data)
	if !strings.Contains(data, cases[0].eventType) || !strings.Contains(data, "test-id") {
		t.Errorf("published payload is not the marshalled event: %s", data)
	}
}

// TestProcessEventExactlyOnce pins the exactly-once contract: one event
// results in exactly one PublishAsync call — no fan-out, no retries.
func TestProcessEventExactlyOnce(t *testing.T) {
	mock := installPublishMock(t, nil, nil)

	if err := callProcessEvent(t, newEvent("io.cne.testing.result.v1", "src"), "events.testing.result.1"); err != nil {
		t.Fatalf("ProcessEvent returned error: %v", err)
	}
	if got := len(mock.calls0()); got != 1 {
		t.Fatalf("expected exactly 1 PublishAsync call, got %d", got)
	}
}

// TestProcessEventPublishErrorNotifies pins that a synchronous PublishAsync
// failure is both returned to the caller (wrapped with ErrNatsPublish) and
// surfaced via notification.
func TestProcessEventPublishErrorNotifies(t *testing.T) {
	pubErr := errors.New("publish boom")
	postsBefore := atomic.LoadInt32(&notifyPosts)
	installPublishMock(t, pubErr, nil)

	err := callProcessEvent(t, newEvent("io.cne.k8s.deployment-state.v1", "src"), "events.k8s.deployment-state.1")
	if err == nil {
		t.Fatal("expected the PublishAsync error to be returned")
	}
	if !errors.Is(err, ErrNatsPublish) {
		t.Errorf("expected the error to wrap ErrNatsPublish, got %v", err)
	}
	if !strings.Contains(err.Error(), pubErr.Error()) {
		t.Errorf("expected returned error %q, got %q", pubErr.Error(), err.Error())
	}
	if !waitFor(t, 3*time.Second, func() bool {
		return atomic.LoadInt32(&notifyPosts) > postsBefore
	}) {
		t.Fatal("expected a failure notification for the publish error")
	}
}

// TestProcessEventAckErrorReturnsError pins the no-silent-failure contract: a
// publish whose ack future delivers an error (e.g. stream not found) is
// returned to the caller, wrapped with ErrNatsPublish, and surfaced via
// notification — the HTTP layer answers 500 instead of a false 200.
func TestProcessEventAckErrorReturnsError(t *testing.T) {
	ackErr := errors.New("ack boom")
	postsBefore := atomic.LoadInt32(&notifyPosts)
	installPublishMock(t, nil, ackErr)

	err := callProcessEvent(t, newEvent("io.cne.k8s.deployment-state.v1", "src"), "events.k8s.deployment-state.1")
	if err == nil {
		t.Fatal("expected the ack error to be returned, got nil")
	}
	if !errors.Is(err, ErrNatsPublish) {
		t.Errorf("expected the error to wrap ErrNatsPublish, got %v", err)
	}
	if !strings.Contains(err.Error(), ackErr.Error()) {
		t.Errorf("expected returned error %q, got %q", ackErr.Error(), err.Error())
	}
	if !waitFor(t, 3*time.Second, func() bool {
		return atomic.LoadInt32(&notifyPosts) > postsBefore
	}) {
		t.Fatal("expected a failure notification for the ack error")
	}
}
