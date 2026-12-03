package nats

import (
	"errors"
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
// configurable ack/error so the routing paths can be exercised without a server.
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

// errExpr is an expression that parses fine but fails at Evaluate time, pinning
// the eval-error path of ProcessEvent deterministically.
type errExpr struct{}

func (errExpr) Evaluate(cloudevents.Event) (interface{}, error) {
	return nil, errors.New("eval boom")
}

// installPublishMock wires the package-level publish state for a test: a mock
// installed as js, the connected flag armed, DumpEvents disabled, and ceSql
// populated from the given filters. Every mutated piece of package state is
// restored via t.Cleanup.
func installPublishMock(t *testing.T, filters []config.FilterRule, pubErr error, ackErr error) *mockPublisher {
	t.Helper()

	oldJS := js
	oldCeSql := ceSql
	oldConnected := isNatsConnected.Load()
	oldDump := config.Conf.Nats.DumpEvents

	mock := &mockPublisher{pubErr: pubErr, ackErr: ackErr}

	config.Conf.Nats.DumpEvents = nil
	isNatsConnected.Store(true)
	ceSql = parseRoutingFilters(filters)
	mu.Lock()
	js = mock
	mu.Unlock()

	t.Cleanup(func() {
		config.Conf.Nats.DumpEvents = oldDump
		isNatsConnected.Store(oldConnected)
		ceSql = oldCeSql
		mu.Lock()
		js = oldJS
		mu.Unlock()
	})

	return mock
}

// callProcessEvent mirrors what ReceiveEvent does (inFlight.Add before the call)
// so direct ProcessEvent invocations balance the WaitGroup.
func callProcessEvent(t *testing.T, e cloudevents.Event) error {
	t.Helper()
	inFlight.Add(1)
	return ProcessEvent(e)
}

// TestProcessEventPublishesToEventType verifies a matching rule with target
// CE_TYPE publishes to the event's type, not to the literal target string.
func TestProcessEventPublishesToEventType(t *testing.T) {
	mock := installPublishMock(t, []config.FilterRule{
		{Name: "tekton", Target: "CE_TYPE", Cel: "type = 'healthcat.tekton'"},
	}, nil, nil)

	if err := callProcessEvent(t, newEvent("healthcat.tekton", "src")); err != nil {
		t.Fatalf("ProcessEvent returned error: %v", err)
	}

	subjects := mock.subjects()
	if len(subjects) != 1 || subjects[0] != "healthcat.tekton" {
		t.Fatalf("expected one publish to event type, got %v", subjects)
	}
}

// TestProcessEventPublishesToLiteralTarget verifies a matching rule with a
// literal target publishes to that target.
func TestProcessEventPublishesToLiteralTarget(t *testing.T) {
	mock := installPublishMock(t, []config.FilterRule{
		{Name: "literal", Target: "events.custom", Cel: "type = 'healthcat.tekton'"},
	}, nil, nil)

	if err := callProcessEvent(t, newEvent("healthcat.tekton", "src")); err != nil {
		t.Fatalf("ProcessEvent returned error: %v", err)
	}

	subjects := mock.subjects()
	if len(subjects) != 1 || subjects[0] != "events.custom" {
		t.Fatalf("expected one publish to literal target, got %v", subjects)
	}
}

// TestProcessEventNoMatchPublishesNothing verifies a non-matching rule publishes
// nothing and returns nil.
func TestProcessEventNoMatchPublishesNothing(t *testing.T) {
	mock := installPublishMock(t, []config.FilterRule{
		{Name: "not-tekton", Target: "CE_TYPE", Cel: "type = 'other.type'"},
	}, nil, nil)

	if err := callProcessEvent(t, newEvent("healthcat.tekton", "src")); err != nil {
		t.Fatalf("ProcessEvent returned error: %v", err)
	}
	if subjects := mock.subjects(); len(subjects) != 0 {
		t.Fatalf("expected no publishes, got %v", subjects)
	}
}

// TestProcessEventMultipleMatches publishes once per matching rule.
func TestProcessEventMultipleMatches(t *testing.T) {
	mock := installPublishMock(t, []config.FilterRule{
		{Name: "a", Target: "a.example", Cel: "type = 'healthcat.tekton'"},
		{Name: "b", Target: "b.example", Cel: "type = 'healthcat.tekton'"},
		{Name: "c", Target: "c.example", Cel: "type = 'healthcat.argocd'"},
	}, nil, nil)

	if err := callProcessEvent(t, newEvent("healthcat.tekton", "src")); err != nil {
		t.Fatalf("ProcessEvent returned error: %v", err)
	}

	subjects := mock.subjects()
	if len(subjects) != 2 {
		t.Fatalf("expected 2 publishes (one per match), got %v", subjects)
	}
	if subjects[0] != "a.example" || subjects[1] != "b.example" {
		t.Fatalf("expected publishes to a.example and b.example, got %v", subjects)
	}
}

// TestProcessEventEvalErrorPublishesNothing pins the eval-error path: a rule
// whose expression fails at Evaluate time is logged, surfaced, and skipped.
func TestProcessEventEvalErrorPublishesNothing(t *testing.T) {
	mock := installPublishMock(t, []config.FilterRule{
		{Name: "valid", Target: "CE_TYPE", Cel: "type = 'other.type'"},
	}, nil, nil)

	// Inject an expression that parses fine but errors at Evaluate time.
	old := ceSql
	ceSql = append(append([]ceSqlParsed(nil), old...), ceSqlParsed{
		name:   "boom",
		target: "CE_TYPE",
		exp:    errExpr{},
	})
	t.Cleanup(func() { ceSql = old })

	if err := callProcessEvent(t, newEvent("healthcat.tekton", "src")); err != nil {
		t.Fatalf("ProcessEvent returned error: %v", err)
	}
	if subjects := mock.subjects(); len(subjects) != 0 {
		t.Fatalf("expected no publishes on eval error, got %v", subjects)
	}
}

// TestProcessEventNonBoolEvalPublishesNothing pins the default: arm — an
// evaluation result that is not a bool publishes nothing and returns nil.
func TestProcessEventNonBoolEvalPublishesNothing(t *testing.T) {
	mock := installPublishMock(t, []config.FilterRule{
		{Name: "left", Target: "CE_TYPE", Cel: "left(type, 16)"},
	}, nil, nil)

	if err := callProcessEvent(t, newEvent("healthcat.tekton", "src")); err != nil {
		t.Fatalf("ProcessEvent returned error: %v", err)
	}
	if subjects := mock.subjects(); len(subjects) != 0 {
		t.Fatalf("expected no publishes for a non-bool result, got %v", subjects)
	}
}

// TestProcessEventCETypeSlashQuirkPinsLiteralSubject pins the routing quirk: a
// matching filter with target "CE_TYPE/" publishes to the literal subject
// "CE_TYPE/", not to the event type (ProcessEvent compares targets exactly).
func TestProcessEventCETypeSlashQuirkPinsLiteralSubject(t *testing.T) {
	mock := installPublishMock(t, []config.FilterRule{
		{Name: "quirky", Target: "CE_TYPE/", Cel: "type = 'healthcat.tekton'"},
	}, nil, nil)

	if err := callProcessEvent(t, newEvent("healthcat.tekton", "src")); err != nil {
		t.Fatalf("ProcessEvent returned error: %v", err)
	}
	subjects := mock.subjects()
	if len(subjects) != 1 || subjects[0] != "CE_TYPE/" {
		t.Fatalf("expected publish to literal subject CE_TYPE/, got %v", subjects)
	}
}

// TestProcessEventParseErrorPublishesNothing pins the parse-failure path end to
// end: a filter that cannot parse is skipped, nothing is published, and a
// failure notification is surfaced.
func TestProcessEventParseErrorPublishesNothing(t *testing.T) {
	postsBefore := atomic.LoadInt32(&notifyPosts)
	mock := installPublishMock(t, []config.FilterRule{
		{Name: "bad", Target: "CE_TYPE", Cel: "this is not valid cel at all ((("},
	}, nil, nil)

	if err := callProcessEvent(t, newEvent("healthcat.tekton", "src")); err != nil {
		t.Fatalf("ProcessEvent returned error: %v", err)
	}
	if subjects := mock.subjects(); len(subjects) != 0 {
		t.Fatalf("expected no publishes after parse failure, got %v", subjects)
	}
	if !waitFor(t, 3*time.Second, func() bool {
		return atomic.LoadInt32(&notifyPosts) > postsBefore
	}) {
		t.Fatal("expected a failure notification for the parse error")
	}
}

// TestProcessEventPublishErrorNotifies pins that a synchronous PublishAsync
// failure is both returned to the caller and surfaced via notification.
func TestProcessEventPublishErrorNotifies(t *testing.T) {
	pubErr := errors.New("publish boom")
	postsBefore := atomic.LoadInt32(&notifyPosts)
	installPublishMock(t, []config.FilterRule{
		{Name: "tekton", Target: "CE_TYPE", Cel: "type = 'healthcat.tekton'"},
	}, pubErr, nil)

	err := callProcessEvent(t, newEvent("healthcat.tekton", "src"))
	if err == nil {
		t.Fatal("expected the PublishAsync error to be returned")
	}
	if err.Error() != pubErr.Error() {
		t.Errorf("expected returned error %q, got %q", pubErr.Error(), err.Error())
	}
	if !waitFor(t, 3*time.Second, func() bool {
		return atomic.LoadInt32(&notifyPosts) > postsBefore
	}) {
		t.Fatal("expected a failure notification for the publish error")
	}
}

// TestProcessEventAckErrorReturnsNil pins the asymmetry in current behavior: a
// publish whose ack future delivers an error returns nil (the error is swallowed
// into a notification), unlike a synchronous PublishAsync failure.
func TestProcessEventAckErrorReturnsNil(t *testing.T) {
	ackErr := errors.New("ack boom")
	postsBefore := atomic.LoadInt32(&notifyPosts)
	installPublishMock(t, []config.FilterRule{
		{Name: "tekton", Target: "CE_TYPE", Cel: "type = 'healthcat.tekton'"},
	}, nil, ackErr)

	if err := callProcessEvent(t, newEvent("healthcat.tekton", "src")); err != nil {
		t.Fatalf("ack error should be swallowed into a notification and return nil, got: %v", err)
	}
	if !waitFor(t, 3*time.Second, func() bool {
		return atomic.LoadInt32(&notifyPosts) > postsBefore
	}) {
		t.Fatal("expected a failure notification for the ack error")
	}
}
