package nats

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/dgeorgievski/cloudevents-nats-proxy/pkg/config"
)

// TestParseRoutingFiltersSkipsBadCEL verifies a filter whose CEL fails to parse
// is skipped (notification surfaced, others kept) rather than aborting boot.
func TestParseRoutingFiltersSkipsBadCEL(t *testing.T) {
	postsBefore := atomic.LoadInt32(&notifyPosts)
	filters := []config.FilterRule{
		{Name: "good-1", Target: "CE_TYPE", Cel: "type = 'healthcat.tekton'"},
		{Name: "bad", Target: "CE_TYPE", Cel: "this is not valid cel at all ((("},
		{Name: "good-2", Target: "CE_TYPE", Cel: "type = 'healthcat.argocd'"},
	}

	parsed := parseRoutingFilters(filters)
	if len(parsed) != 2 {
		t.Fatalf("expected 2 parsed filters (bad skipped), got %d", len(parsed))
	}
	if parsed[0].name != "good-1" || parsed[1].name != "good-2" {
		t.Errorf("unexpected survivors: %+v", parsed)
	}

	if !waitFor(t, 3*time.Second, func() bool {
		return atomic.LoadInt32(&notifyPosts) > postsBefore
	}) {
		t.Fatal("expected a failure notification for the unparsable filter")
	}
}

// TestParseRoutingFiltersValid verifies every valid filter parses, in order,
// and carries its name/target through to the parsed entry.
func TestParseRoutingFiltersValid(t *testing.T) {
	filters := []config.FilterRule{
		{Name: "tekton", Target: "CE_TYPE", Cel: "type = 'healthcat.tekton'"},
		{Name: "argocd", Target: "subject.argocd", Cel: "type = 'healthcat.argocd'"},
	}

	parsed := parseRoutingFilters(filters)
	if len(parsed) != 2 {
		t.Fatalf("expected 2 parsed filters, got %d", len(parsed))
	}
	if parsed[0].name != "tekton" || parsed[0].target != "CE_TYPE" {
		t.Errorf("parsed[0] = %+v, want name tekton target CE_TYPE", parsed[0])
	}
	if parsed[1].name != "argocd" || parsed[1].target != "subject.argocd" {
		t.Errorf("parsed[1] = %+v, want name argocd target subject.argocd", parsed[1])
	}
}

// TestCELMultipleMatches verifies several rules can match the same event and
// are all kept (count, not just 1 vs 0).
func TestCELMultipleMatches(t *testing.T) {
	filters := []config.FilterRule{
		{Name: "a", Target: "a.example", Cel: "type = 'healthcat.tekton'"},
		{Name: "b", Target: "b.example", Cel: "type = 'healthcat.tekton'"},
		{Name: "c", Target: "c.example", Cel: "type = 'healthcat.argocd'"},
	}

	parsed := parseRoutingFilters(filters)
	if got := evalCount(parsed, newEvent("healthcat.tekton", "src")); got != 2 {
		t.Fatalf("expected 2 matching rules, got %d", got)
	}
}

// TestCELNonBoolResult pins that Evaluate can return a non-bool (here a string)
// — the case ProcessEvent's default: arm handles by publishing nothing.
func TestCELNonBoolResult(t *testing.T) {
	filters := []config.FilterRule{
		{Name: "left", Target: "CE_TYPE", Cel: "left(type, 16)"},
	}

	parsed := parseRoutingFilters(filters)
	if len(parsed) != 1 {
		t.Fatalf("expected 1 parsed filter, got %d", len(parsed))
	}
	res, err := parsed[0].exp.Evaluate(newEvent("healthcat.tekton", "src"))
	if err != nil {
		t.Fatalf("Evaluate returned error: %v", err)
	}
	if _, ok := res.(string); !ok {
		t.Fatalf("expected string result from left(), got %T (%v)", res, res)
	}
}

// TestRoutingCETypeSlashQuirk pins the current (quirky) routing behavior: a
// filter whose target is "CE_TYPE/" does NOT resolve to the event type, because
// ProcessEvent compares ce.target == "CE_TYPE" exactly. Such events would
// publish to the literal subject "CE_TYPE/". Do not "fix" this here — surface
// it to the maintainer instead.
func TestRoutingCETypeSlashQuirk(t *testing.T) {
	filters := []config.FilterRule{
		{Name: "quirky", Target: "CE_TYPE/", Cel: "type = 'healthcat.tekton'"},
	}

	parsed := parseRoutingFilters(filters)
	if len(parsed) != 1 {
		t.Fatalf("expected 1 parsed filter, got %d", len(parsed))
	}
	if parsed[0].target == "CE_TYPE" {
		t.Fatal("test is meaningless: target was normalized away from CE_TYPE/")
	}
	res, err := parsed[0].exp.Evaluate(newEvent("healthcat.tekton", "src"))
	if err != nil {
		t.Fatalf("Evaluate returned error: %v", err)
	}
	if res != true {
		t.Fatalf("expected matching filter to evaluate true, got %v", res)
	}
}
