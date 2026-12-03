package version

import (
	"regexp"
	"testing"
)

// semVerShape mirrors SemVer 2.0.0: MAJOR.MINOR.PATCH with an optional
// hyphenated prerelease (e.g. 1.16.18, 1.16.18-rc.1).
var semVerShape = regexp.MustCompile(`^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$`)

// TestVersionMatchesSemVerShape pins that the release string carried through
// pkg/version is a well-formed SemVer 2.0.0 value.
func TestVersionMatchesSemVerShape(t *testing.T) {
	if !semVerShape.MatchString(VERSION) {
		t.Errorf("VERSION %q does not match SemVer shape %s", VERSION, semVerShape.String())
	}
}

// TestRevisionNonEmpty pins that REVISION is populated (it is "unknown" in
// source; the build injects the commit via -ldflags -X). Only non-emptiness is
// asserted — the build-time value is out of test scope.
func TestRevisionNonEmpty(t *testing.T) {
	if REVISION == "" {
		t.Error("REVISION must be non-empty")
	}
}
