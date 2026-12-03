package logger

import (
	"testing"

	"github.com/rs/zerolog"
)

// TestLevelFor pins the documented level strings and the fallback for anything
// else. init() applies this mapping once at boot via zerolog.SetGlobalLevel;
// extracting the switch makes it directly testable.
func TestLevelFor(t *testing.T) {
	cases := []struct {
		in   string
		want zerolog.Level
	}{
		{"info", zerolog.InfoLevel},
		{"debug", zerolog.DebugLevel},
		{"warn", zerolog.WarnLevel},
		{"error", zerolog.ErrorLevel},
		{"fatal", zerolog.FatalLevel},
		{"panic", zerolog.PanicLevel},
		{"no", zerolog.NoLevel},
		{"disabled", zerolog.Disabled},
		{"trace", zerolog.TraceLevel},
		{"", zerolog.InfoLevel},
		{"verbose", zerolog.InfoLevel},
		{"INFO", zerolog.InfoLevel}, // case-sensitive: uppercase falls back to info
	}

	for _, c := range cases {
		if got := levelFor(c.in); got != c.want {
			t.Errorf("levelFor(%q) = %v, want %v", c.in, got, c.want)
		}
	}
}

// TestMyLoggerUsable pins that the package-global logger is usable after init:
// it writes without panicking across the level methods a caller would use.
// Output cannot be captured after init (it writes to stdout), so usability is
// asserted by not panicking.
func TestMyLoggerUsable(t *testing.T) {
	MyLogger.Info().Msg("logger smoke test")
	MyLogger.Debug().Msg("logger debug smoke test")
	MyLogger.Warn().Msg("logger warn smoke test")
	MyLogger.Error().Msg("logger error smoke test")
}
