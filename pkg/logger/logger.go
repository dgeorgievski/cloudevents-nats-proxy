package logger

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/dgeorgievski/cloudevents-nats-proxy/pkg/config"
	"github.com/rs/zerolog"
)

var MyLogger zerolog.Logger

// levelFor maps the configured log-level string to a zerolog.Level.
// https://pkg.go.dev/github.com/rs/zerolog@v1.29.1#Level
func levelFor(s string) zerolog.Level {
	switch s {
	case "info":
		return zerolog.InfoLevel
	case "debug":
		return zerolog.DebugLevel
	case "warn":
		return zerolog.WarnLevel
	case "error":
		return zerolog.ErrorLevel
	case "fatal":
		return zerolog.FatalLevel
	case "panic":
		return zerolog.PanicLevel
	case "no":
		return zerolog.NoLevel
	case "disabled":
		return zerolog.Disabled
	case "trace":
		return zerolog.TraceLevel
	default:
		return zerolog.InfoLevel
	}
}

func init() {
	zerolog.SetGlobalLevel(levelFor(config.Conf.Server.LogLevel))

	output := zerolog.ConsoleWriter{Out: os.Stdout, TimeFormat: time.RFC3339}
	output.FormatLevel = func(i interface{}) string {
		return strings.ToUpper(fmt.Sprintf("| %-6s|", i))
	}

	output.FormatMessage = func(i interface{}) string {
		return fmt.Sprintf(" %s |", i)
	}

	// short file:line format
	zerolog.CallerMarshalFunc = func(pc uintptr, file string, line int) string {
		short := file
		for i := len(file) - 1; i > 0; i-- {
			if file[i] == '/' {
				short = file[i+1:]
				break
			}
		}
		file = short
		return file + ":" + strconv.Itoa(line)
	}

	MyLogger = zerolog.New(output).
		With().
		Timestamp().
		Caller().
		Logger()

	MyLogger.Info().Msg("Created logger")
}
