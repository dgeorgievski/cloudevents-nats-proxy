package nats

import (
	"strings"

	"github.com/dgeorgievski/cloudevents-nats-proxy/pkg/config"
)

// RouteKnown reports whether the configured streams cover the given NATS
// subject. It is the route-coverage gate of the ingest contract: a valid,
// authorized event whose type no configured stream covers answers 422
// no_route instead of surfacing as an indistinct 500 publish failure.
//
// Two escapes keep the gate from rejecting events it cannot judge:
//   - DumpEvents debug mode: nothing is published, so no route assertion is
//     made (always true).
//   - No streams configured: there is nothing to assert against; JetStream
//     still surfaces real publish failures as 500 (always true).
//
// The check is config-derived — the same config.Conf.Nats.StreamsConfig that
// SetupStreamsConsumers provisions streams from — so it agrees with
// provisioned streams by construction; out-of-band streams are deliberately
// not consulted (documented limitation).
func RouteKnown(subject string) bool {
	if config.Conf.Nats.DumpEvents != nil && config.Conf.Nats.DumpEvents.PrintReqFields {
		return true
	}

	if len(config.Conf.Nats.StreamsConfig) == 0 {
		return true
	}

	for _, sc := range config.Conf.Nats.StreamsConfig {
		for _, pattern := range sc.Subjects {
			if subjectMatchesNATS(subject, pattern) {
				return true
			}
		}
	}

	return false
}

// subjectMatchesNATS reports whether a JetStream stream subject pattern covers
// the subject, using standard NATS wildcard semantics: "*" matches exactly one
// token, ">" matches one or more trailing tokens and is valid only in the last
// position. Tokens are dot-separated and compared whole.
func subjectMatchesNATS(subject, pattern string) bool {
	p := strings.Split(pattern, ".")
	s := strings.Split(subject, ".")

	for i, tok := range p {
		if tok == ">" {
			// ">" is valid only in the last position and needs at least one
			// trailing subject token.
			return i == len(p)-1 && len(s) > i
		}
		if i >= len(s) {
			return false
		}
		if tok != "*" && tok != s[i] {
			return false
		}
	}

	return len(p) == len(s)
}
