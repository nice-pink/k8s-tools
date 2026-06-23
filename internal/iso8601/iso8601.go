// Package iso8601 parses a restricted subset of ISO 8601 durations.
//
// Accepted grammar: P[nD][T[nH][nM][nS]]
//   - Integer fields only (no fractions, no years, no months).
//   - At least one of D/H/M/S must be present ("P" alone is rejected).
//   - If the T designator is present, at least one of H/M/S must follow
//     ("PT" and "P1DT" are rejected).
//
// Examples: PT30S=30s, PT5M=5m, PT1H30M=1h30m, P1D=24h, P1DT2H30M=26h30m.
package iso8601

import (
	"fmt"
	"regexp"
	"strconv"
	"time"

	"gopkg.in/yaml.v3"
)

// Duration is a scalar wrapper around time.Duration, matching the shape of
// config.Duration so the two types are interchangeable in YAML structs.
type Duration time.Duration

// D returns the underlying time.Duration.
func (d Duration) D() time.Duration { return time.Duration(d) }

// UnmarshalYAML implements yaml.Unmarshaler for Duration.
func (d *Duration) UnmarshalYAML(value *yaml.Node) error {
	parsed, err := Parse(value.Value)
	if err != nil {
		return err
	}
	*d = Duration(parsed)
	return nil
}

// iso8601Re matches the P[nD][T[nH][nM][nS]] grammar.
// Groups: 1=days, 2=T-segment, 3=hours, 4=minutes, 5=seconds.
var iso8601Re = regexp.MustCompile(`^P(?:(\d+)D)?(T(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?)?$`)

// Parse converts an ISO 8601 duration string to time.Duration.
// Returns an error for any string outside the accepted grammar.
func Parse(s string) (time.Duration, error) {
	m := iso8601Re.FindStringSubmatch(s)
	if m == nil {
		return 0, fmt.Errorf("iso8601: %q is not a valid ISO 8601 duration; accepted form: P[nD][T[nH][nM][nS]] (e.g. PT30S, P1DT2H30M); Go-style durations (e.g. \"5m\") are not accepted", s)
	}

	days, tSeg, hours, mins, secs := m[1], m[2], m[3], m[4], m[5]

	// At least one numeric field must be present (reject "P").
	if days == "" && hours == "" && mins == "" && secs == "" {
		return 0, fmt.Errorf("iso8601: %q has no duration fields; accepted form: P[nD][T[nH][nM][nS]] (e.g. PT30S)", s)
	}

	// If T is present at least one of H/M/S must be present (reject "PT", "P1DT").
	if tSeg != "" && hours == "" && mins == "" && secs == "" {
		return 0, fmt.Errorf("iso8601: %q has a T designator but no H/M/S fields (e.g. use PT30S not PT)", s)
	}

	var total time.Duration

	if days != "" {
		n, err := strconv.ParseInt(days, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("iso8601: invalid days in %q: %w", s, err)
		}
		total += time.Duration(n) * 24 * time.Hour
	}
	if hours != "" {
		n, err := strconv.ParseInt(hours, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("iso8601: invalid hours in %q: %w", s, err)
		}
		total += time.Duration(n) * time.Hour
	}
	if mins != "" {
		n, err := strconv.ParseInt(mins, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("iso8601: invalid minutes in %q: %w", s, err)
		}
		total += time.Duration(n) * time.Minute
	}
	if secs != "" {
		n, err := strconv.ParseInt(secs, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("iso8601: invalid seconds in %q: %w", s, err)
		}
		total += time.Duration(n) * time.Second
	}

	return total, nil
}
