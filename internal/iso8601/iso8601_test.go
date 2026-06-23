package iso8601_test

import (
	"testing"
	"time"

	"github.com/nice-pink/deploy-observer/internal/iso8601"
)

func TestParse(t *testing.T) {
	t.Parallel()

	accept := []struct {
		input string
		want  time.Duration
	}{
		{"PT30S", 30 * time.Second},
		{"PT5M", 5 * time.Minute},
		{"PT1H30M", 90 * time.Minute},
		{"P1D", 24 * time.Hour},
		{"P1DT2H30M", 26*time.Hour + 30*time.Minute},
		{"PT0S", 0},
		{"PT1H", time.Hour},
		{"PT1S", time.Second},
		{"P2DT3H4M5S", 2*24*time.Hour + 3*time.Hour + 4*time.Minute + 5*time.Second},
		{"P10D", 240 * time.Hour},
	}

	for _, tc := range accept {
		tc := tc
		t.Run("accept_"+tc.input, func(t *testing.T) {
			t.Parallel()
			got, err := iso8601.Parse(tc.input)
			if err != nil {
				t.Fatalf("Parse(%q) unexpected error: %v", tc.input, err)
			}
			if got != tc.want {
				t.Fatalf("Parse(%q) = %v; want %v", tc.input, got, tc.want)
			}
		})
	}

	reject := []string{
		"P",
		"PT",
		"P1DT",
		"P1Y",
		"P2M",
		"PT1.5S",
		"5m",
		"",
		"PT1.5M",
		"P1Y2M3DT4H",
		"1H",
		"T1H",
		"P-1D",
		"INVALID",
	}

	for _, input := range reject {
		input := input
		t.Run("reject_"+input, func(t *testing.T) {
			t.Parallel()
			_, err := iso8601.Parse(input)
			if err == nil {
				t.Fatalf("Parse(%q) expected error, got nil", input)
			}
		})
	}
}

func TestDurationD(t *testing.T) {
	t.Parallel()
	d := iso8601.Duration(5 * time.Minute)
	if got := d.D(); got != 5*time.Minute {
		t.Fatalf("D() = %v; want %v", got, 5*time.Minute)
	}
}
