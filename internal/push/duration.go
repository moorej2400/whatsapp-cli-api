package push

import (
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode"
)

// ParseDuration parses human-friendly durations used by webhook CLI settings.
// Accepts Go durations (e.g. "30m", "1h30m", "90s"), day suffixes ("7d", "1d12h"),
// and bare integers as minutes (e.g. "30" => 30m). Returns an error for empty,
// zero, or negative values.
func ParseDuration(s string) (time.Duration, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, fmt.Errorf("duration cannot be empty")
	}
	// Bare integer => minutes (convenient for "30" meaning 30m).
	if isAllDigits(s) {
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil || n <= 0 {
			return 0, fmt.Errorf("invalid duration %q: must be a positive number of minutes", s)
		}
		return time.Duration(n) * time.Minute, nil
	}
	d, err := parseDurationWithDays(s)
	if err != nil {
		return 0, fmt.Errorf("invalid duration %q (examples: 30m, 1h, 7d, 1h30m)", s)
	}
	if d <= 0 {
		return 0, fmt.Errorf("duration must be positive")
	}
	return d, nil
}

// ParseOptionalDuration is like ParseDuration but treats "", "0", "off", "false",
// "no", and "disabled" as a disabled (zero) duration.
func ParseOptionalDuration(s string) (time.Duration, error) {
	s = strings.TrimSpace(strings.ToLower(s))
	switch s {
	case "", "0", "off", "false", "no", "disabled", "none":
		return 0, nil
	}
	return ParseDuration(s)
}

// parseDurationWithDays accepts Go durations plus a "d" (day) unit, e.g. "7d", "1d12h".
func parseDurationWithDays(s string) (time.Duration, error) {
	if !strings.Contains(s, "d") {
		return time.ParseDuration(s)
	}
	var total time.Duration
	rest := s
	for rest != "" {
		i := 0
		for i < len(rest) && (rest[i] == '.' || (rest[i] >= '0' && rest[i] <= '9')) {
			i++
		}
		if i == 0 || i >= len(rest) {
			return 0, fmt.Errorf("bad duration")
		}
		num := rest[:i]
		unit := rest[i]
		rest = rest[i+1:]
		f, err := strconv.ParseFloat(num, 64)
		if err != nil {
			return 0, err
		}
		switch unit {
		case 'd':
			total += time.Duration(f * float64(24*time.Hour))
		case 'h':
			total += time.Duration(f * float64(time.Hour))
		case 'm':
			total += time.Duration(f * float64(time.Minute))
		case 's':
			total += time.Duration(f * float64(time.Second))
		default:
			// Fall back for units like "ms", "us", "ns" by re-parsing the remainder with Go.
			return time.ParseDuration(s)
		}
	}
	return total, nil
}

func isAllDigits(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if !unicode.IsDigit(r) {
			return false
		}
	}
	return true
}

// FormatDuration renders d in a compact form suitable for CLI/JSON output.
func FormatDuration(d time.Duration) string {
	if d <= 0 {
		return ""
	}
	// Prefer days only for multi-day spans (keep 24h as "24h", not "1d").
	if d >= 48*time.Hour && d%(24*time.Hour) == 0 {
		return fmt.Sprintf("%dd", int(d/(24*time.Hour)))
	}
	if d%time.Hour == 0 {
		return fmt.Sprintf("%dh", int(d/time.Hour))
	}
	if d%time.Minute == 0 {
		return fmt.Sprintf("%dm", int(d/time.Minute))
	}
	return d.String()
}

// FormatOptionalDuration renders d, or "off" when d <= 0.
func FormatOptionalDuration(d time.Duration) string {
	if d <= 0 {
		return "off"
	}
	return FormatDuration(d)
}
