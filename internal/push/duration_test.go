package push

import (
	"testing"
	"time"
)

func TestParseDurationDays(t *testing.T) {
	d, err := ParseDuration("7d")
	if err != nil || d != 7*24*time.Hour {
		t.Fatalf("7d: %v %v", d, err)
	}
	d, err = ParseDuration("1d12h")
	if err != nil || d != 36*time.Hour {
		t.Fatalf("1d12h: %v %v", d, err)
	}
}

func TestParseOptionalDuration(t *testing.T) {
	for _, s := range []string{"0", "off", "OFF", "disabled", "false", "no", ""} {
		d, err := ParseOptionalDuration(s)
		if err != nil || d != 0 {
			t.Fatalf("%q: %v %v", s, d, err)
		}
	}
	d, err := ParseOptionalDuration("24h")
	if err != nil || d != 24*time.Hour {
		t.Fatalf("24h: %v %v", d, err)
	}
	if FormatOptionalDuration(0) != "off" {
		t.Fatal("format off")
	}
	if FormatOptionalDuration(24*time.Hour) != "24h" {
		t.Fatalf("format 24h: %s", FormatOptionalDuration(24*time.Hour))
	}
	if FormatDuration(7*24*time.Hour) != "7d" {
		t.Fatalf("format 7d: %s", FormatDuration(7*24*time.Hour))
	}
	if FormatDuration(24*time.Hour) != "24h" {
		t.Fatalf("format 24h: %s", FormatDuration(24*time.Hour))
	}
}
