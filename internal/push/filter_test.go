package push

import (
	"testing"
	"time"
)

func TestSuppressNoisyDefaults(t *testing.T) {
	recv := NewMessage(EventMessageReceived, "M1", "15551230001@s.whatsapp.net", "A",
		"15551230001@s.whatsapp.net", "A", false, false, 0, "hi", "", "")
	sent := NewMessage(EventMessageSent, "M2", "15551230001@s.whatsapp.net", "A",
		"me@s.whatsapp.net", "Me", false, true, 0, "bye", "", "")
	react := NewEvent(EventMessageReaction, "r1", 0).With("emoji", "👍").With("from_me", false)
	sticker := NewMessage(EventMessageReceived, "S1", "15551230001@s.whatsapp.net", "A",
		"15551230001@s.whatsapp.net", "A", false, false, 0, "", "sticker", "")

	star := []string{"*"}
	msgStar := []string{"message.*"}
	defaults := []string{EventMessageReceived}

	if SuppressNoisy(recv, star, false) || SuppressNoisy(recv, defaults, false) {
		t.Error("plain incoming must not be suppressed")
	}
	if !SuppressNoisy(sent, star, false) || !SuppressNoisy(sent, msgStar, false) || !SuppressNoisy(sent, defaults, false) {
		t.Error("message.sent must be suppressed under wildcards/default")
	}
	if SuppressNoisy(sent, []string{EventMessageSent}, false) {
		t.Error("exact message.sent opt-in must not suppress")
	}
	if !SuppressNoisy(react, star, false) || !SuppressNoisy(react, msgStar, false) {
		t.Error("reactions must be suppressed under wildcards")
	}
	if SuppressNoisy(react, []string{EventMessageReaction}, false) {
		t.Error("exact message.reaction opt-in must not suppress")
	}
	if !SuppressNoisy(sticker, star, false) || !SuppressNoisy(sticker, defaults, false) {
		t.Error("stickers must be suppressed by default")
	}
	if SuppressNoisy(sticker, defaults, true) {
		t.Error("IncludeStickers must allow stickers through")
	}
	if !QualifyingIncoming(recv) || QualifyingIncoming(sent) || QualifyingIncoming(react) || QualifyingIncoming(sticker) {
		t.Error("QualifyingIncoming mismatch")
	}
}

func TestNoisyEventsNotDeliveredUnderStar(t *testing.T) {
	m := newMock(200)
	defer m.srv.Close()
	p := New(Config{URL: m.srv.URL, Secret: testSecret, Events: []string{"*"}})
	p.Enqueue(NewMessage(EventMessageSent, "OUT", "15551230001@s.whatsapp.net", "A",
		"me@s.whatsapp.net", "Me", false, true, 0, "loop", "", ""))
	p.Enqueue(NewEvent(EventMessageReaction, "r", 0).WithChat("15551230001@s.whatsapp.net", "A", false).
		With("message_id", "M1").With("emoji", "👍"))
	p.Enqueue(NewMessage(EventMessageReceived, "ST", "15551230001@s.whatsapp.net", "A",
		"15551230001@s.whatsapp.net", "A", false, false, 0, "", "sticker", ""))
	p.Enqueue(sampleEvent()) // qualifying incoming
	p.Close()
	if m.count() != 1 || m.events()[0]["event"] != "message.received" {
		t.Fatalf("want only the qualifying incoming, got %v", m.events())
	}
}

func TestExplicitSentAndReactionStillDeliver(t *testing.T) {
	m := newMock(200)
	defer m.srv.Close()
	p := New(Config{URL: m.srv.URL, Secret: testSecret, Events: []string{EventMessageSent, EventMessageReaction}})
	p.Enqueue(NewMessage(EventMessageSent, "OUT", "15551230001@s.whatsapp.net", "A",
		"me@s.whatsapp.net", "Me", false, true, 0, "ok", "", ""))
	p.Enqueue(NewEvent(EventMessageReaction, "r", 0).WithChat("15551230001@s.whatsapp.net", "A", false).
		With("message_id", "M1").With("emoji", "🎉"))
	p.Close()
	if m.count() != 2 {
		t.Fatalf("want 2 explicit opt-in deliveries, got %d", m.count())
	}
}

func TestIncludeStickersEnvAndDelivery(t *testing.T) {
	cfg := ConfigFromEnv(func(k string) string {
		switch k {
		case EnvURL:
			return "https://example.com/hook"
		case EnvSecret:
			return "s"
		case EnvIncludeStickers:
			return "true"
		default:
			return ""
		}
	}, nil)
	if !cfg.IncludeStickers {
		t.Fatal("GROKBOT_PUSH_INCLUDE_STICKERS=true must set IncludeStickers")
	}
	cfgOff := ConfigFromEnv(func(k string) string {
		if k == EnvURL {
			return "https://example.com/hook"
		}
		if k == EnvSecret {
			return "s"
		}
		return ""
	}, nil)
	if cfgOff.IncludeStickers {
		t.Fatal("IncludeStickers must default to false")
	}

	m := newMock(200)
	defer m.srv.Close()
	p := New(Config{URL: m.srv.URL, Secret: testSecret, IncludeStickers: true})
	sticker := NewMessage(EventMessageReceived, "ST", "15551230001@s.whatsapp.net", "A",
		"15551230001@s.whatsapp.net", "A", false, false, 0, "", "sticker", "")
	p.Enqueue(sticker)
	p.Close()
	if m.count() != 1 || m.events()[0]["media_type"] != "sticker" {
		t.Fatalf("IncludeStickers must deliver sticker alerts: %v", m.events())
	}
}

func TestParseDuration(t *testing.T) {
	for _, c := range []struct {
		in   string
		want time.Duration
	}{
		{"30m", 30 * time.Minute},
		{"1h", time.Hour},
		{"1h30m", 90 * time.Minute},
		{"90s", 90 * time.Second},
		{"30", 30 * time.Minute},
	} {
		got, err := ParseDuration(c.in)
		if err != nil || got != c.want {
			t.Errorf("ParseDuration(%q)=%v %v, want %v", c.in, got, err, c.want)
		}
	}
	for _, bad := range []string{"", "0", "-5m", "nope", "0s"} {
		if _, err := ParseDuration(bad); err == nil {
			t.Errorf("ParseDuration(%q) should fail", bad)
		}
	}
}
