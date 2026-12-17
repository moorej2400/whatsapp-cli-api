package push

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const testSecret = "test-secret-not-real"

type rec struct {
	body []byte
	hdr  http.Header
}

type mock struct {
	mu       sync.Mutex
	reqs     []rec
	srv      *httptest.Server
	statuses []int // statuses for successive requests; the last one repeats
}

func newMock(statuses ...int) *mock {
	m := &mock{statuses: statuses}
	m.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		m.mu.Lock()
		i := len(m.reqs)
		m.reqs = append(m.reqs, rec{b, r.Header.Clone()})
		st := m.statuses[len(m.statuses)-1]
		if i < len(m.statuses) {
			st = m.statuses[i]
		}
		m.mu.Unlock()
		w.WriteHeader(st)
	}))
	return m
}
func (m *mock) count() int { m.mu.Lock(); defer m.mu.Unlock(); return len(m.reqs) }

func (m *mock) events() []map[string]any {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []map[string]any
	for _, r := range m.reqs {
		var v map[string]any
		_ = json.Unmarshal(r.body, &v)
		out = append(out, v)
	}
	return out
}

func sampleEvent() Event {
	return NewMessage(EventMessageReceived, "3EB0TESTID", "1234567890@s.whatsapp.net", "Test Chat",
		"1234567890@s.whatsapp.net", "Test Sender", false, false, 1762300000, "hello", "image", "QUOTED1")
}

func TestPayloadAndSignatures(t *testing.T) {
	m := newMock(200)
	defer m.srv.Close()
	p := New(Config{URL: m.srv.URL, Secret: testSecret})
	p.Enqueue(sampleEvent())
	p.Close()

	if m.count() != 1 {
		t.Fatalf("want exactly 1 POST, got %d", m.count())
	}
	r := m.reqs[0]
	var got map[string]any
	if err := json.Unmarshal(r.body, &got); err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"event": "message.received", "event_id": "message.received:3EB0TESTID", "message_id": "3EB0TESTID",
		"chat_jid": "1234567890@s.whatsapp.net", "chat_name": "Test Chat", "sender_jid": "1234567890@s.whatsapp.net",
		"sender_name": "Test Sender", "is_group": false, "from_me": false, "timestamp": "2025-11-04T23:46:40Z",
		"text": "hello", "media_type": "image", "quoted_message_id": "QUOTED1",
	}
	if len(got) != len(want) {
		t.Fatalf("payload keys: got %v", got)
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("payload[%s] = %v, want %v", k, got[k], v)
		}
	}
	// GitHub-style header (what Grok Bot routine webhooks verify) and the legacy header.
	want256 := Sign(testSecret, r.body)
	if r.hdr.Get("X-Hub-Signature-256") != want256 || !strings.HasPrefix(want256, "sha256=") {
		t.Errorf("bad X-Hub-Signature-256 %q", r.hdr.Get("X-Hub-Signature-256"))
	}
	if r.hdr.Get("X-Signature") != want256 {
		t.Errorf("bad X-Signature %q", r.hdr.Get("X-Signature"))
	}
	if r.hdr.Get("Content-Type") != "application/json" || r.hdr.Get("X-Event-Type") != "message.received" ||
		r.hdr.Get("X-Delivery-Id") != "message.received:3EB0TESTID" {
		t.Errorf("bad headers: %v", r.hdr)
	}
	if Sign("other", r.body) == r.hdr.Get("X-Hub-Signature-256") {
		t.Error("signature verified with wrong secret")
	}
}

func TestSignKnownVector(t *testing.T) {
	// RFC 4231 style check, same algorithm GitHub documents for X-Hub-Signature-256.
	got := Sign("It's a Secret to Everybody", []byte("Hello, World!"))
	if got != "sha256=757107ea0eb2509fc211221cce984b8a37570b6d7586c22c46f4379c8b043e17" {
		t.Errorf("HMAC vector mismatch: %s", got)
	}
}

func TestOptionalFieldsOmitted(t *testing.T) {
	e := NewMessage(EventMessageReceived, "id", "c@g.us", "G", "s@s.whatsapp.net", "S", true, false, 0, "t", "", "")
	b, _ := json.Marshal(e)
	if strings.Contains(string(b), "media_type") || strings.Contains(string(b), "quoted_message_id") {
		t.Errorf("empty optional fields should be omitted: %s", b)
	}
	if !strings.Contains(string(b), `"is_group":true`) {
		t.Errorf("missing is_group: %s", b)
	}
}

func TestDefaultEventsIsMessageReceivedOnly(t *testing.T) {
	m := newMock(200)
	defer m.srv.Close()
	p := New(Config{URL: m.srv.URL, Secret: testSecret}) // Events unset => default
	for _, ev := range AllEvents {
		switch ev {
		case EventMessageReceived, EventMessageBatch:
			// message.batch is the delayed form of message.received and shares its enablement
			if !p.Enabled(ev) {
				t.Errorf("%s must be on by default", ev)
			}
		default:
			if p.Enabled(ev) {
				t.Errorf("%s must be off by default", ev)
			}
		}
	}
	p.Close()
}

func TestEachEventTypeEnabledVsDisabled(t *testing.T) {
	for _, ev := range AllEvents {
		ev := ev
		t.Run(ev, func(t *testing.T) {
			// enabled: exactly this one event type listed
			m := newMock(200)
			defer m.srv.Close()
			p := New(Config{URL: m.srv.URL, Secret: testSecret, Events: []string{ev}, CoalesceWindow: 20 * time.Millisecond})
			e := NewEvent(ev, "", 0).WithChat("1234567890@s.whatsapp.net", "C", false).WithSender("1234567890@s.whatsapp.net", "S").
				With("message_ids", []string{"A"}).With("state", "composing")
			p.Enqueue(e)
			p.Close()
			if m.count() != 1 {
				t.Fatalf("enabled: want 1 POST, got %d", m.count())
			}
			if got := m.events()[0]["event"]; got != ev {
				t.Errorf("event = %v want %s", got, ev)
			}
			if m.reqs[0].hdr.Get("X-Hub-Signature-256") != Sign(testSecret, m.reqs[0].body) {
				t.Error("invalid X-Hub-Signature-256")
			}

			// disabled: a different single event is enabled, so this one must not go out
			m2 := newMock(200)
			defer m2.srv.Close()
			other := EventMessageReceived
			if ev == other || ev == EventMessageBatch {
				// message.batch is delivered whenever message.received is enabled
				other = EventCallOffer
			}
			p2 := New(Config{URL: m2.srv.URL, Secret: testSecret, Events: []string{other}, CoalesceWindow: 20 * time.Millisecond})
			p2.Enqueue(e)
			p2.Close()
			if m2.count() != 0 {
				t.Fatalf("disabled: want 0 POSTs, got %d", m2.count())
			}
		})
	}
}

func TestEventPatterns(t *testing.T) {
	for _, c := range []struct {
		pat, ev string
		want    bool
	}{
		{"*", "call.offer", true}, {"message.*", "message.edited", true}, {"message.*", "receipt.read", false},
		{"receipt.read", "receipt.read", true}, {"receipt.read", "receipt.delivered", false}, {"", "x", false},
		{"message.*", "message", false},
	} {
		if matchPattern(c.pat, c.ev) != c.want {
			t.Errorf("matchPattern(%q,%q) != %v", c.pat, c.ev, c.want)
		}
	}
	m := newMock(200)
	defer m.srv.Close()
	p := New(Config{URL: m.srv.URL, Secret: testSecret, Events: []string{"*"}})
	for _, ev := range AllEvents {
		if !p.Enabled(ev) {
			t.Errorf("* must enable %s", ev)
		}
	}
	p.Close()
}

func TestChatAndSenderFilters(t *testing.T) {
	const alice, bob, grp = "15551230001@s.whatsapp.net", "15551230002@s.whatsapp.net", "120363000000000001@g.us"
	ev := func(chat, sender string) Event {
		return NewEvent(EventMessageReceived, "", 0).WithChat(chat, "c", strings.HasSuffix(chat, "@g.us")).WithSender(sender, "s")
	}
	run := func(cfg Config, evs ...Event) int {
		m := newMock(200)
		defer m.srv.Close()
		cfg.URL, cfg.Secret = m.srv.URL, testSecret
		p := New(cfg)
		for _, e := range evs {
			p.Enqueue(e)
		}
		p.Close()
		return m.count()
	}
	all := []Event{ev(alice, alice), ev(bob, bob), ev(grp, alice), ev(grp, bob)}
	if n := run(Config{}, all...); n != 4 {
		t.Errorf("no filters: %d", n)
	}
	if n := run(Config{Chats: []string{"+1 555-123-0001"}}, all...); n != 1 { // phone digits match the JID user part
		t.Errorf("chat allow by digits: %d", n)
	}
	if n := run(Config{Chats: []string{grp}}, all...); n != 2 {
		t.Errorf("chat allow by JID: %d", n)
	}
	if n := run(Config{ExcludeChats: []string{bob}}, all...); n != 3 {
		t.Errorf("chat deny: %d", n)
	}
	if n := run(Config{Chats: []string{grp}, ExcludeChats: []string{grp}}, all...); n != 0 {
		t.Errorf("deny beats allow: %d", n)
	}
	if n := run(Config{Senders: []string{bob}}, all...); n != 2 {
		t.Errorf("sender allow: %d", n)
	}
	if n := run(Config{ExcludeSenders: []string{"15551230001"}}, all...); n != 2 {
		t.Errorf("sender deny: %d", n)
	}
	// device suffix on the JID is ignored; events without chat/sender are not filtered
	if n := run(Config{Chats: []string{alice}}, ev("15551230001:7@s.whatsapp.net", alice)); n != 1 {
		t.Errorf("device suffix: %d", n)
	}
	conn := NewEvent(EventConnectionState, "", 0).With("state", "connected")
	if n := run(Config{Events: []string{"*"}, Chats: []string{alice}, Senders: []string{alice}}, conn); n != 1 {
		t.Errorf("connection.state must bypass chat/sender lists: %d", n)
	}
}

func TestMultipleTargetsOwnSecretsAndEvents(t *testing.T) {
	a, b := newMock(200), newMock(200)
	defer a.srv.Close()
	defer b.srv.Close()
	p := New(Config{
		Events: []string{EventMessageReceived},
		Targets: []Target{
			{Name: "a", URL: a.srv.URL, Secret: "secret-a"},
			{Name: "b", URL: b.srv.URL, Secret: "secret-b", Events: []string{"call.*"}}, // per-target override
		},
	})
	p.Enqueue(sampleEvent())
	p.Enqueue(NewEvent(EventCallOffer, "", 0).With("call_id", "C1"))
	p.Close()
	if a.count() != 1 || b.count() != 1 {
		t.Fatalf("a=%d b=%d, want 1 and 1", a.count(), b.count())
	}
	if a.events()[0]["event"] != "message.received" || b.events()[0]["event"] != "call.offer" {
		t.Error("targets got wrong events")
	}
	if a.reqs[0].hdr.Get("X-Hub-Signature-256") != Sign("secret-a", a.reqs[0].body) ||
		b.reqs[0].hdr.Get("X-Hub-Signature-256") != Sign("secret-b", b.reqs[0].body) {
		t.Error("each target must be signed with its own secret")
	}
}

func TestOneBadTargetDoesNotBlockOthers(t *testing.T) {
	bad, good := newMock(500), newMock(200)
	defer bad.srv.Close()
	defer good.srv.Close()
	p := New(Config{MaxAttempts: 2, Sleep: func(time.Duration) {}, Targets: []Target{
		{Name: "bad", URL: bad.srv.URL, Secret: "x"}, {Name: "good", URL: good.srv.URL, Secret: "y"}}})
	p.Enqueue(sampleEvent())
	p.Close()
	if bad.count() != 2 || good.count() != 1 {
		t.Fatalf("bad=%d good=%d", bad.count(), good.count())
	}
}

func TestTargetsFileAndEnv(t *testing.T) {
	m := newMock(200)
	defer m.srv.Close()
	dir := t.TempDir()
	tf := filepath.Join(dir, "targets.json")
	_ = os.WriteFile(tf, []byte(`{"targets":[{"name":"x","url":"`+m.srv.URL+`","secret":"s1","events":["*"]},{"name":"nosecret","url":"https://example.com"},{"name":"badurl","url":"ftp://x","secret":"s"}]}`), 0o600)
	env := map[string]string{
		EnvURL: m.srv.URL, EnvSecret: "s0", EnvEvents: "message.received, call.offer", EnvTargetsFile: tf,
		EnvChats: "111,222", EnvExcludeChats: "333", EnvSenders: "444", EnvExcludeSenders: "555;666",
		EnvCoalesce: "0.5", EnvPresenceMin: "3",
	}
	cfg := ConfigFromEnv(func(k string) string { return env[k] }, nil)
	if len(cfg.Targets) != 2 || cfg.Targets[0].Name != "default" || cfg.Targets[1].Name != "x" {
		t.Fatalf("targets: %+v", cfg.Targets)
	}
	if len(cfg.Events) != 2 || len(cfg.Chats) != 2 || len(cfg.ExcludeChats) != 1 || len(cfg.Senders) != 1 || len(cfg.ExcludeSenders) != 2 {
		t.Errorf("lists parsed wrong: %+v", cfg)
	}
	if cfg.CoalesceWindow != 500*time.Millisecond || cfg.PresenceMinInterval != 3*time.Second {
		t.Errorf("durations: %v %v", cfg.CoalesceWindow, cfg.PresenceMinInterval)
	}
}

func TestEnvDisabledAndValidation(t *testing.T) {
	get := func(m map[string]string) func(string) string { return func(k string) string { return m[k] } }
	if FromEnv(get(map[string]string{}), nil) != nil {
		t.Fatal("must be nil when nothing is configured")
	}
	if FromEnv(get(map[string]string{EnvSecret: "s", EnvEvents: "*"}), nil) != nil {
		t.Fatal("must stay disabled without a URL")
	}
	if FromEnv(get(map[string]string{EnvURL: "https://example.com/hook"}), nil) != nil {
		t.Error("URL without secret must disable push (no unsigned sends)")
	}
	if FromEnv(get(map[string]string{EnvURL: "ftp://example.com", EnvSecret: "s"}), nil) != nil ||
		FromEnv(get(map[string]string{EnvURL: "not a url", EnvSecret: "s"}), nil) != nil {
		t.Error("invalid URL must disable push")
	}
	p := FromEnv(get(map[string]string{EnvURL: "https://example.com/hook", EnvSecret: "s"}), nil)
	if p == nil {
		t.Fatal("valid env must enable push")
	}
	p.Close()
	var np *Pusher
	np.Enqueue(sampleEvent()) // nil-safe
	np.Close()
	if np.Enabled(EventMessageReceived) {
		t.Error("nil pusher must report disabled")
	}
}

func TestNothingPushedWhenEnvUnset(t *testing.T) {
	m := newMock(200)
	defer m.srv.Close()
	p := FromEnv(func(string) string { return "" }, nil)
	p.Enqueue(sampleEvent())
	time.Sleep(100 * time.Millisecond)
	if m.count() != 0 || p != nil {
		t.Fatal("nothing should be pushed")
	}
}

func TestLoadEnvFile(t *testing.T) {
	dir := t.TempDir()
	f := filepath.Join(dir, "push.env")
	_ = os.WriteFile(f, []byte("# c\n\nGROKBOT_WEBHOOK_URL=https://example.com/h\nexport GROKBOT_WEBHOOK_SECRET=\"quoted secret\"\nGROKBOT_PUSH_EVENTS='*'\nALREADY=fromfile\nbadline\n"), 0o600)
	env := map[string]string{"ALREADY": "fromenv"}
	keys, err := LoadEnvFile(f, func(k string) string { return env[k] }, func(k, v string) error { env[k] = v; return nil })
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 3 || env[EnvSecret] != "quoted secret" || env[EnvEvents] != "*" || env["ALREADY"] != "fromenv" {
		t.Errorf("keys=%v env=%v", keys, env)
	}
	if k, err := LoadEnvFile(filepath.Join(dir, "missing.env"), func(string) string { return "" }, nil); err != nil || k != nil {
		t.Errorf("missing file must be a no-op: %v %v", k, err)
	}
	if w := EnvFilePermWarning(f); w != "" {
		t.Errorf("0600 file should not warn: %s", w)
	}
	_ = os.Chmod(f, 0o644)
	if EnvFilePermWarning(f) == "" {
		t.Error("0644 file should warn")
	}
}

func TestRetryWithBackoffThenSuccess(t *testing.T) {
	m := newMock(500, 503, 200)
	defer m.srv.Close()
	var mu sync.Mutex
	var delays []time.Duration
	p := New(Config{URL: m.srv.URL, Secret: testSecret, BaseDelay: time.Second, MaxDelay: 30 * time.Second,
		Sleep: func(d time.Duration) { mu.Lock(); delays = append(delays, d); mu.Unlock() }})
	p.Enqueue(sampleEvent())
	p.Close()
	if m.count() != 3 {
		t.Fatalf("want 3 attempts, got %d", m.count())
	}
	if len(delays) != 2 || delays[0] != time.Second || delays[1] != 2*time.Second {
		t.Errorf("backoff delays = %v, want [1s 2s]", delays)
	}
	for _, r := range m.reqs {
		if r.hdr.Get("X-Hub-Signature-256") != Sign(testSecret, r.body) {
			t.Error("retry signature invalid")
		}
	}
}

func TestBackoffCapAndGiveUp(t *testing.T) {
	m := newMock(500)
	defer m.srv.Close()
	var delays []time.Duration
	p := New(Config{URL: m.srv.URL, Secret: testSecret, MaxAttempts: 5, BaseDelay: time.Second, MaxDelay: 3 * time.Second,
		Sleep: func(d time.Duration) { delays = append(delays, d) }})
	p.Enqueue(sampleEvent())
	p.Close()
	if m.count() != 5 {
		t.Fatalf("want 5 attempts, got %d", m.count())
	}
	want := []time.Duration{time.Second, 2 * time.Second, 3 * time.Second, 3 * time.Second}
	if len(delays) != len(want) {
		t.Fatalf("delays %v", delays)
	}
	for i := range want {
		if delays[i] != want[i] {
			t.Errorf("delay[%d]=%v want %v", i, delays[i], want[i])
		}
	}
}

func TestClientErrorNotRetried(t *testing.T) {
	m := newMock(401)
	defer m.srv.Close()
	p := New(Config{URL: m.srv.URL, Secret: testSecret, Sleep: func(time.Duration) { t.Error("must not sleep") }})
	p.Enqueue(sampleEvent())
	p.Close()
	if m.count() != 1 {
		t.Fatalf("want 1 attempt for 401, got %d", m.count())
	}
}

func TestUnreachableServerDoesNotCrash(t *testing.T) {
	m := newMock(200)
	url := m.srv.URL
	m.srv.Close()
	var sleeps int32
	p := New(Config{URL: url, Secret: testSecret, MaxAttempts: 3, Sleep: func(time.Duration) { atomic.AddInt32(&sleeps, 1) }})
	e2 := sampleEvent()
	e2.EventID = "other"
	p.Enqueue(sampleEvent())
	p.Enqueue(e2)
	p.Close()
	if atomic.LoadInt32(&sleeps) != 4 {
		t.Errorf("sleeps=%d want 4", sleeps)
	}
	p.Enqueue(sampleEvent()) // after Close: must not panic
}

func TestFailedEventDoesNotBlockNext(t *testing.T) {
	m := newMock(500, 500, 200)
	defer m.srv.Close()
	p := New(Config{URL: m.srv.URL, Secret: testSecret, MaxAttempts: 2, Sleep: func(time.Duration) {}})
	p.Enqueue(sampleEvent())
	e2 := sampleEvent()
	e2.EventID = "SECOND"
	p.Enqueue(e2)
	p.Close()
	if m.count() != 3 || !strings.Contains(string(m.reqs[2].body), "SECOND") {
		t.Fatalf("second event not delivered after first failed: %d reqs", m.count())
	}
}

func TestStableEventIDIsDedupedOnce(t *testing.T) {
	m := newMock(200)
	defer m.srv.Close()
	p := New(Config{URL: m.srv.URL, Secret: testSecret, Events: []string{"message.*"}})
	p.Enqueue(sampleEvent())
	p.Enqueue(sampleEvent()) // same message id, e.g. CLI send + event echo
	p.Close()
	if m.count() != 1 {
		t.Fatalf("duplicate stable id should push once, got %d", m.count())
	}
}

func TestReceiptsAreCoalesced(t *testing.T) {
	m := newMock(200)
	defer m.srv.Close()
	p := New(Config{URL: m.srv.URL, Secret: testSecret, Events: []string{"*"}, CoalesceWindow: 80 * time.Millisecond})
	const chat, who = "15551230001@s.whatsapp.net", "15551230001@s.whatsapp.net"
	for _, id := range []string{"A", "B", "A", "C"} { // 4 receipts, same chat/sender/type
		p.Enqueue(NewEvent(EventReceiptRead, "", 0).WithChat(chat, "c", false).WithSender(who, "s").With("message_ids", []string{id}))
	}
	p.Enqueue(NewEvent(EventReceiptDelivery, "", 0).WithChat(chat, "c", false).WithSender(who, "s").With("message_ids", []string{"A"}))
	time.Sleep(250 * time.Millisecond) // window elapses on its own (no Close needed)
	if m.count() != 2 {
		t.Fatalf("want 2 coalesced receipt events (read + delivered), got %d", m.count())
	}
	for _, ev := range m.events() {
		if ev["event"] == "receipt.read" {
			ids, _ := ev["message_ids"].([]any)
			if len(ids) != 3 || ev["count"] != float64(3) {
				t.Errorf("read receipt ids = %v", ev["message_ids"])
			}
		}
	}
	// pending receipts are flushed on Close
	p.Enqueue(NewEvent(EventReceiptRead, "", 0).WithChat(chat, "c", false).WithSender(who, "s").With("message_ids", []string{"Z"}))
	p.Close()
	if m.count() != 3 {
		t.Fatalf("Close must flush pending receipts, got %d", m.count())
	}
}

func TestPresenceRateLimited(t *testing.T) {
	m := newMock(200)
	defer m.srv.Close()
	p := New(Config{URL: m.srv.URL, Secret: testSecret, Events: []string{"presence.*"}, PresenceMinInterval: time.Hour})
	typing := func(state string) Event {
		return NewEvent(EventPresenceTyping, "", 0).WithChat("c@g.us", "c", true).WithSender("15551230001@s.whatsapp.net", "s").With("state", state)
	}
	for i := 0; i < 10; i++ {
		p.Enqueue(typing("composing"))
	}
	p.Enqueue(typing("paused")) // different state is a different key
	p.Close()
	if m.count() != 2 {
		t.Fatalf("want 2 presence events (1 composing + 1 paused), got %d", m.count())
	}
}

func TestSendTestReportsHTTPStatus(t *testing.T) {
	ok, bad := newMock(204), newMock(500)
	defer ok.srv.Close()
	defer bad.srv.Close()
	p := New(Config{Events: []string{"nothing.matches"}, Targets: []Target{
		{Name: "ok", URL: ok.srv.URL, Secret: "s1"}, {Name: "bad", URL: bad.srv.URL, Secret: "s2"}}})
	res := p.SendTest() // bypasses event filter
	p.Close()
	if len(res) != 2 || res[0].Status != 204 || !res[0].OK || res[1].Status != 500 || res[1].OK {
		t.Fatalf("results: %+v", res)
	}
	if ok.count() != 1 || ok.events()[0]["event"] != "push.test" ||
		ok.reqs[0].hdr.Get("X-Hub-Signature-256") != Sign("s1", ok.reqs[0].body) {
		t.Error("push.test not delivered/signed correctly")
	}
	if strings.Contains(strings.ToLower(res[0].Target+res[1].Target), "http") {
		t.Error("results must not leak URLs")
	}
}

func TestRealTimeDeliveryNoPolling(t *testing.T) {
	got := make(chan time.Time, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got <- time.Now()
		w.WriteHeader(200)
	}))
	defer srv.Close()
	p := New(Config{URL: srv.URL, Secret: testSecret})
	defer p.Close()
	time.Sleep(300 * time.Millisecond)
	select {
	case <-got:
		t.Fatal("request sent with no event (polling?)")
	default:
	}
	start := time.Now()
	p.Enqueue(sampleEvent())
	select {
	case at := <-got:
		if d := at.Sub(start); d > 500*time.Millisecond {
			t.Errorf("delivery took %v, want near-immediate", d)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("event not delivered promptly")
	}
}

func TestNoTickerOrPollingInSource(t *testing.T) {
	for _, f := range []string{"push.go", "config.go", "event.go"} {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for _, bad := range []string{"time.NewTicker", "time.Tick(", "time.AfterFunc"} {
			if strings.Contains(string(b), bad) {
				t.Errorf("%s must not use %s (event-driven only; only coalesce.go debounces receipts)", f, bad)
			}
		}
	}
	b, _ := os.ReadFile("coalesce.go")
	if strings.Contains(string(b), "NewTicker") || strings.Contains(string(b), "time.Tick(") {
		t.Error("coalesce.go must not poll")
	}
}
