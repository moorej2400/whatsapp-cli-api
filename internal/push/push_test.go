package push

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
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
	mu   sync.Mutex
	reqs []rec
	srv  *httptest.Server
	// statuses to return for successive requests; last one repeats
	statuses []int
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

func sampleEvent() Event {
	return NewEvent("3EB0TESTID", "1234567890@s.whatsapp.net", "Test Chat", "1234567890@s.whatsapp.net",
		"Test Sender", false, 1762300000, "hello", "image", "QUOTED1")
}

func TestPayloadAndSignature(t *testing.T) {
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
		"event": "message.received", "message_id": "3EB0TESTID", "chat_jid": "1234567890@s.whatsapp.net",
		"chat_name": "Test Chat", "sender_jid": "1234567890@s.whatsapp.net", "sender_name": "Test Sender",
		"is_group": false, "timestamp": "2025-11-04T23:46:40Z", "text": "hello", "media_type": "image",
		"quoted_message_id": "QUOTED1",
	}
	if len(got) != len(want) {
		t.Fatalf("payload keys: got %v", got)
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("payload[%s] = %v, want %v", k, got[k], v)
		}
	}
	mac := hmac.New(sha256.New, []byte(testSecret))
	mac.Write(r.body)
	if sig := r.hdr.Get("X-Signature"); sig != "sha256="+hex.EncodeToString(mac.Sum(nil)) {
		t.Errorf("bad signature header %q", sig)
	}
	if r.hdr.Get("Content-Type") != "application/json" || r.hdr.Get("X-Event-Type") != "message.received" || r.hdr.Get("X-Delivery-Id") != "3EB0TESTID" {
		t.Errorf("bad headers: %v", r.hdr)
	}
	// a wrong secret must not verify
	if Sign("other", r.body) == r.hdr.Get("X-Signature") {
		t.Error("signature verified with wrong secret")
	}
}

func TestOptionalFieldsOmitted(t *testing.T) {
	e := NewEvent("id", "c@g.us", "G", "s@s.whatsapp.net", "S", true, 0, "t", "", "")
	b, _ := json.Marshal(e)
	if strings.Contains(string(b), "media_type") || strings.Contains(string(b), "quoted_message_id") {
		t.Errorf("empty optional fields should be omitted: %s", b)
	}
	if !strings.Contains(string(b), `"is_group":true`) {
		t.Errorf("missing is_group: %s", b)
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
	// every retry carries the identical body + valid signature
	for _, r := range m.reqs {
		if r.hdr.Get("X-Signature") != Sign(testSecret, r.body) {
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
	p.Close() // must return (no hang, no panic)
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
	m.srv.Close() // connection refused
	var sleeps int32
	p := New(Config{URL: url, Secret: testSecret, MaxAttempts: 3, Sleep: func(time.Duration) { atomic.AddInt32(&sleeps, 1) }})
	p.Enqueue(sampleEvent())
	p.Enqueue(sampleEvent()) // worker keeps going after a failed delivery
	p.Close()
	if atomic.LoadInt32(&sleeps) != 4 { // 2 retries x 2 events
		t.Errorf("sleeps=%d want 4", sleeps)
	}
	// enqueue after Close must not panic either
	p.Enqueue(sampleEvent())
}

func TestFailedEventDoesNotBlockNext(t *testing.T) {
	m := newMock(500, 500, 200) // first event: 2 attempts both fail (MaxAttempts 2); second succeeds
	defer m.srv.Close()
	p := New(Config{URL: m.srv.URL, Secret: testSecret, MaxAttempts: 2, Sleep: func(time.Duration) {}})
	p.Enqueue(sampleEvent())
	e2 := sampleEvent()
	e2.MessageID = "SECOND"
	p.Enqueue(e2)
	p.Close()
	if m.count() != 3 || !strings.Contains(string(m.reqs[2].body), "SECOND") {
		t.Fatalf("second event not delivered after first failed: %d reqs", m.count())
	}
}

func TestNilPusherIsNoop(t *testing.T) {
	var p *Pusher
	p.Enqueue(sampleEvent()) // must not panic
	p.Close()
}

func TestDisabledWhenEnvUnset(t *testing.T) {
	m := newMock(200)
	defer m.srv.Close()
	env := map[string]string{} // GROKBOT_WEBHOOK_URL unset
	if p := FromEnv(func(k string) string { return env[k] }, nil); p != nil {
		t.Fatal("pusher must be nil when env var unset")
	}
	var p *Pusher = FromEnv(func(k string) string { return env[k] }, nil)
	p.Enqueue(sampleEvent())
	time.Sleep(100 * time.Millisecond)
	if m.count() != 0 {
		t.Fatalf("nothing should be pushed, got %d", m.count())
	}
	// secret without URL is also disabled
	env[EnvSecret] = testSecret
	if FromEnv(func(k string) string { return env[k] }, nil) != nil {
		t.Fatal("must stay disabled without URL")
	}
}

func TestEnvValidation(t *testing.T) {
	get := func(u, s string) func(string) string {
		return func(k string) string {
			if k == EnvURL {
				return u
			}
			return s
		}
	}
	if FromEnv(get("https://example.com/hook", ""), nil) != nil {
		t.Error("URL without secret must disable push (no unsigned sends)")
	}
	if FromEnv(get("ftp://example.com", "s"), nil) != nil || FromEnv(get("not a url", "s"), nil) != nil {
		t.Error("invalid URL must disable push")
	}
	p := FromEnv(get("https://example.com/hook", "s"), nil)
	if p == nil {
		t.Fatal("valid env must enable push")
	}
	p.Close()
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
	time.Sleep(300 * time.Millisecond) // idle: worker must not emit anything on its own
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
	b, err := os.ReadFile("push.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"time.NewTicker", "time.Tick(", "time.AfterFunc"} {
		if strings.Contains(string(b), bad) {
			t.Errorf("push.go must not use %s (event-driven only)", bad)
		}
	}
}
