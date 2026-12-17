package push

import (
	"sync"
	"testing"
	"time"
)

type memRoute struct {
	mu        sync.Mutex
	decision  map[string]string
	interval  time.Duration
	cleaned   int
	defaultDec string
}

func (m *memRoute) WebhookDeliveryForChat(chatJID string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if d, ok := m.decision[chatJID]; ok {
		return d, nil
	}
	if m.defaultDec != "" {
		return m.defaultDec, nil
	}
	return DecisionInstant, nil
}

func (m *memRoute) BatchInterval() time.Duration {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.interval <= 0 {
		return 50 * time.Millisecond
	}
	return m.interval
}

func (m *memRoute) CleanupExpiredRules() (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.cleaned++
	return 0, nil
}

func TestRouterDefaultInstant(t *testing.T) {
	sink := newMock(200)
	defer sink.srv.Close()
	p := New(Config{URL: sink.srv.URL, Secret: testSecret})
	store := &memRoute{decision: map[string]string{}, defaultDec: DecisionInstant}
	r := NewRouter(p, store, nil)
	r.Enqueue(sampleEvent())
	r.Close()
	if sink.count() != 1 || sink.events()[0]["event"] != "message.received" {
		t.Fatalf("instant default: %v", sink.events())
	}
}

func TestRouterIgnoreDrops(t *testing.T) {
	sink := newMock(200)
	defer sink.srv.Close()
	p := New(Config{URL: sink.srv.URL, Secret: testSecret})
	chat := "1234567890@s.whatsapp.net" // same JID as sampleEvent()
	store := &memRoute{decision: map[string]string{chat: DecisionDrop}, defaultDec: DecisionInstant}
	r := NewRouter(p, store, nil)
	r.Enqueue(sampleEvent())
	r.Close()
	if sink.count() != 0 {
		t.Fatalf("ignored chat must not deliver, got %d", sink.count())
	}
}

func TestRouterBatchAccumulatesAndFlushes(t *testing.T) {
	sink := newMock(200)
	defer sink.srv.Close()
	p := New(Config{URL: sink.srv.URL, Secret: testSecret})
	store := &memRoute{decision: map[string]string{}, defaultDec: DecisionBatch, interval: 40 * time.Millisecond}
	r := NewRouter(p, store, nil)

	e1 := NewMessage(EventMessageReceived, "B1", "15551230001@s.whatsapp.net", "A",
		"15551230001@s.whatsapp.net", "A", false, false, 0, "one", "", "")
	e2 := NewMessage(EventMessageReceived, "B2", "15551230002@s.whatsapp.net", "B",
		"15551230002@s.whatsapp.net", "B", false, false, 0, "two", "", "")
	r.Enqueue(e1)
	r.Enqueue(e2)
	if sink.count() != 0 {
		t.Fatal("batched messages must not deliver instantly")
	}
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) && sink.count() == 0 {
		time.Sleep(10 * time.Millisecond)
	}
	r.Close()
	if sink.count() != 1 {
		t.Fatalf("want 1 batch POST, got %d", sink.count())
	}
	ev := sink.events()[0]
	if ev["event"] != "message.batch" || ev["count"] != float64(2) {
		t.Fatalf("batch payload: %v", ev)
	}
	msgs, _ := ev["messages"].([]any)
	if len(msgs) != 2 {
		t.Fatalf("messages: %v", msgs)
	}
}

func TestRouterNoEmptyBatch(t *testing.T) {
	sink := newMock(200)
	defer sink.srv.Close()
	p := New(Config{URL: sink.srv.URL, Secret: testSecret})
	store := &memRoute{defaultDec: DecisionBatch, interval: time.Hour}
	r := NewRouter(p, store, nil)
	r.FlushNow() // nothing pending
	r.Close()
	if sink.count() != 0 {
		t.Fatalf("empty batch must not fire, got %d", sink.count())
	}
}

func TestRouterPriorityInstantInBatchMode(t *testing.T) {
	sink := newMock(200)
	defer sink.srv.Close()
	p := New(Config{URL: sink.srv.URL, Secret: testSecret})
	pri := "15551230001@s.whatsapp.net"
	other := "15551230002@s.whatsapp.net"
	store := &memRoute{
		decision:   map[string]string{pri: DecisionInstant, other: DecisionBatch},
		defaultDec: DecisionBatch,
		interval:   time.Hour,
	}
	r := NewRouter(p, store, nil)
	r.Enqueue(NewMessage(EventMessageReceived, "P1", pri, "Pri", pri, "Pri", false, false, 0, "urgent", "", ""))
	r.Enqueue(NewMessage(EventMessageReceived, "O1", other, "Other", other, "Other", false, false, 0, "later", "", ""))
	time.Sleep(30 * time.Millisecond)
	if sink.count() != 1 || sink.events()[0]["message_id"] != "P1" {
		t.Fatalf("priority must be instant only: %v", sink.events())
	}
	r.FlushNow()
	r.Close()
	if sink.count() != 2 || sink.events()[1]["event"] != "message.batch" {
		t.Fatalf("batched other chat: %v", sink.events())
	}
}

func TestRouterNonQualifyingBypassRouting(t *testing.T) {
	sink := newMock(200)
	defer sink.srv.Close()
	p := New(Config{URL: sink.srv.URL, Secret: testSecret, Events: []string{EventMessageEdited}})
	store := &memRoute{defaultDec: DecisionDrop} // would drop if routed
	r := NewRouter(p, store, nil)
	r.Enqueue(NewEvent(EventMessageEdited, "e", 0).WithChat("15551230001@s.whatsapp.net", "A", false).
		With("message_id", "M1").With("text", "x").With("from_me", false))
	r.Close()
	if sink.count() != 1 {
		t.Fatalf("non-qualifying events must bypass chat routing, got %d", sink.count())
	}
}
