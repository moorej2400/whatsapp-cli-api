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

func TestRouterNonQualifyingBypassBatchRouting(t *testing.T) {
	sink := newMock(200)
	defer sink.srv.Close()
	p := New(Config{URL: sink.srv.URL, Secret: testSecret, Events: []string{EventMessageEdited}})
	// Batch mode must not delay edits; they still deliver instantly.
	store := &memRoute{defaultDec: DecisionBatch, interval: time.Hour}
	r := NewRouter(p, store, nil)
	r.Enqueue(NewEvent(EventMessageEdited, "e", 0).WithChat("15551230001@s.whatsapp.net", "A", false).
		With("message_id", "M1").With("text", "x").With("from_me", false))
	time.Sleep(20 * time.Millisecond)
	if sink.count() != 1 {
		t.Fatalf("non-qualifying events must bypass batch routing, got %d", sink.count())
	}
	r.Close()
}

func TestRouterIgnoreDropsAllChatScopedEvents(t *testing.T) {
	sink := newMock(200)
	defer sink.srv.Close()
	chat := "15551230001@s.whatsapp.net"
	p := New(Config{URL: sink.srv.URL, Secret: testSecret, Events: []string{"*"}})
	store := &memRoute{decision: map[string]string{chat: DecisionDrop}, defaultDec: DecisionInstant}
	r := NewRouter(p, store, nil)
	r.Enqueue(NewMessage(EventMessageReceived, "M1", chat, "A", chat, "A", false, false, 0, "hi", "", ""))
	r.Enqueue(NewEvent(EventMessageEdited, "e", 0).WithChat(chat, "A", false).
		With("message_id", "M1").With("text", "x"))
	r.Enqueue(NewEvent(EventReceiptRead, "r", 0).WithChat(chat, "A", false).WithSender(chat, "A").
		With("message_ids", []string{"M1"}))
	r.Enqueue(NewEvent(EventPresenceTyping, "t", 0).WithChat(chat, "A", false).WithSender(chat, "A").
		With("state", "composing"))
	// Unrelated chat still delivers.
	other := "15551230002@s.whatsapp.net"
	r.Enqueue(NewMessage(EventMessageReceived, "OK", other, "B", other, "B", false, false, 0, "ok", "", ""))
	r.Close()
	evs := sink.events()
	if len(evs) != 1 || evs[0]["message_id"] != "OK" {
		t.Fatalf("ignored chat must drop all chat-scoped events; got %v", evs)
	}
}

func TestRouterBatchHonorsChatAndSenderFilters(t *testing.T) {
	sink := newMock(200)
	defer sink.srv.Close()
	alice := "15551230001@s.whatsapp.net"
	bob := "15551230002@s.whatsapp.net"
	carol := "15551230003@s.whatsapp.net"
	p := New(Config{
		URL: sink.srv.URL, Secret: testSecret,
		Chats:         []string{"15551230001", "15551230002"}, // allow alice+bob
		ExcludeChats:  []string{"15551230002"},                // deny bob
		ExcludeSenders: []string{"15551230003"},               // deny carol-as-sender (n/a here)
		Senders:       []string{"15551230001"},                // only alice as sender
	})
	store := &memRoute{defaultDec: DecisionBatch, interval: time.Hour}
	r := NewRouter(p, store, nil)

	// Allowed: alice chat, alice sender
	r.Enqueue(NewMessage(EventMessageReceived, "A1", alice, "Alice", alice, "Alice", false, false, 0, "yes", "", ""))
	// Chat allow but exclude list wins
	r.Enqueue(NewMessage(EventMessageReceived, "B1", bob, "Bob", bob, "Bob", false, false, 0, "no", "", ""))
	// Chat not on allow list
	r.Enqueue(NewMessage(EventMessageReceived, "C1", carol, "Carol", carol, "Carol", false, false, 0, "no", "", ""))
	// Alice chat but carol sender (sender allow fails)
	r.Enqueue(NewMessage(EventMessageReceived, "A2", alice, "Alice", carol, "Carol", false, false, 0, "no", "", ""))

	r.FlushNow()
	r.Close()
	if sink.count() != 1 {
		t.Fatalf("want 1 batch with only the allowed message, got %d: %v", sink.count(), sink.events())
	}
	ev := sink.events()[0]
	if ev["event"] != "message.batch" || ev["count"] != float64(1) {
		t.Fatalf("batch payload: %v", ev)
	}
	msgs, _ := ev["messages"].([]any)
	if len(msgs) != 1 {
		t.Fatalf("messages: %v", msgs)
	}
	m0, _ := msgs[0].(map[string]any)
	if m0["message_id"] != "A1" {
		t.Fatalf("expected A1 only, got %v", m0)
	}
}

func TestRouterCloseWaitsForInFlightFlush(t *testing.T) {
	// Race-sensitive: timer flush Enqueue must finish before Close closes the pusher.
	// Run under `go test -race` to detect the Close/flush race.
	sink := newMock(200)
	defer sink.srv.Close()
	store := &memRoute{defaultDec: DecisionBatch, interval: time.Hour}

	for i := 0; i < 100; i++ {
		p := New(Config{URL: sink.srv.URL, Secret: testSecret})
		r := NewRouter(p, store, nil)
		var fire func()
		r.afterFn = func(d time.Duration, f func()) *time.Timer {
			tmr := time.NewTimer(time.Hour) // won't fire on its own
			fire = func() {
				tmr.Stop()
				f()
			}
			return tmr
		}
		r.Enqueue(NewMessage(EventMessageReceived, "RX", "15551230001@s.whatsapp.net", "A",
			"15551230001@s.whatsapp.net", "A", false, false, 0, "x", "", ""))
		if fire == nil {
			t.Fatal("timer not scheduled")
		}
		// Concurrent timer flush vs Close — previously could Close the pusher mid-Enqueue.
		done := make(chan struct{})
		go func() {
			fire()
			close(done)
		}()
		r.Close()
		<-done
	}
	if sink.count() == 0 {
		t.Fatal("expected batches delivered across Close/flush races")
	}
}

func TestRouterFlushChatDeliversOnlyThatChat(t *testing.T) {
	sink := newMock(200)
	defer sink.srv.Close()
	p := New(Config{URL: sink.srv.URL, Secret: testSecret})
	alice := "15551230001@s.whatsapp.net"
	bob := "15551230002@s.whatsapp.net"
	store := &memRoute{defaultDec: DecisionBatch, interval: time.Hour}
	r := NewRouter(p, store, nil)
	r.Enqueue(NewMessage(EventMessageReceived, "A1", alice, "A", alice, "A", false, false, 0, "a", "", ""))
	r.Enqueue(NewMessage(EventMessageReceived, "B1", bob, "B", bob, "B", false, false, 0, "b", "", ""))
	n := r.FlushChat(alice)
	if n != 1 {
		t.Fatalf("flushed %d, want 1", n)
	}
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) && sink.count() < 1 {
		time.Sleep(5 * time.Millisecond)
	}
	if sink.count() != 1 || sink.events()[0]["message_id"] != "A1" {
		t.Fatalf("want alice instant after flush: %v", sink.events())
	}
	// Bob still pending until FlushNow.
	r.FlushNow()
	r.Close()
	if sink.count() != 2 || sink.events()[1]["event"] != "message.batch" {
		t.Fatalf("bob batch: %v", sink.events())
	}
}
