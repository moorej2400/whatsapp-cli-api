package daemon

import (
	"encoding/json"
	"net"
	"net/http"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"

	"whatsapp-tool/internal/push"
	"whatsapp-tool/internal/store"
)

func TestStatusUsesCachedConnStateNeverBlocks(t *testing.T) {
	db, err := store.Open(filepath.Join(t.TempDir(), "h.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	d := &Daemon{
		db:        db,
		log:       waLog.Noop,
		startedAt: time.Now(),
		state:     "connected",
		push:      push.NewRouter(nil, store.WebhookRouteStore{DB: db}, waLog.Noop),
	}
	d.cacheConnState(true, true)
	st := d.status()
	if !st.Connected || !st.LoggedIn || st.State != "connected" {
		t.Fatalf("status: %+v", st)
	}
	d.cacheConnState(false, false)
	d.mu.Lock()
	d.state = "disconnected"
	d.mu.Unlock()
	st = d.status()
	if st.Connected || st.LoggedIn {
		t.Fatalf("after disconnect cache: %+v", st)
	}
}

func TestStatusHTTPHandlerRespondsWithCachedState(t *testing.T) {
	db, err := store.Open(filepath.Join(t.TempDir(), "h2.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	d := &Daemon{
		db:        db,
		log:       waLog.Noop,
		startedAt: time.Now(),
		state:     "connected",
		push:      push.NewRouter(nil, nil, waLog.Noop),
	}
	d.cacheConnState(true, true)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	mux := http.NewServeMux()
	mux.HandleFunc("/status", d.hStatus)
	srv := &http.Server{Handler: mux}
	go srv.Serve(ln) //nolint:errcheck
	defer srv.Close()

	resp, err := http.Get("http://" + ln.Addr().String() + "/status")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("status code %d", resp.StatusCode)
	}
	var st StatusResp
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		t.Fatal(err)
	}
	if !st.Connected || st.State != "connected" {
		t.Fatalf("decoded: %+v", st)
	}
}

func TestKeepAliveEventsUpdateHealthState(t *testing.T) {
	d := &Daemon{log: waLog.Noop, startedAt: time.Now(), state: "connected"}
	d.handleHealthEvent(&events.KeepAliveTimeout{ErrorCount: 2, LastSuccess: time.Now().Add(-time.Minute)})
	d.mu.Lock()
	fails := d.keepaliveFailCount
	d.mu.Unlock()
	if fails != 2 {
		t.Fatalf("fail count %d", fails)
	}
	d.handleHealthEvent(&events.KeepAliveRestored{})
	d.mu.Lock()
	fails = d.keepaliveFailCount
	d.mu.Unlock()
	if fails != 0 {
		t.Fatalf("restored should clear fails, got %d", fails)
	}
}

func TestExitForWatchdogHonorsOverride(t *testing.T) {
	var exited atomic.Int32
	d := &Daemon{
		log:    waLog.Noop,
		exitFn: func(code int) { exited.Store(int32(code)) },
	}
	d.exitForWatchdog(3)
	if exited.Load() != 3 {
		t.Fatalf("exit code %d", exited.Load())
	}
}

func TestIdleHealthyConnectedIsNotAStall(t *testing.T) {
	d := &Daemon{log: waLog.Noop, startedAt: time.Now(), state: "connected"}
	d.cacheConnState(true, true)
	d.mu.Lock()
	d.lastEventAt = time.Now().Add(-2 * StallNoEventThreshold) // quiet for >10m
	d.keepaliveFailCount = 0
	d.mu.Unlock()
	if reason := d.stallReason(); reason != "" {
		t.Fatalf("idle healthy connected must not stall, got %q", reason)
	}
	before := d.recoveryAttempts
	d.checkConnectionHealth()
	d.mu.Lock()
	after := d.recoveryAttempts
	d.mu.Unlock()
	if after != before {
		t.Fatalf("idle connected must not start recovery (attempts %d → %d)", before, after)
	}
}

func TestSustainedKeepAliveTimeoutsAreAStall(t *testing.T) {
	d := &Daemon{log: waLog.Noop, startedAt: time.Now(), state: "connected"}
	d.cacheConnState(true, true)
	d.mu.Lock()
	d.lastEventAt = time.Now() // recent traffic does not matter
	d.keepaliveFailCount = KeepAliveStallCount
	d.firstKeepAliveFail = time.Now().Add(-RecoveryCooldown - time.Second)
	d.mu.Unlock()
	if reason := d.stallReason(); reason != "sustained keepalive failures" {
		t.Fatalf("want keepalive stall, got %q", reason)
	}
}

func TestStuckConnectingIsAStall(t *testing.T) {
	d := &Daemon{log: waLog.Noop, startedAt: time.Now(), state: "connecting"}
	d.mu.Lock()
	d.lastEventAt = time.Now().Add(-2 * StallNoEventThreshold)
	d.mu.Unlock()
	if reason := d.stallReason(); reason != "stuck in connecting" {
		t.Fatalf("want stuck connecting, got %q", reason)
	}
}

func TestRecoveryAttemptBudgetExitsOnlyAfterMax(t *testing.T) {
	var exited atomic.Int32
	d := &Daemon{
		log:    waLog.Noop,
		state:  "connected",
		exitFn: func(code int) { exited.Store(int32(code)) },
	}
	// Simulate MaxRecoveryAttempts already used; next attempt must exit without needing a client.
	d.mu.Lock()
	d.recoveryAttempts = MaxRecoveryAttempts
	d.mu.Unlock()
	d.attemptConnectionRecovery("test")
	if exited.Load() != 3 {
		t.Fatalf("expected exit 3 after max attempts exhausted, got %d", exited.Load())
	}

	// Within budget and no client: increment attempts but do not exit.
	exited.Store(0)
	d2 := &Daemon{
		log:    waLog.Noop,
		state:  "connected",
		exitFn: func(code int) { exited.Store(int32(code)) },
	}
	d2.attemptConnectionRecovery("test")
	d2.mu.Lock()
	attempts := d2.recoveryAttempts
	d2.mu.Unlock()
	if attempts != 1 {
		t.Fatalf("want attempts=1, got %d", attempts)
	}
	if exited.Load() != 0 {
		t.Fatalf("must not exit on attempt 1, got %d", exited.Load())
	}
}

func TestWebhookCleanupRemovesExpiredRules(t *testing.T) {
	db, err := store.Open(filepath.Join(t.TempDir(), "c.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	_, _ = db.SetWebhookSettings(store.WebhookModeBatched, "30m", "1h", "1h")
	chat := "15551230001@s.whatsapp.net"
	if _, err := db.SetWebhookPriority(chat, time.Minute); err != nil {
		t.Fatal(err)
	}
	if err := db.TestingForceExpireWebhookRule(chat, time.Now().Unix()-5); err != nil {
		t.Fatal(err)
	}

	d := &Daemon{db: db, log: waLog.Noop}
	d.runWebhookCleanup("test")
	rule, err := db.GetWebhookChatRule(chat)
	if err != nil || rule != nil {
		t.Fatalf("expected cleaned, got %+v %v", rule, err)
	}
}

func TestAutoPromoteOnSendFlushesPendingBatch(t *testing.T) {
	sink := newSink()
	defer sink.srv.Close()
	p := newPusher(sink.srv.URL)
	d := newDaemon(t, p)
	_, err := d.db.SetWebhookSettings(store.WebhookModeBatched, "1h", "1h", "7d")
	if err != nil {
		t.Fatal(err)
	}

	// Incoming message for alice accumulates in batch.
	d.handleEvent(msg("M1", alice, alice, false, false, text("hello")))
	time.Sleep(30 * time.Millisecond)
	if sink.n() != 0 {
		t.Fatalf("should be batched, got %d posts", sink.n())
	}

	// User send auto-promotes and flushes pending for alice.
	d.autoPromoteOnSend(alice)
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && sink.n() < 1 {
		time.Sleep(10 * time.Millisecond)
	}
	if sink.n() < 1 {
		t.Fatal("expected flush of pending batched message after auto-promote")
	}
	evs := sink.events(t)
	found := false
	for _, ev := range evs {
		if ev["message_id"] == "M1" || ev["event"] == "message.received" {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected flushed message.received, got %v", evs)
	}

	rule, err := d.db.GetWebhookChatRule(alice)
	if err != nil || rule == nil || rule.Source != store.WebhookSourceAuto {
		t.Fatalf("auto rule: %+v %v", rule, err)
	}
	p.Close()
}
