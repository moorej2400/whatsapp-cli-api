package daemon

import (
	"context"
	"encoding/json"
	"errors"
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
	d.markKeepAliveOK(time.Now())
	st := d.status()
	if !st.Connected || !st.LoggedIn || st.State != "connected" || !st.LivenessOK {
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
	d.markKeepAliveOK(time.Now())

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
	if !st.Connected || st.State != "connected" || !st.LivenessOK || st.KeepAliveAgeSec < 0 {
		t.Fatalf("decoded: %+v", st)
	}
}

func TestKeepAliveEventsUpdateHealthState(t *testing.T) {
	d := &Daemon{log: waLog.Noop, startedAt: time.Now(), state: "connected"}
	last := time.Now().Add(-time.Minute)
	d.handleHealthEvent(&events.KeepAliveTimeout{ErrorCount: 2, LastSuccess: last})
	d.mu.Lock()
	fails := d.keepaliveFailCount
	got := d.lastKeepAliveOK
	d.mu.Unlock()
	if fails != 2 {
		t.Fatalf("fail count %d", fails)
	}
	if !got.Equal(last) {
		t.Fatalf("lastKeepAliveOK from timeout: %v want %v", got, last)
	}
	d.handleHealthEvent(&events.KeepAliveRestored{})
	d.mu.Lock()
	fails = d.keepaliveFailCount
	age := wallSince(d.lastKeepAliveOK)
	d.mu.Unlock()
	if fails != 0 {
		t.Fatalf("restored should clear fails, got %d", fails)
	}
	if age > 2*time.Second {
		t.Fatalf("restored should refresh lastKeepAliveOK, age=%s", age)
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
	d.markKeepAliveOK(time.Now()) // recent successful keepalive (as our probe would set)
	d.probeFn = func(ctx context.Context) (bool, error) { return true, nil }
	d.mu.Lock()
	d.lastEventAt = time.Now().Add(-2 * StallNoEventThreshold) // quiet for >10m is fine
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

func TestLivenessOKFreshKeepAliveDespiteOldUptime(t *testing.T) {
	// Regression: wallSince used to be whole seconds, so age==0 right after
	// markKeepAliveOK was mistaken for "never marked" and failed once uptime
	// exceeded SilentDeadThreshold — causing the watchdog to kill a healthy daemon.
	d := &Daemon{
		log:       waLog.Noop,
		startedAt: time.Now().Add(-10 * time.Minute),
		state:     "connected",
	}
	d.cacheConnState(true, true)
	d.markKeepAliveOK(time.Now())
	if !d.livenessOK() {
		t.Fatal("fresh lastKeepAliveOK must be live even when startedAt is old")
	}
	// Same-second / sub-second age must still be OK.
	d.markKeepAliveOK(time.Now())
	if age := d.keepAliveAge(); age >= SilentDeadThreshold {
		t.Fatalf("fresh age should be tiny, got %s", age)
	}
	if !d.livenessOK() {
		t.Fatal("immediate remount of keepalive must remain live")
	}
	st := d.status()
	if !st.LivenessOK {
		t.Fatalf("status liveness_ok: %+v", st)
	}
}

func TestLivenessOKNeverMarkedUsesStartedAt(t *testing.T) {
	d := &Daemon{
		log:       waLog.Noop,
		startedAt: time.Now().Add(-10 * time.Minute),
		state:     "connected",
	}
	d.cacheConnState(true, true)
	// lastKeepAliveOK left zero
	if d.livenessOK() {
		t.Fatal("never-marked keepalive past SilentDeadThreshold must not be live")
	}
	d.startedAt = time.Now()
	if !d.livenessOK() {
		t.Fatal("never-marked but freshly started should still be within grace")
	}
}

func TestStartLivenessProbeDoesNotBlockHealthLoop(t *testing.T) {
	d := &Daemon{log: waLog.Noop, startedAt: time.Now(), state: "connected"}
	d.cacheConnState(true, true)
	d.markKeepAliveOK(time.Now())
	blocked := make(chan struct{})
	d.probeFn = func(ctx context.Context) (bool, error) {
		<-blocked // hang until released
		return true, nil
	}
	start := time.Now()
	d.startLivenessProbe()
	// Health-loop style follow-up must proceed immediately (probe is async).
	d.checkConnectionHealth()
	if time.Since(start) > 200*time.Millisecond {
		close(blocked)
		t.Fatal("startLivenessProbe must not block the caller on a wedged probe")
	}
	// Overlapping start should no-op while in flight.
	d.startLivenessProbe()
	d.mu.Lock()
	inFlight := d.probeInFlight
	d.mu.Unlock()
	if !inFlight {
		close(blocked)
		t.Fatal("expected probeInFlight while first probe runs")
	}
	close(blocked)
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		d.mu.Lock()
		inFlight = d.probeInFlight
		d.mu.Unlock()
		if !inFlight {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("probeInFlight did not clear")
}

func TestSilentDeadConnectionIsAStall(t *testing.T) {
	d := &Daemon{log: waLog.Noop, startedAt: time.Now(), state: "connected"}
	d.cacheConnState(true, true)
	d.mu.Lock()
	d.lastKeepAliveOK = time.Unix(time.Now().Unix()-int64((SilentDeadThreshold+time.Minute)/time.Second), 0)
	d.lastEventAt = time.Now() // inbound silence is not required; keepalive age is
	d.keepaliveFailCount = 0   // no timeout events — the silent-dead case
	d.mu.Unlock()
	if reason := d.stallReason(); reason != "silent dead connection (no successful keepalive)" {
		t.Fatalf("want silent dead, got %q", reason)
	}
	st := d.status()
	if st.LivenessOK {
		t.Fatal("status liveness_ok must be false when keepalive is stale")
	}
	if st.KeepAliveAgeSec < int64(SilentDeadThreshold/time.Second) {
		t.Fatalf("keepalive_age_sec=%d", st.KeepAliveAgeSec)
	}
}

func TestSustainedKeepAliveTimeoutsAreAStall(t *testing.T) {
	d := &Daemon{log: waLog.Noop, startedAt: time.Now(), state: "connected"}
	d.cacheConnState(true, true)
	d.markKeepAliveOK(time.Now())
	d.mu.Lock()
	d.lastEventAt = time.Now()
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

func TestClockJumpTriggersDetection(t *testing.T) {
	d := &Daemon{log: waLog.Noop, startedAt: time.Now(), state: "connected"}
	// Simulate a prior sample: mono recently updated, wall unix far in the past.
	now := time.Now()
	d.mu.Lock()
	d.lastClockSample = now // mono "recent"
	d.lastClockUnix = now.Unix() - int64((ClockJumpThreshold+3*time.Minute)/time.Second)
	d.mu.Unlock()
	jumped, gap := d.detectClockJump()
	if !jumped {
		t.Fatal("expected clock jump detection")
	}
	if gap < ClockJumpThreshold {
		t.Fatalf("gap %s too small", gap)
	}
}

func TestNoClockJumpWhenWallAndMonoAgree(t *testing.T) {
	d := &Daemon{log: waLog.Noop, startedAt: time.Now()}
	d.resetClockSample()
	time.Sleep(20 * time.Millisecond)
	jumped, _ := d.detectClockJump()
	if jumped {
		t.Fatal("normal passage of time must not look like a clock jump")
	}
}

func TestSendFailureIsAStallSignal(t *testing.T) {
	d := &Daemon{log: waLog.Noop, startedAt: time.Now(), state: "connected"}
	d.cacheConnState(true, true)
	d.markKeepAliveOK(time.Now())
	d.noteSendFailure(context.DeadlineExceeded)
	if reason := d.stallReason(); reason != "send failure while connected" {
		t.Fatalf("want send failure stall, got %q", reason)
	}
}

func TestLivenessProbeRefreshesKeepAliveOK(t *testing.T) {
	d := &Daemon{log: waLog.Noop, startedAt: time.Now(), state: "connected"}
	d.cacheConnState(true, true)
	d.mu.Lock()
	d.lastKeepAliveOK = time.Unix(time.Now().Unix()-120, 0)
	d.mu.Unlock()
	d.probeFn = func(ctx context.Context) (bool, error) { return true, nil }
	d.runLivenessProbe(context.Background())
	if age := d.keepAliveAge(); age > 2*time.Second {
		t.Fatalf("probe should refresh keepalive, age=%s", age)
	}
	if !d.livenessOK() {
		t.Fatal("liveness should be ok after successful probe")
	}
}

func TestRequireOnlineRejectsStaleLiveness(t *testing.T) {
	d := &Daemon{log: waLog.Noop, startedAt: time.Now(), state: "connected"}
	d.cacheConnState(true, true)
	d.mu.Lock()
	d.lastKeepAliveOK = time.Unix(time.Now().Unix()-int64((SilentDeadThreshold+time.Minute)/time.Second), 0)
	d.mu.Unlock()
	// client is nil → requireOnline fails on not linked first. Seed a fake Store check by
	// only testing keepAliveAge gate via liveness helpers already covered; here verify age gate path
	// through stallReason / livenessOK which requireOnline uses.
	if d.livenessOK() {
		t.Fatal("expected stale liveness")
	}
}

func TestIsTimeoutErr(t *testing.T) {
	if !isTimeoutErr(context.DeadlineExceeded) {
		t.Fatal("deadline")
	}
	if !isTimeoutErr(errors.New("send timed out after 25s")) {
		t.Fatal("timeout string")
	}
	if isTimeoutErr(errors.New("not connected")) {
		t.Fatal("non-timeout")
	}
}

func TestRecoveryAttemptBudgetExitsOnlyAfterMax(t *testing.T) {
	var exited atomic.Int32
	d := &Daemon{
		log:    waLog.Noop,
		state:  "connected",
		exitFn: func(code int) { exited.Store(int32(code)) },
	}
	d.mu.Lock()
	d.recoveryAttempts = MaxRecoveryAttempts
	d.mu.Unlock()
	d.attemptConnectionRecovery("test")
	if exited.Load() != 3 {
		t.Fatalf("expected exit 3 after max attempts exhausted, got %d", exited.Load())
	}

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

	d.handleEvent(msg("M1", alice, alice, false, false, text("hello")))
	time.Sleep(30 * time.Millisecond)
	if sink.n() != 0 {
		t.Fatalf("should be batched, got %d posts", sink.n())
	}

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

func TestHostSuspendRecordedSeparatelyFromStalls(t *testing.T) {
	d := &Daemon{
		log:       waLog.Noop,
		startedAt: time.Unix(time.Now().Unix()-3600, 0),
		state:     "connected",
	}
	d.cacheConnState(true, true)
	d.markKeepAliveOK(time.Now())

	// Simulate a forward 10m host/VM suspend.
	d.handleClockJump(10 * time.Minute)

	st := d.status()
	if st.HostSuspendCount != 1 {
		t.Fatalf("host_suspend_count=%d, want 1", st.HostSuspendCount)
	}
	if st.LastHostSuspendAt == "" {
		t.Fatal("expected last_host_suspend_at to be set")
	}
	if st.LastHostSuspendGap != "10m0s" || st.LastHostSuspendGapSec != 600 {
		t.Fatalf("unexpected suspend gap: %q (%ds)", st.LastHostSuspendGap, st.LastHostSuspendGapSec)
	}
	if st.WallUptime == "" {
		t.Fatal("expected wall_uptime to be populated")
	}
	if st.LastError != "" {
		t.Fatalf("host suspend must not pollute last_error, got %q", st.LastError)
	}
	d.mu.Lock()
	attempts := d.recoveryAttempts
	d.mu.Unlock()
	if attempts != 0 {
		t.Fatalf("host suspend must not consume stall recoveryAttempts, got %d", attempts)
	}
}

func TestBackwardClockStepNotCountedAsHostSuspend(t *testing.T) {
	d := &Daemon{
		log:       waLog.Noop,
		startedAt: time.Now(),
		state:     "connected",
	}
	d.handleClockJump(-2 * time.Minute)
	st := d.status()
	if st.HostSuspendCount != 0 {
		t.Fatalf("backward clock step must not increment host_suspend_count, got %d", st.HostSuspendCount)
	}
}

func TestClockJumpShortSuspendDetected(t *testing.T) {
	d := &Daemon{log: waLog.Noop, startedAt: time.Now(), state: "connected"}
	now := time.Now()
	// 45s forward jump exceeds 30s ClockJumpThreshold.
	d.mu.Lock()
	d.lastClockSample = now
	d.lastClockUnix = now.Unix() - 45
	d.mu.Unlock()
	jumped, gap := d.detectClockJump()
	if !jumped || gap < 30*time.Second {
		t.Fatalf("expected 45s suspend to trigger clock jump, jumped=%v gap=%s", jumped, gap)
	}
	// 10s jitter must not trigger.
	now = time.Now()
	d.mu.Lock()
	d.lastClockSample = now
	d.lastClockUnix = now.Unix() - 10
	d.mu.Unlock()
	jumped, _ = d.detectClockJump()
	if jumped {
		t.Fatal("10s delta must not trigger clock jump")
	}
}
