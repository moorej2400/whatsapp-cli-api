package daemon

import (
	"context"
	"os"
	"time"

	"go.mau.fi/whatsmeow/types/events"
)

// Health / stall-recovery tunables (overridable in tests).
var (
	// HealthCheckInterval is how often the daemon inspects connection health.
	HealthCheckInterval = 30 * time.Second
	// StallNoEventThreshold: while state==connected, no WhatsApp events for this long → stall.
	StallNoEventThreshold = 10 * time.Minute
	// KeepAliveStallCount: consecutive KeepAliveTimeout events before forced recovery.
	KeepAliveStallCount = 3
	// RecoveryCooldown: minimum gap between recovery attempts.
	RecoveryCooldown = 2 * time.Minute
	// MaxRecoveryAttempts before exiting non-zero so the watchdog restarts the process.
	MaxRecoveryAttempts = 3
	// WebhookCleanupInterval for periodic expired/idle rule pruning.
	WebhookCleanupInterval = time.Hour
)

// cacheConnState stores connection flags without calling whatsmeow under socketLock.
// /status must never block on a wedged Disconnect/Close that holds the write lock.
func (d *Daemon) cacheConnState(connected, loggedIn bool) {
	if connected {
		d.connectedCached.Store(true)
	} else {
		d.connectedCached.Store(false)
	}
	if loggedIn {
		d.loggedInCached.Store(true)
	} else {
		d.loggedInCached.Store(false)
	}
}

func (d *Daemon) noteKeepAliveTimeout(errorCount int) {
	d.mu.Lock()
	d.keepaliveFailCount = errorCount
	if d.firstKeepAliveFail.IsZero() {
		d.firstKeepAliveFail = time.Now()
	}
	d.mu.Unlock()
}

func (d *Daemon) noteKeepAliveRestored() {
	d.mu.Lock()
	d.keepaliveFailCount = 0
	d.firstKeepAliveFail = time.Time{}
	d.mu.Unlock()
}

func (d *Daemon) handleHealthEvent(rawEvt any) {
	switch rawEvt.(type) {
	case *events.KeepAliveTimeout:
		evt := rawEvt.(*events.KeepAliveTimeout)
		d.noteKeepAliveTimeout(evt.ErrorCount)
		d.log.Warnf("keepalive timeout (error_count=%d last_success=%s)", evt.ErrorCount, evt.LastSuccess.Format(time.RFC3339))
	case *events.KeepAliveRestored:
		d.noteKeepAliveRestored()
		d.log.Infof("keepalive restored")
	}
}

// startBackgroundLoops launches webhook cleanup and connection health monitors.
// Cancel ctx (or process exit) stops them.
func (d *Daemon) startBackgroundLoops(ctx context.Context) {
	go d.webhookCleanupLoop(ctx)
	go d.healthMonitorLoop(ctx)
}

func (d *Daemon) webhookCleanupLoop(ctx context.Context) {
	t := time.NewTicker(WebhookCleanupInterval)
	defer t.Stop()
	// Run once shortly after start so expired rules from downtime are cleared.
	d.runWebhookCleanup("startup")
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			d.runWebhookCleanup("periodic")
		}
	}
}

func (d *Daemon) runWebhookCleanup(reason string) {
	if d.db == nil {
		return
	}
	res, err := d.db.CleanupWebhookRules()
	if err != nil {
		d.log.Warnf("webhook cleanup (%s): %v", reason, err)
		return
	}
	if res.Total() > 0 {
		d.log.Infof("webhook cleanup (%s): removed %d rule(s) (expired=%d idle=%d)",
			reason, res.Total(), res.ExpiredRemoved, res.IdleRemoved)
	}
}

func (d *Daemon) healthMonitorLoop(ctx context.Context) {
	t := time.NewTicker(HealthCheckInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			d.checkConnectionHealth()
		}
	}
}

func (d *Daemon) checkConnectionHealth() {
	d.mu.Lock()
	state := d.state
	lastEvent := d.lastEventAt
	kaFails := d.keepaliveFailCount
	firstKA := d.firstKeepAliveFail
	lastRecovery := d.lastRecoveryAt
	attempts := d.recoveryAttempts
	d.mu.Unlock()

	if state == "not_linked" || state == "pairing" || state == "logged_out" {
		return
	}

	stalled := false
	reason := ""
	if kaFails >= KeepAliveStallCount && !firstKA.IsZero() && time.Since(firstKA) >= RecoveryCooldown {
		stalled = true
		reason = "sustained keepalive failures"
	}
	if state == "connected" && !lastEvent.IsZero() && time.Since(lastEvent) >= StallNoEventThreshold {
		// Only treat as stall if we also believe we should be receiving traffic
		// (connected cache true) — avoid false positives right after connect.
		if d.connectedCached.Load() {
			stalled = true
			if reason == "" {
				reason = "no events while connected"
			} else {
				reason += " + no events"
			}
		}
	}
	// Wedged disconnect/reconnect: stuck in connecting/disconnected too long with no progress.
	if (state == "connecting" || state == "disconnected") && !lastEvent.IsZero() && time.Since(lastEvent) >= StallNoEventThreshold {
		stalled = true
		if reason == "" {
			reason = "stuck in " + state
		}
	}

	if !stalled {
		return
	}
	if !lastRecovery.IsZero() && time.Since(lastRecovery) < RecoveryCooldown {
		return
	}

	d.log.Warnf("connection stall detected (%s); attempting recovery (attempt %d/%d)", reason, attempts+1, MaxRecoveryAttempts)
	d.attemptConnectionRecovery(reason)
}

func (d *Daemon) attemptConnectionRecovery(reason string) {
	d.mu.Lock()
	d.lastRecoveryAt = time.Now()
	d.recoveryAttempts++
	attempts := d.recoveryAttempts
	d.mu.Unlock()

	cli := d.client()
	if cli == nil {
		return
	}

	// Prefer ResetConnection (forces auto-reconnect) when available; fall back to
	// Disconnect + connectWithRetry. Run off the health ticker goroutine's critical path
	// with a bounded wait so we do not hold anything if socketLock is wedged.
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer func() { _ = recover() }()
		cli.ResetConnection()
	}()
	select {
	case <-done:
		d.log.Infof("connection recovery: ResetConnection completed (%s)", reason)
		d.setState("connecting", "stall recovery: "+reason)
		go d.connectWithRetry()
		// Give reconnect a chance; if still bad after MaxRecoveryAttempts, exit for watchdog.
		d.mu.Lock()
		d.keepaliveFailCount = 0
		d.firstKeepAliveFail = time.Time{}
		d.mu.Unlock()
	case <-time.After(15 * time.Second):
		d.log.Errorf("connection recovery: ResetConnection hung (socket lock wedged); exiting for watchdog restart")
		d.exitForWatchdog(2)
		return
	}

	if attempts >= MaxRecoveryAttempts {
		// Still recovering repeatedly — exit cleanly non-zero so watchdog restarts us.
		d.log.Errorf("connection recovery: %d attempts without lasting recovery; exiting for watchdog restart", attempts)
		d.exitForWatchdog(3)
	}
}

// exitForWatchdog terminates the process so scripts/watchdog.sh restarts it.
// Overridable in tests via exitFn.
func (d *Daemon) exitForWatchdog(code int) {
	if d.exitFn != nil {
		d.exitFn(code)
		return
	}
	os.Exit(code)
}
