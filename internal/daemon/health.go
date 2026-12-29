package daemon

import (
	"context"
	"errors"
	"os"
	"strings"
	"time"

	"go.mau.fi/whatsmeow/types/events"
)

// Health / stall-recovery tunables (overridable in tests).
var (
	// HealthCheckInterval is how often the daemon inspects connection health
	// and runs an active keepalive probe.
	HealthCheckInterval = 30 * time.Second
	// ClockCheckInterval is how often the daemon compares wall vs monotonic clock
	// so host/VM suspend-resume is detected within seconds of waking.
	ClockCheckInterval = 5 * time.Second
	// StallNoEventThreshold: while stuck in connecting/disconnected, no progress
	// for this long → stall.
	StallNoEventThreshold = 10 * time.Minute
	// KeepAliveStallCount: consecutive KeepAliveTimeout events before forced recovery.
	KeepAliveStallCount = 3
	// SilentDeadThreshold: while connected, wall-clock age of last successful
	// keepalive (our probe or whatsmeow signal) above this → silent-dead stall.
	// Must be well above the normal 20–30s keepalive interval + one missed probe.
	SilentDeadThreshold = 3 * time.Minute
	// ClockJumpThreshold: wall-clock advance beyond monotonic advance by this much
	// (typical after host/VM suspend-resume) → proactive reconnect.
	ClockJumpThreshold = 30 * time.Second
	// RecoveryCooldown: minimum gap between recovery attempts.
	RecoveryCooldown = 2 * time.Minute
	// MaxRecoveryAttempts before exiting non-zero so the watchdog restarts the process.
	MaxRecoveryAttempts = 3
	// WebhookCleanupInterval for periodic expired/idle rule pruning.
	WebhookCleanupInterval = time.Hour
	// resetConnectionTimeout: wall-clock bound for ResetConnection before treating
	// the socket lock as wedged (Unix-time based so VM suspend cannot freeze it forever).
	resetConnectionTimeout = 15 * time.Second
	// SendTimeout bounds wa send RPCs so a wedged socket cannot hang the CLI.
	SendTimeout = 25 * time.Second
	// SendFileTimeout bounds media uploads/sends.
	SendFileTimeout = 3 * time.Minute
	// ProbeTimeout bounds our active SendKeepAlive liveness check.
	ProbeTimeout = 12 * time.Second
)

// keepAliveProber is optional; tests inject a fake. Production uses whatsmeow's SendKeepAlive.
type keepAliveProber func(ctx context.Context) (ok bool, err error)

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

func (d *Daemon) markKeepAliveOK(at time.Time) {
	if at.IsZero() {
		at = time.Now()
	}
	d.mu.Lock()
	d.lastKeepAliveOK = at
	d.keepaliveFailCount = 0
	d.firstKeepAliveFail = time.Time{}
	d.mu.Unlock()
}

func (d *Daemon) noteKeepAliveTimeout(errorCount int, lastSuccess time.Time) {
	d.mu.Lock()
	d.keepaliveFailCount = errorCount
	if d.firstKeepAliveFail.IsZero() {
		d.firstKeepAliveFail = time.Now()
	}
	// Preserve whatsmeow's notion of last success (may be hours old after a freeze).
	if !lastSuccess.IsZero() {
		d.lastKeepAliveOK = lastSuccess
	}
	d.mu.Unlock()
}

func (d *Daemon) noteKeepAliveRestored() {
	d.markKeepAliveOK(time.Now())
}

func (d *Daemon) noteSendFailure(err error) {
	d.mu.Lock()
	d.sendFailCount++
	d.lastSendFailAt = time.Now()
	d.mu.Unlock()
	d.log.Warnf("send failure counts as health signal: %v", err)
	// Trigger recovery outside the request path's lock; coalesce via RecoveryCooldown.
	go d.checkConnectionHealth()
}

func (d *Daemon) handleHealthEvent(rawEvt any) {
	switch evt := rawEvt.(type) {
	case *events.KeepAliveTimeout:
		d.noteKeepAliveTimeout(evt.ErrorCount, evt.LastSuccess)
		d.log.Warnf("keepalive timeout (error_count=%d last_success=%s)", evt.ErrorCount, evt.LastSuccess.Format(time.RFC3339))
	case *events.KeepAliveRestored:
		d.noteKeepAliveRestored()
		d.log.Infof("keepalive restored")
	}
}

// wallSince returns wall-clock duration since t (UnixNano-based, sub-second precision).
// Unlike time.Since, this reflects VM suspend/resume jumps immediately because it
// ignores the monotonic clock component.
func wallSince(t time.Time) time.Duration {
	if t.IsZero() {
		return 0
	}
	ns := time.Now().UnixNano() - t.UnixNano()
	if ns < 0 {
		return 0
	}
	return time.Duration(ns)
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
	d.resetClockSample()
	clockTick := time.NewTicker(ClockCheckInterval)
	defer clockTick.Stop()
	healthTick := time.NewTicker(HealthCheckInterval)
	defer healthTick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-clockTick.C:
			if jumped, gap := d.detectClockJump(); jumped {
				d.handleClockJump(gap)
			}
		case <-healthTick.C:
			if jumped, gap := d.detectClockJump(); jumped {
				d.handleClockJump(gap)
				continue
			}
			// Probe asynchronously so a wedged socket lock cannot pause this loop
			// (clock-jump checks and stall recovery must keep ticking).
			d.startLivenessProbe()
			d.checkConnectionHealth()
		}
	}
}

func (d *Daemon) recordHostSuspend(at time.Time, gap time.Duration) {
	if at.IsZero() {
		at = time.Now()
	}
	d.mu.Lock()
	d.hostSuspendCount++
	d.lastHostSuspendAt = at
	d.lastHostSuspendGap = gap
	d.mu.Unlock()
}

// handleClockJump distinguishes a forward host/VM suspend-resume from a backward
// clock step and resets the WhatsApp socket without misclassifying a host pause
// as a daemon connection stall.
func (d *Daemon) handleClockJump(gap time.Duration) {
	reason := "host suspend"
	if gap > 0 {
		d.recordHostSuspend(time.Now(), gap)
		d.log.Warnf("host suspend/resume detected (wall-clock jump gap≈%s; host/VM was paused, not a daemon stall); resetting connection", gap.Round(time.Second))
	} else {
		reason = "backward clock step"
		d.log.Warnf("wall-clock stepped backward (delta≈%s); resetting connection", gap.Round(time.Second))
	}

	d.mu.Lock()
	state := d.state
	d.mu.Unlock()
	if state == "not_linked" || state == "pairing" || state == "logged_out" {
		return
	}
	d.resetConnection(reason, false, "")
}

func (d *Daemon) resetClockSample() {
	now := time.Now()
	d.mu.Lock()
	d.lastClockSample = now
	d.lastClockUnix = now.Unix()
	d.mu.Unlock()
}

// detectClockJump compares wall-clock advance to monotonic advance since the last sample.
// After VM suspend/resume, wall jumps while mono only advances by the short time since wake.
func (d *Daemon) detectClockJump() (bool, time.Duration) {
	now := time.Now()
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.lastClockSample.IsZero() || d.lastClockUnix == 0 {
		d.lastClockSample = now
		d.lastClockUnix = now.Unix()
		return false, 0
	}
	monoDelta := now.Sub(d.lastClockSample) // uses monotonic when available
	wallDelta := time.Duration(now.Unix()-d.lastClockUnix) * time.Second
	d.lastClockSample = now
	d.lastClockUnix = now.Unix()

	if wallDelta > monoDelta+ClockJumpThreshold {
		return true, wallDelta
	}
	if wallDelta < -ClockJumpThreshold {
		return true, wallDelta
	}
	return false, 0
}

// startLivenessProbe kicks off a bounded keepalive probe in a goroutine so the
// health monitor loop never blocks on whatsmeow's socket lock.
func (d *Daemon) startLivenessProbe() {
	d.mu.Lock()
	state := d.state
	if d.probeInFlight || state != "connected" || !d.connectedCached.Load() {
		d.mu.Unlock()
		return
	}
	d.probeInFlight = true
	d.mu.Unlock()

	go func() {
		defer func() {
			d.mu.Lock()
			d.probeInFlight = false
			d.mu.Unlock()
		}()
		d.runLivenessProbe(context.Background())
	}()
}

// runLivenessProbe performs one keepalive probe (synchronous; used by startLivenessProbe and tests).
func (d *Daemon) runLivenessProbe(parent context.Context) {
	d.mu.Lock()
	state := d.state
	d.mu.Unlock()
	if state != "connected" || !d.connectedCached.Load() {
		return
	}
	ctx, cancel := context.WithTimeout(parent, ProbeTimeout)
	defer cancel()
	ok, err := d.probeKeepAlive(ctx)
	d.mu.Lock()
	d.lastProbeAt = time.Now()
	d.mu.Unlock()
	if err != nil {
		d.log.Warnf("liveness probe error: %v", err)
		return
	}
	if ok {
		d.markKeepAliveOK(time.Now())
		return
	}
	d.log.Warnf("liveness probe: keepalive did not succeed")
}

func (d *Daemon) probeKeepAlive(ctx context.Context) (bool, error) {
	if d.probeFn != nil {
		return d.probeFn(ctx)
	}
	cli := d.client()
	if cli == nil {
		return false, errors.New("no client")
	}
	ok, cont := cli.DangerousInternals().SendKeepAlive(ctx)
	if !cont {
		return false, errors.New("keepalive loop stopped")
	}
	return ok, nil
}

// keepAliveAge returns wall-clock age of last successful keepalive, or 0 if unknown.
func (d *Daemon) keepAliveAge() time.Duration {
	d.mu.Lock()
	t := d.lastKeepAliveOK
	d.mu.Unlock()
	if t.IsZero() {
		return 0
	}
	return wallSince(t)
}

// livenessOK reports whether a connected daemon still looks alive for /status + watchdog.
func (d *Daemon) livenessOK() bool {
	d.mu.Lock()
	state := d.state
	lastKA := d.lastKeepAliveOK
	started := d.startedAt
	d.mu.Unlock()
	if state != "connected" {
		return true // not expected to be live-keepalive yet
	}
	// "Never marked" must use IsZero — wallSince truncates / can be 0 for a fresh mark
	// within the same second (or sub-second), which must NOT look like never-marked.
	if lastKA.IsZero() {
		return wallSince(started) < SilentDeadThreshold
	}
	return wallSince(lastKA) < SilentDeadThreshold
}

// stallReason returns a non-empty reason when the connection looks wedged.
func (d *Daemon) stallReason() string {
	d.mu.Lock()
	state := d.state
	lastEvent := d.lastEventAt
	kaFails := d.keepaliveFailCount
	firstKA := d.firstKeepAliveFail
	lastKAOK := d.lastKeepAliveOK
	lastSendFail := d.lastSendFailAt
	sendFails := d.sendFailCount
	d.mu.Unlock()

	if state == "not_linked" || state == "pairing" || state == "logged_out" {
		return ""
	}

	if kaFails >= KeepAliveStallCount && !firstKA.IsZero() && time.Since(firstKA) >= RecoveryCooldown {
		return "sustained keepalive failures"
	}

	// Silent-dead: connected but no successful keepalive for too long (wall clock).
	// Healthy connections succeed every ~20–30s and our probe refreshes lastKeepAliveOK.
	if state == "connected" && d.connectedCached.Load() && !lastKAOK.IsZero() {
		if wallSince(lastKAOK) >= SilentDeadThreshold {
			return "silent dead connection (no successful keepalive)"
		}
	}

	// Recent send timeout/failure while we still think we're connected.
	if state == "connected" && sendFails > 0 && !lastSendFail.IsZero() && time.Since(lastSendFail) < RecoveryCooldown {
		return "send failure while connected"
	}

	// Wedged disconnect/reconnect: stuck in connecting/disconnected too long with no progress.
	if (state == "connecting" || state == "disconnected") && !lastEvent.IsZero() && time.Since(lastEvent) >= StallNoEventThreshold {
		return "stuck in " + state
	}
	return ""
}

func (d *Daemon) checkConnectionHealth() {
	reason := d.stallReason()
	if reason == "" {
		return
	}

	d.mu.Lock()
	lastRecovery := d.lastRecoveryAt
	attempts := d.recoveryAttempts
	d.mu.Unlock()

	if !lastRecovery.IsZero() && time.Since(lastRecovery) < RecoveryCooldown {
		return
	}

	d.log.Warnf("connection stall detected (%s); attempting recovery (attempt %d/%d)", reason, attempts+1, MaxRecoveryAttempts)
	d.attemptConnectionRecovery(reason)
}

func (d *Daemon) attemptConnectionRecovery(reason string) {
	d.resetConnection(reason, true, "stall recovery: "+reason)
}

func (d *Daemon) resetConnection(reason string, countAttempt bool, stateErr string) {
	var attempts int
	if countAttempt {
		d.mu.Lock()
		// Prior attempts already used up the budget without a lasting Connected restore.
		if d.recoveryAttempts >= MaxRecoveryAttempts {
			d.mu.Unlock()
			d.log.Errorf("connection recovery: %d attempts without lasting recovery; exiting for watchdog restart", d.recoveryAttempts)
			d.exitForWatchdog(3)
			return
		}
		d.lastRecoveryAt = time.Now()
		d.recoveryAttempts++
		attempts = d.recoveryAttempts
		d.mu.Unlock()
	}

	cli := d.client()
	if cli == nil {
		return
	}

	// ResetConnection forces whatsmeow's internal auto-reconnect. Do NOT also call
	// connectWithRetry — that races / double-connects with the library's own loop.
	// Bound with wall-clock Unix so a VM suspend cannot freeze the deadline forever.
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer func() { _ = recover() }()
		cli.ResetConnection()
	}()
	deadlineUnix := time.Now().Unix() + int64((resetConnectionTimeout+time.Second-1)/time.Second)
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-done:
			if countAttempt {
				d.log.Infof("connection recovery: ResetConnection completed (attempt %d, %s); waiting for reconnect", attempts, reason)
			} else {
				d.log.Infof("host suspend recovery: ResetConnection completed (%s); waiting for reconnect", reason)
			}
			d.setState("connecting", stateErr)
			d.cacheConnState(false, d.loggedInCached.Load())
			d.mu.Lock()
			d.keepaliveFailCount = 0
			d.firstKeepAliveFail = time.Time{}
			d.sendFailCount = 0
			d.mu.Unlock()
			d.resetClockSample()
			return
		case <-tick.C:
			if time.Now().Unix() >= deadlineUnix {
				d.log.Errorf("connection recovery: ResetConnection hung (socket lock wedged); exiting for watchdog restart")
				d.exitForWatchdog(2)
				return
			}
		}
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

func isTimeoutErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, os.ErrDeadlineExceeded) {
		return true
	}
	var ne interface{ Timeout() bool }
	if errors.As(err, &ne) && ne.Timeout() {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "timeout") || strings.Contains(msg, "timed out") ||
		strings.Contains(msg, "deadline exceeded")
}
