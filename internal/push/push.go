// Package push delivers real-time WhatsApp events to one or more webhooks as signed JSON POSTs.
//
// It is opt-in: with no target configured (GROKBOT_WEBHOOK_URL unset and no targets file),
// FromEnv returns nil and nothing is ever sent. Instant delivery is event-driven - one POST per
// event, triggered by the WhatsApp event itself. Optional SQLite-backed batch mode (see Router)
// accumulates qualifying messages and flushes on an interval; empty batches are never sent.
// Own-sent messages, reactions, and stickers are suppressed by default (see SuppressNoisy).
// Failed deliveries are retried with exponential backoff and can never crash or block the daemon.
//
// Every request carries GitHub-style HMAC headers over the raw body:
//
//	X-Hub-Signature-256: sha256=<hex HMAC-SHA256(secret, body)>
//	X-Signature:         same value (kept for compatibility)
package push

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

const (
	HeaderHubSignature = "X-Hub-Signature-256"
	HeaderSignature    = "X-Signature"
	HeaderEvent        = "X-Event-Type"
	HeaderDelivery     = "X-Delivery-Id"
)

// Logger is the subset of the daemon logger used here.
type Logger interface {
	Infof(msg string, args ...interface{})
	Warnf(msg string, args ...interface{})
}

type nopLogger struct{}

func (nopLogger) Infof(string, ...interface{}) {}
func (nopLogger) Warnf(string, ...interface{}) {}

// Target is one webhook receiver with its own signing secret.
type Target struct {
	Name   string   `json:"name"`
	URL    string   `json:"url"`
	Secret string   `json:"secret"`
	Events []string `json:"events,omitempty"` // optional per-target override of Config.Events
}

// Config configures a Pusher. Zero values get sane defaults.
type Config struct {
	// Targets receive events. URL/Secret are shorthand for a single target named "default".
	Targets []Target
	URL     string
	Secret  string

	Events         []string // event patterns; default ["message.received"]; "*" = all, "message.*" = prefix
	Chats          []string // allow-list of chats (JID or phone digits); empty = all
	ExcludeChats   []string
	Senders        []string // allow-list of senders; empty = all
	ExcludeSenders []string

	CoalesceWindow      time.Duration // merge receipts per chat/sender/type within this window (default 2s)
	PresenceMinInterval time.Duration // min gap between identical presence events (default 10s)

	// IncludeStickers allows sticker message.received events through the default noise filter.
	// Stickers are suppressed by default to avoid noisy webhook alerts.
	IncludeStickers bool

	MaxAttempts int                 // total tries per event per target (default 5)
	BaseDelay   time.Duration       // first backoff (default 1s), doubled each retry
	MaxDelay    time.Duration       // backoff cap (default 30s)
	Timeout     time.Duration       // per-request timeout (default 10s)
	QueueSize   int                 // buffered events per target (default 256)
	Sleep       func(time.Duration) // test hook; default time.Sleep
	Client      *http.Client        // test hook
	Log         Logger
}

type target struct {
	Target
	queue chan Event
}

// Pusher filters events, then delivers them to every matching target, in order, from one worker per target.
type Pusher struct {
	cfg     Config
	targets []*target
	wg      sync.WaitGroup

	mu     sync.Mutex // guards closed, seen and the coalescer
	closed bool
	seen   map[string]struct{}
	seenQ  []string
	co     *coalescer
}

// New starts a Pusher. It returns nil if no target has a URL.
func New(cfg Config) *Pusher {
	if len(cfg.Targets) == 0 && cfg.URL != "" {
		cfg.Targets = []Target{{Name: "default", URL: cfg.URL, Secret: cfg.Secret}}
	}
	if len(cfg.Events) == 0 {
		cfg.Events = []string{EventMessageReceived}
	}
	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = 5
	}
	if cfg.BaseDelay <= 0 {
		cfg.BaseDelay = time.Second
	}
	if cfg.MaxDelay <= 0 {
		cfg.MaxDelay = 30 * time.Second
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 10 * time.Second
	}
	if cfg.QueueSize <= 0 {
		cfg.QueueSize = 256
	}
	if cfg.CoalesceWindow <= 0 {
		cfg.CoalesceWindow = 2 * time.Second
	}
	if cfg.PresenceMinInterval <= 0 {
		cfg.PresenceMinInterval = 10 * time.Second
	}
	if cfg.Sleep == nil {
		cfg.Sleep = time.Sleep
	}
	if cfg.Client == nil {
		cfg.Client = &http.Client{Timeout: cfg.Timeout}
	}
	if cfg.Log == nil {
		cfg.Log = nopLogger{}
	}
	p := &Pusher{cfg: cfg, seen: map[string]struct{}{}}
	p.co = newCoalescer(p)
	for i, t := range cfg.Targets {
		if t.URL == "" {
			continue
		}
		if t.Name == "" {
			t.Name = fmt.Sprintf("target%d", i+1)
		}
		tg := &target{Target: t, queue: make(chan Event, cfg.QueueSize)}
		p.targets = append(p.targets, tg)
		p.wg.Add(1)
		go p.worker(tg)
	}
	if len(p.targets) == 0 {
		return nil
	}
	return p
}

// NumTargets returns the number of configured targets.
func (p *Pusher) NumTargets() int {
	if p == nil {
		return 0
	}
	return len(p.targets)
}

// Enabled reports whether an event of this type would be pushed to at least one target
// (before chat/sender filters). Nil-safe.
func (p *Pusher) Enabled(event string) bool {
	if p == nil {
		return false
	}
	for _, t := range p.targets {
		if p.targetWants(t, event) {
			return true
		}
	}
	return false
}

func (p *Pusher) targetWants(t *target, event string) bool {
	patterns := p.cfg.Events
	if len(t.Events) > 0 {
		patterns = t.Events
	}
	if matchAny(patterns, event) {
		return true
	}
	// Batched alerts are the delayed form of message.received; deliver them whenever
	// the target would accept an instant message.received (default event set).
	if event == EventMessageBatch {
		return matchAny(patterns, EventMessageReceived)
	}
	return false
}

// passes applies the chat/sender allow and deny lists. Events with no chat or sender
// (e.g. connection.state) are not subject to those lists.
func (p *Pusher) passes(e Event) bool {
	c := p.cfg
	if e.ChatJID != "" {
		if len(c.Chats) > 0 && !jidInList(c.Chats, e.ChatJID) {
			return false
		}
		if jidInList(c.ExcludeChats, e.ChatJID) {
			return false
		}
	}
	if e.SenderJID != "" {
		if len(c.Senders) > 0 && !jidInList(c.Senders, e.SenderJID) {
			return false
		}
		if jidInList(c.ExcludeSenders, e.SenderJID) {
			return false
		}
	}
	return true
}

// shouldAccept reports whether e would pass event enablement, chat/sender filters,
// and the default noise rules for the global Events list. Used by Router before
// accumulating into a batch (message.batch has no ChatJID/SenderJID of its own).
func (p *Pusher) shouldAccept(e Event) bool {
	if p == nil {
		return false
	}
	if !p.Enabled(e.Event) || !p.passes(e) {
		return false
	}
	if SuppressNoisy(e, p.cfg.Events, p.cfg.IncludeStickers) {
		return false
	}
	return true
}

// Enqueue filters e and schedules delivery. It is nil-safe, never blocks and never panics.
// Receipts are coalesced and presence is rate-limited so "*" does not flood the webhook.
// Own-sent messages, reactions, and stickers are suppressed by default (see SuppressNoisy).
func (p *Pusher) Enqueue(e Event) {
	if p == nil {
		return
	}
	defer func() { _ = recover() }()
	if !p.Enabled(e.Event) || !p.passes(e) {
		return
	}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	handled := p.co.add(e) // receipts / presence
	p.mu.Unlock()
	if !handled {
		p.dispatch(e)
	}
}

// dispatch assigns an id, dedupes stable ids, and queues e to each wanting target.
// Per-target noise filtering drops own-sent messages, reactions, and stickers unless
// that target (or the global Events list) explicitly lists the exact event type.
func (p *Pusher) dispatch(e Event) {
	defer func() { _ = recover() }()
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	if e.EventID == "" {
		e.EventID = randomID()
	} else if e.stableID {
		if _, dup := p.seen[e.EventID]; dup {
			p.mu.Unlock()
			return
		}
		p.seen[e.EventID] = struct{}{}
		p.seenQ = append(p.seenQ, e.EventID)
		if len(p.seenQ) > 2000 {
			delete(p.seen, p.seenQ[0])
			p.seenQ = p.seenQ[1:]
		}
	}
	p.mu.Unlock()
	for _, t := range p.targets {
		if !p.targetWants(t, e.Event) {
			continue
		}
		patterns := p.cfg.Events
		if len(t.Events) > 0 {
			patterns = t.Events
		}
		if SuppressNoisy(e, patterns, p.cfg.IncludeStickers) {
			continue
		}
		select {
		case t.queue <- e:
		default:
			p.cfg.Log.Warnf("webhook push[%s]: queue full; dropping %s %s", t.Name, e.Event, e.EventID)
		}
	}
}

// Close flushes coalesced events, stops accepting new ones, and waits for queued deliveries.
func (p *Pusher) Close() {
	if p == nil {
		return
	}
	p.co.flushAll() // dispatches pending receipts while still open
	p.mu.Lock()
	if !p.closed {
		p.closed = true
		for _, t := range p.targets {
			close(t.queue)
		}
	}
	p.mu.Unlock()
	p.wg.Wait()
}

// Sign returns "sha256=" + hex(HMAC-SHA256(secret, body)).
func Sign(secret string, body []byte) string {
	m := hmac.New(sha256.New, []byte(secret))
	m.Write(body)
	return "sha256=" + hex.EncodeToString(m.Sum(nil))
}

func (p *Pusher) worker(t *target) {
	defer p.wg.Done()
	for e := range t.queue {
		p.deliver(t, e)
	}
}

func chatty(event string) bool {
	return strings.HasPrefix(event, "receipt.") || strings.HasPrefix(event, "presence.")
}

func (p *Pusher) deliver(t *target, e Event) {
	defer func() {
		if r := recover(); r != nil {
			p.cfg.Log.Warnf("webhook push[%s]: panic recovered for %s: %v", t.Name, e.EventID, r)
		}
	}()
	body, err := e.MarshalJSON()
	if err != nil {
		p.cfg.Log.Warnf("webhook push[%s]: marshal %s: %v", t.Name, e.EventID, err)
		return
	}
	delay := p.cfg.BaseDelay
	for attempt := 1; attempt <= p.cfg.MaxAttempts; attempt++ {
		status, retry, err := p.post(t, e, body)
		if err == nil {
			if !chatty(e.Event) {
				p.cfg.Log.Infof("webhook push[%s]: delivered %s (%s) HTTP %d", t.Name, e.Event, e.EventID, status)
			}
			return
		}
		if !retry || attempt == p.cfg.MaxAttempts {
			p.cfg.Log.Warnf("webhook push[%s]: giving up on %s (%s) after %d attempt(s): %v", t.Name, e.Event, e.EventID, attempt, err)
			return
		}
		p.cfg.Log.Warnf("webhook push[%s]: attempt %d for %s failed (%v); retrying in %s", t.Name, attempt, e.EventID, err, delay)
		p.cfg.Sleep(delay)
		delay *= 2
		if delay > p.cfg.MaxDelay {
			delay = p.cfg.MaxDelay
		}
	}
}

// post sends one request. retry reports whether a failure is worth retrying.
func (p *Pusher) post(t *target, e Event, body []byte) (status int, retry bool, err error) {
	req, err := http.NewRequest(http.MethodPost, t.URL, bytes.NewReader(body))
	if err != nil {
		return 0, false, fmt.Errorf("bad request")
	}
	sig := Sign(t.Secret, body)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "wa-push/1")
	req.Header.Set(HeaderHubSignature, sig)
	req.Header.Set(HeaderSignature, sig)
	req.Header.Set(HeaderEvent, e.Event)
	req.Header.Set(HeaderDelivery, e.EventID)
	resp, err := p.cfg.Client.Do(req)
	if err != nil {
		return 0, true, fmt.Errorf("network error") // do not echo the URL
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
	switch {
	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		return resp.StatusCode, false, nil
	case resp.StatusCode >= 500 || resp.StatusCode == 429 || resp.StatusCode == 408:
		return resp.StatusCode, true, fmt.Errorf("HTTP %d", resp.StatusCode)
	default:
		return resp.StatusCode, false, fmt.Errorf("HTTP %d (not retried)", resp.StatusCode)
	}
}

// TestResult is the outcome of a synthetic delivery to one target.
type TestResult struct {
	Target string `json:"target"`
	Status int    `json:"status"`
	OK     bool   `json:"ok"`
	Error  string `json:"error,omitempty"`
}

// SendTest synchronously POSTs a synthetic push.test event to every target (one attempt each,
// ignoring event/chat filters) and returns the HTTP status per target. Target URLs and secrets are never returned.
func (p *Pusher) SendTest() []TestResult {
	if p == nil {
		return nil
	}
	e := NewEvent(EventPushTest, "", 0).With("message", "synthetic test event from wa push-test")
	e.EventID = randomID()
	body, _ := e.MarshalJSON()
	var out []TestResult
	for _, t := range p.targets {
		status, _, err := p.post(t, e, body)
		r := TestResult{Target: t.Name, Status: status, OK: err == nil}
		if err != nil {
			r.Error = err.Error()
		}
		p.cfg.Log.Infof("webhook push[%s]: push.test (%s) HTTP %d ok=%v", t.Name, e.EventID, status, r.OK)
		out = append(out, r)
	}
	return out
}
