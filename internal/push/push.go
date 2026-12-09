// Package push delivers real-time "new incoming message" events to an external
// webhook (e.g. a Grok Bot agent) as signed JSON POSTs.
//
// It is opt-in: with GROKBOT_WEBHOOK_URL unset, FromEnv returns nil and nothing is
// ever sent. Delivery is event-driven (one POST per message, triggered by the
// WhatsApp event) - there is no polling loop or interval timer. Failed deliveries
// are retried with exponential backoff and can never crash or block the daemon.
package push

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

const (
	EnvURL    = "GROKBOT_WEBHOOK_URL"
	EnvSecret = "GROKBOT_WEBHOOK_SECRET"

	EventMessageReceived = "message.received"

	HeaderSignature = "X-Signature"  // "sha256=<hex hmac of the raw body>"
	HeaderEvent     = "X-Event-Type" // e.g. message.received
	HeaderDelivery  = "X-Delivery-Id"
)

// Event is the JSON payload POSTed to the webhook.
type Event struct {
	Event           string `json:"event"`
	MessageID       string `json:"message_id"`
	ChatJID         string `json:"chat_jid"`
	ChatName        string `json:"chat_name"`
	SenderJID       string `json:"sender_jid"`
	SenderName      string `json:"sender_name"`
	IsGroup         bool   `json:"is_group"`
	Timestamp       string `json:"timestamp"` // RFC 3339 / ISO 8601, UTC
	Text            string `json:"text"`
	MediaType       string `json:"media_type,omitempty"`
	QuotedMessageID string `json:"quoted_message_id,omitempty"`
}

// NewEvent builds a message.received event with an ISO-8601 UTC timestamp.
func NewEvent(id, chatJID, chatName, senderJID, senderName string, isGroup bool, unixSec int64, text, mediaType, quotedID string) Event {
	return Event{
		Event: EventMessageReceived, MessageID: id, ChatJID: chatJID, ChatName: chatName,
		SenderJID: senderJID, SenderName: senderName, IsGroup: isGroup,
		Timestamp: time.Unix(unixSec, 0).UTC().Format(time.RFC3339),
		Text:      text, MediaType: mediaType, QuotedMessageID: quotedID,
	}
}

// Logger is the subset of the daemon logger used here.
type Logger interface {
	Infof(msg string, args ...interface{})
	Warnf(msg string, args ...interface{})
}

type nopLogger struct{}

func (nopLogger) Infof(string, ...interface{}) {}
func (nopLogger) Warnf(string, ...interface{}) {}

// Config configures a Pusher. Zero values get sane defaults.
type Config struct {
	URL         string
	Secret      string
	MaxAttempts int                 // total tries per event (default 5)
	BaseDelay   time.Duration       // first backoff (default 1s), doubled each retry
	MaxDelay    time.Duration       // backoff cap (default 30s)
	Timeout     time.Duration       // per-request timeout (default 10s)
	QueueSize   int                 // buffered events (default 256)
	Sleep       func(time.Duration) // test hook; default time.Sleep
	Client      *http.Client        // test hook
	Log         Logger
}

// Pusher queues events and delivers them in order from a single worker goroutine.
type Pusher struct {
	cfg   Config
	queue chan Event
	wg    sync.WaitGroup
	once  sync.Once
}

// FromEnv returns a Pusher configured from the environment, or nil (push disabled)
// when GROKBOT_WEBHOOK_URL is unset. If the URL is set without a secret, or is not a
// valid http(s) URL, push is disabled with a warning (we never send unsigned events).
func FromEnv(getenv func(string) string, log Logger) *Pusher {
	if log == nil {
		log = nopLogger{}
	}
	raw := strings.TrimSpace(getenv(EnvURL))
	if raw == "" {
		return nil
	}
	secret := getenv(EnvSecret)
	if secret == "" {
		log.Warnf("webhook push disabled: %s is set but %s is empty (refusing to send unsigned events)", EnvURL, EnvSecret)
		return nil
	}
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		log.Warnf("webhook push disabled: %s is not a valid http(s) URL", EnvURL)
		return nil
	}
	log.Infof("webhook push enabled (host %s)", u.Host) // never log the full URL/secret
	return New(Config{URL: raw, Secret: secret, Log: log})
}

// New starts a Pusher.
func New(cfg Config) *Pusher {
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
	if cfg.Sleep == nil {
		cfg.Sleep = time.Sleep
	}
	if cfg.Client == nil {
		cfg.Client = &http.Client{Timeout: cfg.Timeout}
	}
	if cfg.Log == nil {
		cfg.Log = nopLogger{}
	}
	p := &Pusher{cfg: cfg, queue: make(chan Event, cfg.QueueSize)}
	p.wg.Add(1)
	go p.worker()
	return p
}

// Enqueue schedules delivery of e. It is nil-safe (a nil Pusher is "disabled"),
// never blocks, and never panics; if the queue is full the event is dropped with a warning.
func (p *Pusher) Enqueue(e Event) {
	if p == nil {
		return
	}
	defer func() { _ = recover() }() // e.g. send on closed channel after Close
	select {
	case p.queue <- e:
	default:
		p.cfg.Log.Warnf("webhook push queue full; dropping event %s", e.MessageID)
	}
}

// Close stops accepting events and waits for queued deliveries to finish.
func (p *Pusher) Close() {
	if p == nil {
		return
	}
	p.once.Do(func() { close(p.queue) })
	p.wg.Wait()
}

// Sign returns "sha256=" + hex(HMAC-SHA256(secret, body)).
func Sign(secret string, body []byte) string {
	m := hmac.New(sha256.New, []byte(secret))
	m.Write(body)
	return "sha256=" + hex.EncodeToString(m.Sum(nil))
}

func (p *Pusher) worker() {
	defer p.wg.Done()
	for e := range p.queue {
		p.deliver(e)
	}
}

func (p *Pusher) deliver(e Event) {
	defer func() {
		if r := recover(); r != nil {
			p.cfg.Log.Warnf("webhook push panic recovered for %s: %v", e.MessageID, r)
		}
	}()
	body, err := json.Marshal(e)
	if err != nil {
		p.cfg.Log.Warnf("webhook push: marshal %s: %v", e.MessageID, err)
		return
	}
	delay := p.cfg.BaseDelay
	for attempt := 1; attempt <= p.cfg.MaxAttempts; attempt++ {
		retry, err := p.post(e, body)
		if err == nil {
			return
		}
		if !retry || attempt == p.cfg.MaxAttempts {
			p.cfg.Log.Warnf("webhook push: giving up on %s after %d attempt(s): %v", e.MessageID, attempt, err)
			return
		}
		p.cfg.Log.Warnf("webhook push: attempt %d for %s failed (%v); retrying in %s", attempt, e.MessageID, err, delay)
		p.cfg.Sleep(delay)
		delay *= 2
		if delay > p.cfg.MaxDelay {
			delay = p.cfg.MaxDelay
		}
	}
}

// post sends one request. retry reports whether a failure is worth retrying.
func (p *Pusher) post(e Event, body []byte) (retry bool, err error) {
	req, err := http.NewRequest(http.MethodPost, p.cfg.URL, bytes.NewReader(body))
	if err != nil {
		return false, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(HeaderSignature, Sign(p.cfg.Secret, body))
	req.Header.Set(HeaderEvent, e.Event)
	req.Header.Set(HeaderDelivery, e.MessageID)
	resp, err := p.cfg.Client.Do(req)
	if err != nil {
		return true, err // network error / timeout
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
	switch {
	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		return false, nil
	case resp.StatusCode >= 500 || resp.StatusCode == 429 || resp.StatusCode == 408:
		return true, fmt.Errorf("HTTP %d", resp.StatusCode)
	default:
		return false, fmt.Errorf("HTTP %d (not retried)", resp.StatusCode)
	}
}
