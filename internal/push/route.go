package push

import (
	"encoding/json"
	"strings"
	"sync"
	"time"
)

// RouteStore is the SQLite-backed webhook routing surface used by Router.
type RouteStore interface {
	WebhookDeliveryForChat(chatJID string) (decision string, err error)
	BatchInterval() time.Duration
	CleanupExpiredRules() (int, error)
}

// chatJIDEqual compares chat JIDs loosely (exact match after trim).
func chatJIDEqual(a, b string) bool {
	return strings.TrimSpace(a) == strings.TrimSpace(b)
}

// Decision constants mirrored from store (stringly typed to avoid an import cycle).
const (
	DecisionDrop    = "drop"
	DecisionInstant = "instant"
	DecisionBatch   = "batch"
)

// Router applies SQLite webhook routing (ignore / priority / instant / batch) on top of a Pusher.
// Ignored chats suppress ALL events that carry a matching ChatJID. Qualifying message.received
// events are further routed (instant / batch / priority). Other events pass through to Enqueue
// after the ignore check.
//
// Default global mode is instant (no batching). Empty batches are never flushed.
// Close waits for any in-flight timer flush before closing the underlying Pusher.
type Router struct {
	push  *Pusher
	store RouteStore
	log   Logger

	mu      sync.Mutex
	closed  bool
	pending []Event // qualifying messages waiting for the next batch flush
	timer   *time.Timer
	flushWG sync.WaitGroup // tracks in-flight flush() Enqueue calls
	now     func() time.Time
	afterFn func(time.Duration, func()) *time.Timer
}

// NewRouter wraps p with store-backed routing. Returns a passthrough-like router even when p is nil
// (all methods become no-ops) so the daemon can always hold a Router.
func NewRouter(p *Pusher, store RouteStore, log Logger) *Router {
	if log == nil {
		log = nopLogger{}
	}
	r := &Router{
		push:  p,
		store: store,
		log:   log,
		now:   time.Now,
		afterFn: func(d time.Duration, f func()) *time.Timer {
			return time.AfterFunc(d, f)
		},
	}
	return r
}

// Pusher exposes the underlying pusher (may be nil).
func (r *Router) Pusher() *Pusher {
	if r == nil {
		return nil
	}
	return r.push
}

// Enabled reports whether the underlying pusher would accept this event type.
func (r *Router) Enabled(event string) bool {
	if r == nil {
		return false
	}
	return r.push.Enabled(event)
}

// Enqueue routes e. Nil-safe; never blocks or panics.
func (r *Router) Enqueue(e Event) {
	if r == nil || r.push == nil {
		return
	}
	defer func() { _ = recover() }()

	decision := DecisionInstant
	if r.store != nil && e.ChatJID != "" {
		_, _ = r.store.CleanupExpiredRules()
		d, err := r.store.WebhookDeliveryForChat(e.ChatJID)
		if err != nil {
			r.log.Warnf("webhook route: decision for chat failed: %v; delivering instantly", err)
		} else {
			decision = d
		}
		// Ignored chats suppress every chat-scoped event (edits, receipts, presence, …).
		if decision == DecisionDrop {
			return
		}
	}

	if !QualifyingIncoming(e) || r.store == nil {
		r.push.Enqueue(e)
		return
	}

	switch decision {
	case DecisionBatch:
		// Apply the same chat/sender/event filters as instant delivery before buffering,
		// because the eventual message.batch envelope has no ChatJID/SenderJID of its own.
		if !r.push.shouldAccept(e) {
			return
		}
		r.accumulate(e)
	default: // instant (and unknown → safe default)
		r.push.Enqueue(e)
	}
}

func (r *Router) accumulate(e Event) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return
	}
	r.pending = append(r.pending, e)
	if r.timer == nil {
		interval := r.store.BatchInterval()
		if interval <= 0 {
			interval = 30 * time.Minute
		}
		r.timer = r.afterFn(interval, r.flush)
	}
}

// flush drains the pending batch and delivers it. Safe to call from the interval timer or Close.
func (r *Router) flush() {
	r.mu.Lock()
	if r.timer != nil {
		r.timer.Stop()
		r.timer = nil
	}
	batch := r.pending
	r.pending = nil
	if len(batch) == 0 {
		r.mu.Unlock()
		return // never fire empty batches
	}
	// Register in-flight work before unlocking so Close can Wait for Enqueue to finish.
	r.flushWG.Add(1)
	r.mu.Unlock()
	defer r.flushWG.Done()

	if r.push != nil {
		r.push.Enqueue(NewBatchEvent(batch, r.now().Unix()))
	}
}

// FlushNow forces a batch flush (for tests / shutdown). No-op if nothing is pending.
func (r *Router) FlushNow() {
	if r == nil {
		return
	}
	r.flush()
}

// FlushChat immediately delivers any pending batched qualifying messages for chatJID
// as individual instant events (so a newly auto-promoted chat does not wait for the
// next batch tick). Returns the number of messages flushed. Other chats' pending
// events are left in the batch buffer.
func (r *Router) FlushChat(chatJID string) int {
	if r == nil || r.push == nil || strings.TrimSpace(chatJID) == "" {
		return 0
	}
	r.mu.Lock()
	if r.closed || len(r.pending) == 0 {
		r.mu.Unlock()
		return 0
	}
	var keep, flush []Event
	for _, e := range r.pending {
		if chatJIDEqual(e.ChatJID, chatJID) {
			flush = append(flush, e)
		} else {
			keep = append(keep, e)
		}
	}
	r.pending = keep
	if len(keep) == 0 && r.timer != nil {
		r.timer.Stop()
		r.timer = nil
	}
	n := len(flush)
	if n > 0 {
		r.flushWG.Add(1)
	}
	r.mu.Unlock()
	if n == 0 {
		return 0
	}
	defer r.flushWG.Done()
	for _, e := range flush {
		r.push.Enqueue(e)
	}
	return n
}

// Close drains any pending batch, waits for in-flight timer flushes, then closes the pusher.
func (r *Router) Close() {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.closed = true
	if r.timer != nil {
		r.timer.Stop()
		r.timer = nil
	}
	batch := r.pending
	r.pending = nil
	if len(batch) > 0 {
		r.flushWG.Add(1)
	}
	r.mu.Unlock()

	if len(batch) > 0 {
		if r.push != nil {
			r.push.Enqueue(NewBatchEvent(batch, r.now().Unix()))
		}
		r.flushWG.Done()
	}

	// Wait for any timer-driven flush that already took ownership of a batch.
	r.flushWG.Wait()

	if r.push != nil {
		r.push.Close()
	}
}

// SendTest delegates to the underlying pusher.
func (r *Router) SendTest() []TestResult {
	if r == nil {
		return nil
	}
	return r.push.SendTest()
}

// NewBatchEvent builds a message.batch envelope containing the given events.
// messages is a JSON-friendly []map of each event's marshaled fields.
// ChatJID/SenderJID are intentionally empty: per-message filtering must happen
// before accumulate (see Router.Enqueue); the envelope itself bypasses chat/sender lists.
func NewBatchEvent(events []Event, unixSec int64) Event {
	msgs := make([]map[string]any, 0, len(events))
	for _, e := range events {
		b, err := e.MarshalJSON()
		if err != nil {
			continue
		}
		m := map[string]any{}
		if err := json.Unmarshal(b, &m); err != nil {
			continue
		}
		msgs = append(msgs, m)
	}
	return NewEvent(EventMessageBatch, "", unixSec).
		With("count", len(msgs)).
		With("messages", msgs)
}
