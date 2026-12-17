package push

import (
	"encoding/json"
	"sync"
	"time"
)

// RouteStore is the SQLite-backed webhook routing surface used by Router.
type RouteStore interface {
	WebhookDeliveryForChat(chatJID string) (decision string, err error)
	BatchInterval() time.Duration
	CleanupExpiredRules() (int, error)
}

// Decision constants mirrored from store (stringly typed to avoid an import cycle).
const (
	DecisionDrop    = "drop"
	DecisionInstant = "instant"
	DecisionBatch   = "batch"
)

// Router applies SQLite webhook routing (ignore / priority / instant / batch) on top of a Pusher.
// Non-qualifying events (and events that are not message.received) pass straight through to Enqueue
// after the Pusher's own noise filters. Qualifying message.received events are routed per chat.
//
// Default global mode is instant (no batching). Empty batches are never flushed.
type Router struct {
	push  *Pusher
	store RouteStore
	log   Logger

	mu      sync.Mutex
	closed  bool
	pending []Event // qualifying messages waiting for the next batch flush
	timer   *time.Timer
	now     func() time.Time // test hook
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

	// Only qualifying incoming messages participate in SQLite routing / batching.
	if !QualifyingIncoming(e) || r.store == nil {
		r.push.Enqueue(e)
		return
	}

	_, _ = r.store.CleanupExpiredRules()
	decision, err := r.store.WebhookDeliveryForChat(e.ChatJID)
	if err != nil {
		r.log.Warnf("webhook route: decision for chat failed: %v; delivering instantly", err)
		r.push.Enqueue(e)
		return
	}
	switch decision {
	case DecisionDrop:
		return
	case DecisionBatch:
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

func (r *Router) flush() {
	r.mu.Lock()
	if r.timer != nil {
		r.timer.Stop()
		r.timer = nil
	}
	batch := r.pending
	r.pending = nil
	r.mu.Unlock()

	if len(batch) == 0 {
		return // never fire empty batches
	}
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

// Close flushes any pending batch and closes the underlying pusher.
func (r *Router) Close() {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.closed = true
	r.mu.Unlock()
	r.flush() // deliver any pending messages before shutting down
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
