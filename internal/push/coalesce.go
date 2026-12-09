package push

import (
	"strings"
	"time"
)

// coalescer keeps high-frequency events from flooding the webhook when "*" is enabled:
//   - receipt.* events for the same chat+sender+type within CoalesceWindow are merged into one
//     event whose message_ids is the union (debounce, not polling);
//   - presence.* events identical in chat+sender+state are dropped if one was sent in the last PresenceMinInterval.
//
// All access is under Pusher.mu except timer callbacks, which take it themselves.
type coalescer struct {
	p        *Pusher
	pending  map[string]*pendingReceipt
	lastSent map[string]time.Time
}

type pendingReceipt struct {
	ev    Event
	ids   []string
	have  map[string]bool
	timer *time.Timer
}

func newCoalescer(p *Pusher) *coalescer {
	return &coalescer{p: p, pending: map[string]*pendingReceipt{}, lastSent: map[string]time.Time{}}
}

// add returns true if e was consumed (merged, rate-limited, or scheduled); the caller holds p.mu.
func (c *coalescer) add(e Event) bool {
	switch {
	case strings.HasPrefix(e.Event, "receipt."):
		key := e.Event + "|" + e.ChatJID + "|" + e.SenderJID
		ids, _ := e.Fields["message_ids"].([]string)
		if pr, ok := c.pending[key]; ok {
			for _, id := range ids {
				if !pr.have[id] {
					pr.have[id] = true
					pr.ids = append(pr.ids, id)
				}
			}
			return true
		}
		pr := &pendingReceipt{ev: e, have: map[string]bool{}}
		for _, id := range ids {
			if !pr.have[id] {
				pr.have[id] = true
				pr.ids = append(pr.ids, id)
			}
		}
		pr.timer = time.AfterFunc(c.p.cfg.CoalesceWindow, func() { c.fire(key) })
		c.pending[key] = pr
		return true
	case strings.HasPrefix(e.Event, "presence."):
		state, _ := e.Fields["state"].(string)
		if state == "" {
			if on, ok := e.Fields["online"].(bool); ok && on {
				state = "online"
			}
		}
		key := e.Event + "|" + e.ChatJID + "|" + e.SenderJID + "|" + state
		now := time.Now()
		if t, ok := c.lastSent[key]; ok && now.Sub(t) < c.p.cfg.PresenceMinInterval {
			return true // dropped
		}
		c.lastSent[key] = now
		if len(c.lastSent) > 5000 {
			for k, t := range c.lastSent {
				if now.Sub(t) > c.p.cfg.PresenceMinInterval {
					delete(c.lastSent, k)
				}
			}
		}
		return false
	}
	return false
}

func (c *coalescer) fire(key string) {
	c.p.mu.Lock()
	pr, ok := c.pending[key]
	if ok {
		delete(c.pending, key)
	}
	c.p.mu.Unlock()
	if ok {
		c.p.dispatch(pr.build())
	}
}

func (pr *pendingReceipt) build() Event {
	e := pr.ev.With("message_ids", pr.ids).With("count", len(pr.ids))
	return e
}

// flushAll dispatches every pending receipt immediately (used on Close).
func (c *coalescer) flushAll() {
	c.p.mu.Lock()
	prs := make([]*pendingReceipt, 0, len(c.pending))
	for k, pr := range c.pending {
		pr.timer.Stop()
		prs = append(prs, pr)
		delete(c.pending, k)
	}
	c.p.mu.Unlock()
	for _, pr := range prs {
		c.p.dispatch(pr.build())
	}
}
