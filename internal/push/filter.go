package push

import "strings"

// Default noise rules: own sent messages, reactions, and stickers must not trigger
// webhook alerts unless explicitly opted in. Wildcards ("*", "message.*") do not
// count as opt-in — the exact event name must appear in the enabled patterns.
// Stickers arrive as message.received with media_type=sticker; they are suppressed
// unless Config.IncludeStickers is true.

// IsSticker reports whether e is a sticker message (media_type=sticker).
func IsSticker(e Event) bool {
	mt, _ := e.Fields["media_type"].(string)
	return strings.EqualFold(mt, "sticker")
}

// IsFromMe reports whether e is marked as sent by this account.
func IsFromMe(e Event) bool {
	if e.Event == EventMessageSent {
		return true
	}
	v, ok := e.Fields["from_me"].(bool)
	return ok && v
}

// exactPatternMatch reports whether patterns contain the exact event name
// (not "*" or a "prefix.*" wildcard). Explicit listing is the opt-in for noisy types.
func exactPatternMatch(patterns []string, event string) bool {
	for _, p := range patterns {
		p = strings.TrimSpace(p)
		if p == "" || p == "*" || strings.HasSuffix(p, ".*") {
			continue
		}
		if p == event {
			return true
		}
	}
	return false
}

// SuppressNoisy reports whether e should be dropped under the default noise rules
// for the given event patterns. Stickers are always suppressed unless includeStickers.
// Own-sent messages and reactions are suppressed unless the exact event type is listed.
func SuppressNoisy(e Event, patterns []string, includeStickers bool) bool {
	if e.Event == EventPushTest {
		return false
	}
	if IsSticker(e) && !includeStickers {
		return true
	}
	if e.Event == EventMessageReaction {
		return !exactPatternMatch(patterns, EventMessageReaction)
	}
	if e.Event == EventMessageSent || (e.Event == EventMessageReceived && IsFromMe(e)) {
		return !exactPatternMatch(patterns, EventMessageSent)
	}
	return false
}

// QualifyingIncoming reports whether e is an incoming message suitable for
// webhook alert routing (instant / batch / priority / ignore). Own messages,
// reactions, and stickers are never qualifying.
func QualifyingIncoming(e Event) bool {
	if e.Event != EventMessageReceived {
		return false
	}
	if IsFromMe(e) || IsSticker(e) {
		return false
	}
	return true
}
