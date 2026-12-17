package push

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"strings"
	"time"
)

// Event type names (the "event" field of the envelope).
const (
	EventMessageReceived   = "message.received" // incoming message (default push type)
	EventMessageSent       = "message.sent"     // message sent by this account (any device, or the wa CLI)
	EventMessageEdited     = "message.edited"
	EventMessageRevoked    = "message.revoked" // deleted for everyone
	EventMessageReaction   = "message.reaction"
	EventMessageBatch      = "message.batch" // batched delivery of qualifying message.received events
	EventReceiptDelivery   = "receipt.delivered"
	EventReceiptRead       = "receipt.read"
	EventReceiptPlayed     = "receipt.played"
	EventPresenceTyping    = "presence.typing"    // composing / paused in a chat
	EventPresenceUpdate    = "presence.update"    // online / offline (+ last seen)
	EventGroupSubject      = "group.subject"      // group renamed
	EventGroupParticipants = "group.participants" // join / leave / promote / demote
	EventGroupUpdated      = "group.updated"      // topic, locked, announce, ephemeral, deleted
	EventGroupJoined       = "group.joined"       // this account was added to / joined a group
	EventCallOffer         = "call.offer"
	EventCallAccepted      = "call.accepted"
	EventCallRejected      = "call.rejected"
	EventCallTerminated    = "call.terminated"
	EventConnectionState   = "connection.state"
	EventPushTest          = "push.test" // synthetic, from `wa push-test`
)

// AllEvents lists every event type the daemon can emit.
var AllEvents = []string{
	EventMessageReceived, EventMessageSent, EventMessageEdited, EventMessageRevoked, EventMessageReaction,
	EventMessageBatch,
	EventReceiptDelivery, EventReceiptRead, EventReceiptPlayed,
	EventPresenceTyping, EventPresenceUpdate,
	EventGroupSubject, EventGroupParticipants, EventGroupUpdated, EventGroupJoined,
	EventCallOffer, EventCallAccepted, EventCallRejected, EventCallTerminated,
	EventConnectionState, EventPushTest,
}

// Event is the one JSON envelope used for every event type. "event" names the type;
// type-specific fields (message_id, text, emoji, message_ids, state, ...) sit at the top
// level next to the common ones.
type Event struct {
	Event      string `json:"event"`
	EventID    string `json:"event_id"`  // unique per event; stable for message events (dedupe key)
	Timestamp  string `json:"timestamp"` // ISO-8601 UTC
	ChatJID    string `json:"chat_jid,omitempty"`
	ChatName   string `json:"chat_name,omitempty"`
	SenderJID  string `json:"sender_jid,omitempty"`
	SenderName string `json:"sender_name,omitempty"`
	IsGroup    *bool  `json:"is_group,omitempty"`

	// Fields holds the type-specific top-level fields.
	Fields map[string]any `json:"-"`

	stableID bool // EventID was supplied by the caller (eligible for dedupe)
}

// MarshalJSON flattens Fields into the envelope (common fields win on a name clash).
func (e Event) MarshalJSON() ([]byte, error) {
	type plain Event
	b, err := json.Marshal(plain(e))
	if err != nil {
		return nil, err
	}
	if len(e.Fields) == 0 {
		return b, nil
	}
	m := map[string]any{}
	if err := json.Unmarshal(b, &m); err != nil {
		return nil, err
	}
	for k, v := range e.Fields {
		if _, clash := m[k]; !clash {
			m[k] = v
		}
	}
	return json.Marshal(m)
}

func isoTime(unixSec int64) string {
	if unixSec <= 0 {
		return time.Now().UTC().Format(time.RFC3339)
	}
	return time.Unix(unixSec, 0).UTC().Format(time.RFC3339)
}

func randomID() string {
	b := make([]byte, 12)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// NewEvent builds an event of the given type. eventID may be "" (a random id is generated at push time).
func NewEvent(event, eventID string, unixSec int64) Event {
	return Event{Event: event, EventID: eventID, Timestamp: isoTime(unixSec), Fields: map[string]any{}, stableID: eventID != ""}
}

// WithChat sets chat and group info.
func (e Event) WithChat(jid, name string, isGroup bool) Event {
	e.ChatJID, e.ChatName = jid, name
	g := isGroup
	e.IsGroup = &g
	return e
}

// WithSender sets sender info.
func (e Event) WithSender(jid, name string) Event {
	e.SenderJID, e.SenderName = jid, name
	return e
}

// With sets one type-specific field. (Copies the map so Events stay independent.)
func (e Event) With(k string, v any) Event {
	m := make(map[string]any, len(e.Fields)+1)
	for kk, vv := range e.Fields {
		m[kk] = vv
	}
	m[k] = v
	e.Fields = m
	return e
}

// NewMessage builds message.received / message.sent. media and quotedID are omitted when empty.
func NewMessage(kind, id, chatJID, chatName, senderJID, senderName string, isGroup, fromMe bool, unixSec int64, text, media, quotedID string) Event {
	e := NewEvent(kind, kind+":"+id, unixSec).WithChat(chatJID, chatName, isGroup).WithSender(senderJID, senderName).
		With("message_id", id).With("text", text).With("from_me", fromMe)
	if media != "" {
		e = e.With("media_type", media)
	}
	if quotedID != "" {
		e = e.With("quoted_message_id", quotedID)
	}
	return e
}

// matchPattern reports whether an event name matches one pattern: "*", "prefix.*" or an exact name.
func matchPattern(pattern, name string) bool {
	pattern = strings.TrimSpace(pattern)
	switch {
	case pattern == "":
		return false
	case pattern == "*":
		return true
	case strings.HasSuffix(pattern, ".*"):
		return strings.HasPrefix(name, strings.TrimSuffix(pattern, "*"))
	default:
		return pattern == name
	}
}

func matchAny(patterns []string, name string) bool {
	for _, p := range patterns {
		if matchPattern(p, name) {
			return true
		}
	}
	return false
}

// jidMatches reports whether jid matches a filter entry: a full JID (user@server) or a bare
// phone number / user part (digits, optional +, spaces and dashes ignored).
func jidMatches(entry, jid string) bool {
	entry = strings.ToLower(strings.TrimSpace(entry))
	jid = strings.ToLower(strings.TrimSpace(jid))
	if entry == "" || jid == "" {
		return false
	}
	user, server, _ := strings.Cut(jid, "@")
	if i := strings.IndexAny(user, ":_"); i >= 0 {
		user = user[:i] // strip device suffix
	}
	if strings.Contains(entry, "@") {
		eu, es, _ := strings.Cut(entry, "@")
		if i := strings.IndexAny(eu, ":_"); i >= 0 {
			eu = eu[:i]
		}
		return eu == user && es == server
	}
	var b strings.Builder
	for _, r := range entry {
		if r >= '0' && r <= '9' {
			b.WriteRune(r)
		}
	}
	return b.Len() > 0 && b.String() == user
}

func jidInList(list []string, jid string) bool {
	for _, e := range list {
		if jidMatches(e, jid) {
			return true
		}
	}
	return false
}
