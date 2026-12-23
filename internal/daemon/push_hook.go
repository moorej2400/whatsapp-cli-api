package daemon

import (
	"os"

	"fmt"
	"net/http"
	"whatsapp-tool/internal/config"

	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"

	"whatsapp-tool/internal/extract"
	"whatsapp-tool/internal/push"
)

// All webhook-push glue lives here. Every function is a no-op when push is disabled
// (no webhook target configured) and none can block, return an error, or crash the daemon.

func (d *Daemon) chatRef(j types.JID) (jid, name string) {
	jid = d.db.CanonicalJID(j.ToNonAD().String())
	return jid, d.db.DisplayNameForJID(jid)
}

func (d *Daemon) senderRef(j types.JID, pushName string) (jid, name string) {
	jid = d.db.CanonicalJID(j.ToNonAD().String())
	name = pushName
	if name == "" {
		name = d.db.DisplayNameForJID(jid)
	}
	return jid, name
}

// notifyMessage pushes message.received / message.sent for a stored live message.
func (d *Daemon) notifyMessage(info types.MessageInfo, p extract.ParsedMessage) {
	kind := push.EventMessageReceived
	if info.IsFromMe {
		kind = push.EventMessageSent
	}
	cj, cn := d.chatRef(info.Chat)
	if info.IsFromMe {
		d.autoPromoteOnSend(cj)
	} else {
		d.touchPriorityActivity(cj)
	}
	if !d.push.Enabled(kind) {
		return
	}
	sj, sn := d.senderRef(info.Sender, info.PushName)
	d.push.Enqueue(push.NewMessage(kind, info.ID, cj, cn, sj, sn, info.IsGroup, info.IsFromMe,
		info.Timestamp.Unix(), p.Text, p.MediaType, p.QuotedID))
}

// notifyMessageSent pushes message.sent for a message sent through the wa CLI (whatsmeow does not echo these).
func (d *Daemon) notifyMessageSent(chat types.JID, me, id string, ts int64, p extract.ParsedMessage) {
	cj, cn := d.chatRef(chat)
	d.autoPromoteOnSend(cj)
	if !d.push.Enabled(push.EventMessageSent) {
		return
	}
	d.push.Enqueue(push.NewMessage(push.EventMessageSent, id, cj, cn, me, "", chat.Server == types.GroupServer, true,
		ts, p.Text, p.MediaType, p.QuotedID))
}

// autoPromoteOnSend temporarily promotes chatJID to instant webhook delivery after a
// user send (CLI or phone). Flushes any pending batched messages for that chat when
// the chat newly becomes instant. Safe no-op when DB/push is nil or auto-TTL is off.
func (d *Daemon) autoPromoteOnSend(chatJID string) {
	if d == nil || d.db == nil || chatJID == "" {
		return
	}
	defer func() { _ = recover() }()
	res, err := d.db.AutoPromoteWebhookPriority(chatJID)
	if err != nil {
		d.log.Warnf("webhook auto-priority: %v", err)
		return
	}
	if res.FlushPending && d.push != nil {
		n := d.push.FlushChat(chatJID)
		if n > 0 {
			d.log.Infof("webhook auto-priority: flushed %d pending batched message(s) for %s", n, chatJID)
		}
	}
}

// touchPriorityActivity refreshes last_activity_at on inbound traffic for priority chats
// so idle expiry does not prune actively receiving conversations.
func (d *Daemon) touchPriorityActivity(chatJID string) {
	if d == nil || d.db == nil || chatJID == "" {
		return
	}
	defer func() { _ = recover() }()
	_ = d.db.TouchWebhookRuleActivity(chatJID)
}

// notifyMessageChange pushes message.edited / message.revoked / message.reaction.
func (d *Daemon) notifyMessageChange(info types.MessageInfo, p extract.ParsedMessage) {
	var kind string
	switch p.Action {
	case extract.ActionEdit:
		kind = push.EventMessageEdited
	case extract.ActionRevoke:
		kind = push.EventMessageRevoked
	case extract.ActionReaction:
		kind = push.EventMessageReaction
	default:
		return
	}
	if !d.push.Enabled(kind) {
		return
	}
	cj, cn := d.chatRef(info.Chat)
	sj, sn := d.senderRef(info.Sender, info.PushName)
	e := push.NewEvent(kind, fmt.Sprintf("%s:%s:%s:%d", kind, p.TargetID, info.ID, info.Timestamp.Unix()), info.Timestamp.Unix()).
		WithChat(cj, cn, info.IsGroup).WithSender(sj, sn).
		With("message_id", p.TargetID).With("from_me", info.IsFromMe)
	switch kind {
	case push.EventMessageEdited:
		e = e.With("text", p.Text)
	case push.EventMessageReaction:
		e = e.With("emoji", p.Emoji) // empty string = reaction removed
	}
	d.push.Enqueue(e)
}

// notifyConnection pushes connection.state when the daemon state changes.
func (d *Daemon) notifyConnection(prev, state, errMsg string) {
	if prev == state || !d.push.Enabled(push.EventConnectionState) {
		return
	}
	e := push.NewEvent(push.EventConnectionState, "", 0).With("state", state).With("previous_state", prev)
	if errMsg != "" {
		e = e.With("error", errMsg)
	}
	d.push.Enqueue(e)
}

func (d *Daemon) hPushTest(w http.ResponseWriter, r *http.Request) {
	if d.push == nil || d.push.Pusher() == nil {
		writeErr(w, http.StatusConflict, fmt.Errorf("webhook push is disabled (no target configured)"))
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"results": d.push.SendTest()})
}

// pushEvent maps non-message WhatsApp events to push events.
func (d *Daemon) pushEvent(raw any) {
	if d.push == nil || d.push.Pusher() == nil {
		return
	}
	defer func() { _ = recover() }()
	switch evt := raw.(type) {
	case *events.Receipt:
		var kind string
		switch evt.Type {
		case types.ReceiptTypeDelivered:
			kind = push.EventReceiptDelivery
		case types.ReceiptTypeRead, types.ReceiptTypeReadSelf:
			kind = push.EventReceiptRead
		case types.ReceiptTypePlayed, types.ReceiptTypePlayedSelf:
			kind = push.EventReceiptPlayed
		default:
			return
		}
		if !d.push.Enabled(kind) {
			return
		}
		ids := make([]string, 0, len(evt.MessageIDs))
		for _, id := range evt.MessageIDs {
			ids = append(ids, id)
		}
		cj, cn := d.chatRef(evt.Chat)
		sj, sn := d.senderRef(evt.Sender, "")
		d.push.Enqueue(push.NewEvent(kind, "", evt.Timestamp.Unix()).WithChat(cj, cn, evt.IsGroup).WithSender(sj, sn).
			With("message_ids", ids).With("from_me", evt.IsFromMe))
	case *events.ChatPresence:
		if !d.push.Enabled(push.EventPresenceTyping) {
			return
		}
		cj, cn := d.chatRef(evt.Chat)
		sj, sn := d.senderRef(evt.Sender, "")
		d.push.Enqueue(push.NewEvent(push.EventPresenceTyping, "", 0).WithChat(cj, cn, evt.IsGroup).WithSender(sj, sn).
			With("state", string(evt.State)).With("media", string(evt.Media)))
	case *events.Presence:
		if !d.push.Enabled(push.EventPresenceUpdate) {
			return
		}
		sj, sn := d.senderRef(evt.From, "")
		e := push.NewEvent(push.EventPresenceUpdate, "", 0).WithSender(sj, sn).With("online", !evt.Unavailable)
		if !evt.LastSeen.IsZero() {
			e = e.With("last_seen", evt.LastSeen.UTC().Format("2006-01-02T15:04:05Z"))
		}
		d.push.Enqueue(e)
	case *events.GroupInfo:
		d.pushGroupInfo(evt)
	case *events.JoinedGroup:
		if !d.push.Enabled(push.EventGroupJoined) {
			return
		}
		cj, cn := d.chatRef(evt.JID)
		if evt.Name != "" {
			cn = evt.Name
		}
		e := push.NewEvent(push.EventGroupJoined, "", evt.GroupCreated.Unix()).WithChat(cj, cn, true).
			With("reason", evt.Reason).With("group_type", evt.Type).With("participant_count", len(evt.Participants))
		if evt.Sender != nil {
			sj, sn := d.senderRef(*evt.Sender, "")
			e = e.WithSender(sj, sn)
		}
		d.push.Enqueue(e)
	case *events.CallOffer:
		d.pushCall(push.EventCallOffer, evt.BasicCallMeta, "", "")
	case *events.CallOfferNotice:
		d.pushCall(push.EventCallOffer, evt.BasicCallMeta, evt.Media, "")
	case *events.CallAccept:
		d.pushCall(push.EventCallAccepted, evt.BasicCallMeta, "", "")
	case *events.CallReject:
		d.pushCall(push.EventCallRejected, evt.BasicCallMeta, "", "")
	case *events.CallTerminate:
		d.pushCall(push.EventCallTerminated, evt.BasicCallMeta, "", evt.Reason)
	}
}

func (d *Daemon) pushCall(kind string, m types.BasicCallMeta, media, reason string) {
	if !d.push.Enabled(kind) {
		return
	}
	chat := m.From
	isGroup := !m.GroupJID.IsEmpty()
	if isGroup {
		chat = m.GroupJID
	}
	caller := m.CallCreator
	if caller.IsEmpty() {
		caller = m.From
	}
	cj, cn := d.chatRef(chat)
	sj, sn := d.senderRef(caller, "")
	e := push.NewEvent(kind, "", m.Timestamp.Unix()).WithChat(cj, cn, isGroup).WithSender(sj, sn).With("call_id", m.CallID)
	if media != "" {
		e = e.With("media", media)
	}
	if reason != "" {
		e = e.With("reason", reason)
	}
	d.push.Enqueue(e)
}

func (d *Daemon) pushGroupInfo(evt *events.GroupInfo) {
	cj, cn := d.chatRef(evt.JID)
	ts := evt.Timestamp.Unix()
	var sj, sn string
	if evt.Sender != nil {
		sj, sn = d.senderRef(*evt.Sender, "")
	}
	base := func(kind string) push.Event {
		e := push.NewEvent(kind, "", ts).WithChat(cj, cn, true)
		if sj != "" {
			e = e.WithSender(sj, sn)
		}
		return e
	}
	if evt.Name != nil && d.push.Enabled(push.EventGroupSubject) {
		d.push.Enqueue(base(push.EventGroupSubject).With("subject", evt.Name.Name))
	}
	parts := func(action string, js []types.JID) {
		if len(js) == 0 || !d.push.Enabled(push.EventGroupParticipants) {
			return
		}
		ids := make([]string, 0, len(js))
		for _, j := range js {
			ids = append(ids, d.db.CanonicalJID(j.ToNonAD().String()))
		}
		d.push.Enqueue(base(push.EventGroupParticipants).With("action", action).With("participants", ids))
	}
	parts("join", evt.Join)
	parts("leave", evt.Leave)
	parts("promote", evt.Promote)
	parts("demote", evt.Demote)
	if d.push.Enabled(push.EventGroupUpdated) {
		ch := map[string]any{}
		if evt.Topic != nil {
			ch["topic"] = evt.Topic.Topic
		}
		if evt.Locked != nil {
			ch["locked"] = evt.Locked.IsLocked
		}
		if evt.Announce != nil {
			ch["announce_only_admins"] = evt.Announce.IsAnnounce
		}
		if evt.Ephemeral != nil {
			ch["disappearing_timer"] = evt.Ephemeral.DisappearingTimer
		}
		if evt.Delete != nil {
			ch["deleted"] = evt.Delete.Deleted
		}
		if len(ch) > 0 {
			d.push.Enqueue(base(push.EventGroupUpdated).With("changes", ch))
		}
	}
}

// initPush loads the optional env file (keys already set in the environment win; values are never logged)
// and builds the Pusher from the environment. Returns nil when push is not configured.
func initPush(log interface {
	Infof(string, ...interface{})
	Warnf(string, ...interface{})
}) *push.Pusher {
	path := os.Getenv("GROKBOT_ENV_FILE")
	if path == "" {
		path = config.PushEnvPath
	}
	keys, err := push.LoadEnvFile(path, os.Getenv, os.Setenv)
	if err != nil {
		log.Warnf("push env file: could not read it: %v", err)
	} else if len(keys) > 0 {
		log.Infof("push env file: loaded %d setting(s) from %s", len(keys), path)
	}
	if w := push.EnvFilePermWarning(path); w != "" {
		log.Warnf("push env file: %s", w)
	}
	return push.FromEnv(os.Getenv, log)
}
