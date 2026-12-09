package daemon

import (
	"go.mau.fi/whatsmeow/types"
	"whatsapp-tool/internal/extract"
	"whatsapp-tool/internal/push"
)

// notifyPush forwards a freshly stored, live, incoming message to the optional
// webhook pusher. It is a no-op when push is disabled (d.push == nil) and for
// messages sent by this account. It never blocks or returns an error.
func (d *Daemon) notifyPush(info types.MessageInfo, p extract.ParsedMessage, chat, sender string) {
	if d.push == nil || info.IsFromMe {
		return
	}
	senderName := info.PushName
	if senderName == "" {
		senderName = d.db.DisplayNameForJID(sender)
	}
	d.push.Enqueue(push.NewEvent(
		info.ID, chat, d.db.DisplayNameForJID(chat), sender, senderName,
		info.IsGroup, info.Timestamp.Unix(), p.Text, p.MediaType, p.QuotedID,
	))
}
