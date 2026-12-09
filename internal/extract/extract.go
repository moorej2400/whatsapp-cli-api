package extract

import (
	"fmt"
	"mime"
	"path/filepath"
	"strings"

	"go.mau.fi/whatsmeow/proto/waE2E"
)

type ActionKind string

const (
	ActionNormal   ActionKind = "normal"
	ActionEdit     ActionKind = "edit"
	ActionRevoke   ActionKind = "revoke"
	ActionReaction ActionKind = "reaction"
	ActionSkip     ActionKind = "skip"
)

type ParsedMessage struct {
	Action       ActionKind
	TargetID     string // For edit, revoke, reaction
	Emoji        string // For reaction
	Text         string
	MediaType    string // "", "image", "video", "audio", "voice", "document", "sticker"
	MimeType     string
	FileName     string
	FileSize     int64
	HasMedia     bool
	QuotedID     string
	QuotedSender string
	QuotedText   string
	Inner        *waE2E.Message
}

// Unwrap peels container wrappers (DeviceSent, Ephemeral, ViewOnce, DocumentWithCaption, Edited, etc.)
// so callers get the actual inner message holding text, media, or protocol payloads.
func Unwrap(msg *waE2E.Message) *waE2E.Message {
	for msg != nil {
		switch {
		case msg.GetDeviceSentMessage().GetMessage() != nil:
			msg = msg.GetDeviceSentMessage().GetMessage()
		case msg.GetEphemeralMessage().GetMessage() != nil:
			msg = msg.GetEphemeralMessage().GetMessage()
		case msg.GetViewOnceMessage().GetMessage() != nil:
			msg = msg.GetViewOnceMessage().GetMessage()
		case msg.GetViewOnceMessageV2().GetMessage() != nil:
			msg = msg.GetViewOnceMessageV2().GetMessage()
		case msg.GetViewOnceMessageV2Extension().GetMessage() != nil:
			msg = msg.GetViewOnceMessageV2Extension().GetMessage()
		case msg.GetDocumentWithCaptionMessage().GetMessage() != nil:
			msg = msg.GetDocumentWithCaptionMessage().GetMessage()
		case msg.GetGroupMentionedMessage().GetMessage() != nil:
			msg = msg.GetGroupMentionedMessage().GetMessage()
		case msg.GetEditedMessage().GetMessage() != nil:
			msg = msg.GetEditedMessage().GetMessage()
		default:
			return msg
		}
	}
	return nil
}

// Parse extracts structured content, media metadata, quotes, edits, revokes, and reactions.
func Parse(raw *waE2E.Message) ParsedMessage {
	if raw == nil {
		return ParsedMessage{Action: ActionSkip}
	}
	msg := Unwrap(raw)
	if msg == nil {
		return ParsedMessage{Action: ActionSkip}
	}

	// Protocol messages (edits, revokes, history sync notifications, key shares, etc.)
	if pm := msg.GetProtocolMessage(); pm != nil {
		switch pm.GetType() {
		case waE2E.ProtocolMessage_MESSAGE_EDIT:
			targetID := pm.GetKey().GetID()
			edited := Parse(pm.GetEditedMessage())
			edited.Action = ActionEdit
			edited.TargetID = targetID
			return edited
		case waE2E.ProtocolMessage_REVOKE:
			return ParsedMessage{
				Action:   ActionRevoke,
				TargetID: pm.GetKey().GetID(),
			}
		default:
			return ParsedMessage{Action: ActionSkip}
		}
	}

	// Reactions
	if rm := msg.GetReactionMessage(); rm != nil {
		return ParsedMessage{
			Action:   ActionReaction,
			TargetID: rm.GetKey().GetID(),
			Emoji:    rm.GetText(),
		}
	}

	out := ParsedMessage{
		Action: ActionNormal,
		Inner:  msg,
	}

	var ctxInfo *waE2E.ContextInfo

	switch {
	case msg.Conversation != nil && msg.GetConversation() != "":
		out.Text = msg.GetConversation()

	case msg.ExtendedTextMessage != nil:
		et := msg.GetExtendedTextMessage()
		out.Text = et.GetText()
		ctxInfo = et.GetContextInfo()

	case msg.ImageMessage != nil:
		im := msg.GetImageMessage()
		out.MediaType = "image"
		out.MimeType = im.GetMimetype()
		out.FileSize = int64(im.GetFileLength())
		out.Text = im.GetCaption()
		out.HasMedia = im.GetDirectPath() != "" || im.GetURL() != ""
		ctxInfo = im.GetContextInfo()

	case msg.VideoMessage != nil:
		vm := msg.GetVideoMessage()
		out.MediaType = "video"
		out.MimeType = vm.GetMimetype()
		out.FileSize = int64(vm.GetFileLength())
		out.Text = vm.GetCaption()
		out.HasMedia = vm.GetDirectPath() != "" || vm.GetURL() != ""
		ctxInfo = vm.GetContextInfo()

	case msg.PtvMessage != nil:
		vm := msg.GetPtvMessage()
		out.MediaType = "video"
		out.MimeType = vm.GetMimetype()
		out.FileSize = int64(vm.GetFileLength())
		out.Text = vm.GetCaption()
		out.HasMedia = vm.GetDirectPath() != "" || vm.GetURL() != ""
		ctxInfo = vm.GetContextInfo()

	case msg.DocumentMessage != nil:
		dm := msg.GetDocumentMessage()
		out.MediaType = "document"
		out.MimeType = dm.GetMimetype()
		out.FileName = dm.GetFileName()
		if out.FileName == "" {
			out.FileName = dm.GetTitle()
		}
		out.FileSize = int64(dm.GetFileLength())
		out.Text = dm.GetCaption()
		out.HasMedia = dm.GetDirectPath() != "" || dm.GetURL() != ""
		ctxInfo = dm.GetContextInfo()

	case msg.AudioMessage != nil:
		am := msg.GetAudioMessage()
		if am.GetPTT() {
			out.MediaType = "voice"
		} else {
			out.MediaType = "audio"
		}
		out.MimeType = am.GetMimetype()
		out.FileSize = int64(am.GetFileLength())
		out.HasMedia = am.GetDirectPath() != "" || am.GetURL() != ""
		ctxInfo = am.GetContextInfo()

	case msg.StickerMessage != nil:
		sm := msg.GetStickerMessage()
		out.MediaType = "sticker"
		out.MimeType = sm.GetMimetype()
		out.FileSize = int64(sm.GetFileLength())
		out.HasMedia = sm.GetDirectPath() != "" || sm.GetURL() != ""
		ctxInfo = sm.GetContextInfo()

	case msg.LocationMessage != nil:
		lm := msg.GetLocationMessage()
		label := strings.TrimSpace(strings.Join(nonEmpty(lm.GetName(), lm.GetAddress()), " - "))
		if label != "" {
			out.Text = fmt.Sprintf("[location: %s (%.6f, %.6f)]", label, lm.GetDegreesLatitude(), lm.GetDegreesLongitude())
		} else {
			out.Text = fmt.Sprintf("[location: %.6f, %.6f]", lm.GetDegreesLatitude(), lm.GetDegreesLongitude())
		}
		if lm.GetComment() != "" {
			out.Text += " " + lm.GetComment()
		}
		ctxInfo = lm.GetContextInfo()

	case msg.LiveLocationMessage != nil:
		lm := msg.GetLiveLocationMessage()
		out.Text = fmt.Sprintf("[live location: %.6f, %.6f]", lm.GetDegreesLatitude(), lm.GetDegreesLongitude())
		if lm.GetCaption() != "" {
			out.Text += " " + lm.GetCaption()
		}
		ctxInfo = lm.GetContextInfo()

	case msg.ContactMessage != nil:
		cm := msg.GetContactMessage()
		out.Text = fmt.Sprintf("[contact card: %s]", cm.GetDisplayName())
		ctxInfo = cm.GetContextInfo()

	case msg.ContactsArrayMessage != nil:
		ca := msg.GetContactsArrayMessage()
		var names []string
		for _, c := range ca.GetContacts() {
			if c.GetDisplayName() != "" {
				names = append(names, c.GetDisplayName())
			}
		}
		out.Text = fmt.Sprintf("[contacts: %s]", strings.Join(names, ", "))
		ctxInfo = ca.GetContextInfo()

	case msg.PollCreationMessage != nil:
		out.Text = formatPoll(msg.GetPollCreationMessage())
		ctxInfo = msg.GetPollCreationMessage().GetContextInfo()
	case msg.PollCreationMessageV2 != nil:
		out.Text = formatPoll(msg.GetPollCreationMessageV2())
		ctxInfo = msg.GetPollCreationMessageV2().GetContextInfo()
	case msg.PollCreationMessageV3 != nil:
		out.Text = formatPoll(msg.GetPollCreationMessageV3())
		ctxInfo = msg.GetPollCreationMessageV3().GetContextInfo()

	case msg.GroupInviteMessage != nil:
		gi := msg.GetGroupInviteMessage()
		out.Text = fmt.Sprintf("[group invite: %s]", gi.GetGroupName())
		if gi.GetCaption() != "" {
			out.Text += " " + gi.GetCaption()
		}
		ctxInfo = gi.GetContextInfo()

	case msg.PinInChatMessage != nil || msg.KeepInChatMessage != nil || msg.PollUpdateMessage != nil:
		return ParsedMessage{Action: ActionSkip}

	default:
		// Pure SenderKeyDistributionMessage or internal message with no user-visible body
		if msg.GetConversation() == "" {
			return ParsedMessage{Action: ActionSkip}
		}
		out.Text = msg.GetConversation()
	}

	if ctxInfo != nil && ctxInfo.GetStanzaID() != "" {
		out.QuotedID = ctxInfo.GetStanzaID()
		out.QuotedSender = ctxInfo.GetParticipant()
		if qm := ctxInfo.GetQuotedMessage(); qm != nil {
			qp := Parse(qm)
			out.QuotedText = Summarize(qp.Text, qp.MediaType, qp.FileName)
		}
	}

	return out
}

func formatPoll(pm *waE2E.PollCreationMessage) string {
	var opts []string
	for _, o := range pm.GetOptions() {
		if o.GetOptionName() != "" {
			opts = append(opts, o.GetOptionName())
		}
	}
	if len(opts) > 0 {
		return fmt.Sprintf("[poll: %s | options: %s]", pm.GetName(), strings.Join(opts, ", "))
	}
	return fmt.Sprintf("[poll: %s]", pm.GetName())
}

// Summarize produces a short one-line preview for chat lists and quoted replies.
func Summarize(text, mediaType, fileName string) string {
	t := strings.TrimSpace(strings.ReplaceAll(strings.ReplaceAll(text, "\r\n", " "), "\n", " "))
	if mediaType != "" {
		tag := "[" + mediaType
		if fileName != "" {
			tag += ": " + fileName
		}
		tag += "]"
		if t != "" {
			return tag + " " + t
		}
		return tag
	}
	return t
}

// SafeMediaFilename builds a clean filename for /home/YOUR_USER/tools/whatsapp/media/.
func SafeMediaFilename(msgID, mediaType, mimeType, origName string) string {
	cleanID := sanitizeToken(msgID)
	if cleanID == "" {
		cleanID = "media"
	}
	if origName != "" {
		base := filepath.Base(origName)
		ext := filepath.Ext(base)
		stem := strings.TrimSuffix(base, ext)
		stem = sanitizeToken(stem)
		if stem != "" {
			if ext == "" {
				ext = extFromMimeOrType(mediaType, mimeType)
			}
			return fmt.Sprintf("%s-%s%s", cleanID, stem, sanitizeExt(ext))
		}
	}
	ext := extFromMimeOrType(mediaType, mimeType)
	return fmt.Sprintf("%s-%s%s", cleanID, sanitizeToken(mediaType), ext)
}

func extFromMimeOrType(mediaType, mimeType string) string {
	mt := strings.ToLower(strings.TrimSpace(strings.Split(mimeType, ";")[0]))
	switch mt {
	case "image/jpeg", "image/jpg":
		return ".jpg"
	case "image/png":
		return ".png"
	case "image/webp":
		return ".webp"
	case "image/gif":
		return ".gif"
	case "application/pdf":
		return ".pdf"
	case "video/mp4":
		return ".mp4"
	case "video/3gpp":
		return ".3gp"
	case "audio/ogg":
		return ".ogg"
	case "audio/mpeg", "audio/mp3":
		return ".mp3"
	case "audio/mp4", "audio/aac", "audio/x-m4a":
		return ".m4a"
	case "text/plain":
		return ".txt"
	case "text/csv":
		return ".csv"
	case "application/vnd.openxmlformats-officedocument.wordprocessingml.document":
		return ".docx"
	case "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet":
		return ".xlsx"
	case "application/vnd.openxmlformats-officedocument.presentationml.presentation":
		return ".pptx"
	}
	if mt != "" {
		if exts, err := mime.ExtensionsByType(mt); err == nil && len(exts) > 0 {
			return exts[0]
		}
	}
	switch mediaType {
	case "image":
		return ".jpg"
	case "sticker":
		return ".webp"
	case "video":
		return ".mp4"
	case "voice", "audio":
		return ".ogg"
	default:
		return ".bin"
	}
}

func sanitizeToken(s string) string {
	var b strings.Builder
	for _, r := range s {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_':
			b.WriteRune(r)
		case r == ' ' || r == '.':
			b.WriteByte('_')
		}
		if b.Len() >= 64 {
			break
		}
	}
	return strings.Trim(b.String(), "_-")
}

func sanitizeExt(ext string) string {
	if ext == "" {
		return ""
	}
	var b strings.Builder
	b.WriteByte('.')
	for _, r := range strings.TrimPrefix(ext, ".") {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
		}
		if b.Len() >= 10 {
			break
		}
	}
	if b.Len() == 1 {
		return ".bin"
	}
	return strings.ToLower(b.String())
}

func nonEmpty(vals ...string) []string {
	var res []string
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			res = append(res, strings.TrimSpace(v))
		}
	}
	return res
}
