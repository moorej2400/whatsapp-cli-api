package daemon

import (
	"mime"
	"net/http"
	"path/filepath"
	"strings"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"google.golang.org/protobuf/proto"
)

// ClassifyFile picks the WhatsApp message kind and MIME type for an outgoing file.
func ClassifyFile(path string, data []byte) (kind, mimeType string) {
	ext := strings.ToLower(filepath.Ext(path))
	mimeType = mime.TypeByExtension(ext)
	if mimeType == "" {
		sniff := data
		if len(sniff) > 512 {
			sniff = sniff[:512]
		}
		mimeType = http.DetectContentType(sniff)
	}
	mimeType = strings.TrimSpace(strings.Split(mimeType, ";")[0])
	switch {
	case mimeType == "image/jpeg" || mimeType == "image/png" || mimeType == "image/webp":
		return "image", mimeType
	case mimeType == "video/mp4" || mimeType == "video/3gpp":
		return "video", mimeType
	case strings.HasPrefix(mimeType, "audio/"):
		return "audio", mimeType
	default:
		if mimeType == "" {
			mimeType = "application/octet-stream"
		}
		return "document", mimeType
	}
}

func BuildMediaMessage(kind, mimeType, fileName, caption string, up whatsmeow.UploadResponse, size uint64, ci *waE2E.ContextInfo) *waE2E.Message {
	var cap *string
	if caption != "" {
		cap = proto.String(caption)
	}
	switch kind {
	case "image":
		return &waE2E.Message{ImageMessage: &waE2E.ImageMessage{
			URL: proto.String(up.URL), DirectPath: proto.String(up.DirectPath), MediaKey: up.MediaKey,
			FileEncSHA256: up.FileEncSHA256, FileSHA256: up.FileSHA256, FileLength: proto.Uint64(size),
			Mimetype: proto.String(mimeType), Caption: cap, ContextInfo: ci,
		}}
	case "video":
		return &waE2E.Message{VideoMessage: &waE2E.VideoMessage{
			URL: proto.String(up.URL), DirectPath: proto.String(up.DirectPath), MediaKey: up.MediaKey,
			FileEncSHA256: up.FileEncSHA256, FileSHA256: up.FileSHA256, FileLength: proto.Uint64(size),
			Mimetype: proto.String(mimeType), Caption: cap, ContextInfo: ci,
		}}
	case "audio":
		return &waE2E.Message{AudioMessage: &waE2E.AudioMessage{
			URL: proto.String(up.URL), DirectPath: proto.String(up.DirectPath), MediaKey: up.MediaKey,
			FileEncSHA256: up.FileEncSHA256, FileSHA256: up.FileSHA256, FileLength: proto.Uint64(size),
			Mimetype: proto.String(mimeType), ContextInfo: ci,
		}}
	default:
		return &waE2E.Message{DocumentMessage: &waE2E.DocumentMessage{
			URL: proto.String(up.URL), DirectPath: proto.String(up.DirectPath), MediaKey: up.MediaKey,
			FileEncSHA256: up.FileEncSHA256, FileSHA256: up.FileSHA256, FileLength: proto.Uint64(size),
			Mimetype: proto.String(mimeType), FileName: proto.String(fileName), Title: proto.String(fileName),
			Caption: cap, ContextInfo: ci,
		}}
	}
}
