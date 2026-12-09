package daemon

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"

	"whatsapp-tool/internal/push"
	"whatsapp-tool/internal/store"
)

const secret = "test-secret-not-real"

type sink struct {
	mu   sync.Mutex
	reqs [][]byte
	sigs []string
	srv  *httptest.Server
}

func newSink() *sink {
	s := &sink{}
	s.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		s.mu.Lock()
		s.reqs = append(s.reqs, b)
		s.sigs = append(s.sigs, r.Header.Get("X-Signature"))
		s.mu.Unlock()
		w.WriteHeader(200)
	}))
	return s
}
func (s *sink) n() int { s.mu.Lock(); defer s.mu.Unlock(); return len(s.reqs) }

func newDaemon(t *testing.T, p *push.Pusher) *Daemon {
	db, err := store.Open(filepath.Join(t.TempDir(), "t.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return &Daemon{db: db, log: waLog.Noop, push: p, state: "connected"}
}

func msg(id, chat, sender string, fromMe, group bool, m *waE2E.Message) *events.Message {
	c, _ := types.ParseJID(chat)
	s, _ := types.ParseJID(sender)
	return &events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: c, Sender: s, IsFromMe: fromMe, IsGroup: group},
			ID:            id, PushName: "Test Sender", Timestamp: time.Unix(1762300000, 0),
		},
		Message: m,
	}
}

func text(s string) *waE2E.Message { return &waE2E.Message{Conversation: proto.String(s)} }

const (
	alice = "15551230001@s.whatsapp.net"
	grp   = "120363000000000001@g.us"
)

func TestIncomingMessageProducesExactlyOnePost(t *testing.T) {
	s := newSink()
	defer s.srv.Close()
	p := push.New(push.Config{URL: s.srv.URL, Secret: secret})
	d := newDaemon(t, p)

	d.handleEvent(msg("M1", alice, alice, false, false, text("hello there")))
	p.Close()

	if s.n() != 1 {
		t.Fatalf("want exactly 1 POST, got %d", s.n())
	}
	var got push.Event
	if err := json.Unmarshal(s.reqs[0], &got); err != nil {
		t.Fatal(err)
	}
	if got.Event != "message.received" || got.MessageID != "M1" || got.ChatJID != alice || got.SenderJID != alice ||
		got.SenderName != "Test Sender" || got.IsGroup || got.Text != "hello there" || got.Timestamp != "2025-11-04T23:46:40Z" {
		t.Errorf("unexpected payload: %+v", got)
	}
	if s.sigs[0] != push.Sign(secret, s.reqs[0]) {
		t.Error("invalid HMAC signature")
	}
}

func TestGroupMessageAndQuotedID(t *testing.T) {
	s := newSink()
	defer s.srv.Close()
	p := push.New(push.Config{URL: s.srv.URL, Secret: secret})
	d := newDaemon(t, p)
	_ = d.db.UpsertGroup(grp, "Test Group", "", "", 0, nil)

	reply := &waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{
		Text:        proto.String("replying"),
		ContextInfo: &waE2E.ContextInfo{StanzaID: proto.String("ORIG1"), Participant: proto.String(alice)},
	}}
	d.handleEvent(msg("M2", grp, alice, false, true, reply))
	p.Close()

	if s.n() != 1 {
		t.Fatalf("want 1 POST, got %d", s.n())
	}
	var got push.Event
	_ = json.Unmarshal(s.reqs[0], &got)
	if !got.IsGroup || got.ChatName != "Test Group" || got.QuotedMessageID != "ORIG1" || got.Text != "replying" {
		t.Errorf("unexpected payload: %+v", got)
	}
}

func TestOwnMessagesAreSkipped(t *testing.T) {
	s := newSink()
	defer s.srv.Close()
	p := push.New(push.Config{URL: s.srv.URL, Secret: secret})
	d := newDaemon(t, p)

	d.handleEvent(msg("OUT1", alice, "15551230099@s.whatsapp.net", true, false, text("sent by me")))
	d.handleEvent(msg("OUT2", grp, "15551230099@s.whatsapp.net", true, true, text("me in group")))
	p.Close()
	if s.n() != 0 {
		t.Fatalf("own messages must not be pushed, got %d POSTs", s.n())
	}
}

func TestHistoryAndNonMessageEventsNotPushed(t *testing.T) {
	s := newSink()
	defer s.srv.Close()
	p := push.New(push.Config{URL: s.srv.URL, Secret: secret})
	d := newDaemon(t, p)

	d.storeMessage(msg("H1", alice, alice, false, false, text("old")), false) // history sync (live=false)
	reaction := &waE2E.Message{ReactionMessage: &waE2E.ReactionMessage{
		Key: &waCommon.MessageKey{ID: proto.String("H1")}, Text: proto.String("👍")}}
	d.handleEvent(msg("R1", alice, alice, false, false, reaction))
	p.Close()
	if s.n() != 0 {
		t.Fatalf("history/reactions must not be pushed, got %d", s.n())
	}
}

func TestNothingPushedWhenDisabled(t *testing.T) {
	s := newSink()
	defer s.srv.Close()
	env := map[string]string{} // GROKBOT_WEBHOOK_URL unset
	p := push.FromEnv(func(k string) string { return env[k] }, nil)
	d := newDaemon(t, p) // p == nil
	d.handleEvent(msg("M9", alice, alice, false, false, text("hi")))
	time.Sleep(100 * time.Millisecond)
	if s.n() != 0 || d.push != nil {
		t.Fatalf("push must be disabled, got %d POSTs", s.n())
	}
	// message is still stored normally
	recs, err := d.db.ReadMessages(alice, 10, 0)
	if err != nil || len(recs) != 1 {
		t.Fatalf("message not stored: %v %d", err, len(recs))
	}
}

func TestFailingWebhookDoesNotCrashDaemon(t *testing.T) {
	s := newSink()
	url := s.srv.URL
	s.srv.Close() // unreachable
	p := push.New(push.Config{URL: url, Secret: secret, MaxAttempts: 3, Sleep: func(time.Duration) {}})
	d := newDaemon(t, p)
	for _, id := range []string{"F1", "F2"} {
		d.handleEvent(msg(id, alice, alice, false, false, text("x"+id)))
	}
	p.Close()
	recs, _ := d.db.ReadMessages(alice, 10, 0)
	if len(recs) != 2 {
		t.Fatalf("messages must still be stored when webhook is down, got %d", len(recs))
	}
}
