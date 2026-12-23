package daemon

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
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
	hdrs []http.Header
	srv  *httptest.Server
}

func newSink() *sink {
	s := &sink{}
	s.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		s.mu.Lock()
		s.reqs = append(s.reqs, b)
		s.hdrs = append(s.hdrs, r.Header.Clone())
		s.mu.Unlock()
		w.WriteHeader(200)
	}))
	return s
}

func (s *sink) n() int { s.mu.Lock(); defer s.mu.Unlock(); return len(s.reqs) }

// events returns the decoded payloads and verifies every signature header on the way.
func (s *sink) events(t *testing.T) []map[string]any {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []map[string]any
	for i, b := range s.reqs {
		if s.hdrs[i].Get("X-Hub-Signature-256") != push.Sign(secret, b) || s.hdrs[i].Get("X-Signature") != push.Sign(secret, b) {
			t.Errorf("invalid signature header on request %d", i)
		}
		var m map[string]any
		_ = json.Unmarshal(b, &m)
		out = append(out, m)
	}
	return out
}

func types_(evs []map[string]any) []string {
	var out []string
	for _, e := range evs {
		out = append(out, e["event"].(string))
	}
	sort.Strings(out)
	return out
}

func newDaemon(t *testing.T, p *push.Pusher) *Daemon {
	db, err := store.Open(filepath.Join(t.TempDir(), "t.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return &Daemon{db: db, log: waLog.Noop, push: push.NewRouter(p, store.WebhookRouteStore{DB: db}, waLog.Noop), state: "connected"}
}

func jid(s string) types.JID { j, _ := types.ParseJID(s); return j }

func msg(id, chat, sender string, fromMe, group bool, m *waE2E.Message) *events.Message {
	return &events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: jid(chat), Sender: jid(sender), IsFromMe: fromMe, IsGroup: group},
			ID:            id, PushName: "Test Sender", Timestamp: time.Unix(1762300000, 0),
		},
		Message: m,
	}
}

func text(s string) *waE2E.Message { return &waE2E.Message{Conversation: proto.String(s)} }

const (
	alice = "15551230001@s.whatsapp.net"
	bob   = "15551230002@s.whatsapp.net"
	grp   = "120363000000000001@g.us"
)

func newPusher(url string, evs ...string) *push.Pusher {
	return push.New(push.Config{URL: url, Secret: secret, Events: evs, CoalesceWindow: 20 * time.Millisecond})
}

func TestIncomingMessageProducesExactlyOnePost(t *testing.T) {
	s := newSink()
	defer s.srv.Close()
	p := newPusher(s.srv.URL) // default events
	d := newDaemon(t, p)
	d.handleEvent(msg("M1", alice, alice, false, false, text("hello there")))
	p.Close()
	if s.n() != 1 {
		t.Fatalf("want exactly 1 POST, got %d", s.n())
	}
	var got push.Event
	b, _ := json.Marshal(s.events(t)[0])
	_ = json.Unmarshal(b, &got)
	ev := s.events(t)[0]
	if ev["event"] != "message.received" || ev["message_id"] != "M1" || ev["chat_jid"] != alice || ev["sender_jid"] != alice ||
		ev["sender_name"] != "Test Sender" || ev["is_group"] != false || ev["text"] != "hello there" ||
		ev["timestamp"] != "2025-11-04T23:46:40Z" || ev["from_me"] != false {
		t.Errorf("unexpected payload: %v", ev)
	}
}

func TestGroupMessageAndQuotedID(t *testing.T) {
	s := newSink()
	defer s.srv.Close()
	p := newPusher(s.srv.URL)
	d := newDaemon(t, p)
	_ = d.db.UpsertGroup(grp, "Test Group", "", "", 0, nil)
	reply := &waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{
		Text:        proto.String("replying"),
		ContextInfo: &waE2E.ContextInfo{StanzaID: proto.String("ORIG1"), Participant: proto.String(alice)},
	}}
	d.handleEvent(msg("M2", grp, alice, false, true, reply))
	p.Close()
	evs := s.events(t)
	if len(evs) != 1 || evs[0]["is_group"] != true || evs[0]["chat_name"] != "Test Group" || evs[0]["quoted_message_id"] != "ORIG1" {
		t.Errorf("unexpected: %v", evs)
	}
}

func TestOwnMessagesSkippedUnlessSentEnabled(t *testing.T) {
	s := newSink()
	defer s.srv.Close()
	p := newPusher(s.srv.URL) // default: message.received only
	d := newDaemon(t, p)
	d.handleEvent(msg("OUT1", alice, "15551230099@s.whatsapp.net", true, false, text("sent by me")))
	d.handleEvent(msg("OUT2", grp, "15551230099@s.whatsapp.net", true, true, text("me in group")))
	p.Close()
	if s.n() != 0 {
		t.Fatalf("own messages must not be pushed by default, got %d", s.n())
	}

	s2 := newSink()
	defer s2.srv.Close()
	p2 := newPusher(s2.srv.URL, "message.sent")
	d2 := newDaemon(t, p2)
	d2.handleEvent(msg("OUT3", alice, "15551230099@s.whatsapp.net", true, false, text("sent by me")))
	d2.handleEvent(msg("IN1", alice, alice, false, false, text("incoming"))) // not enabled
	p2.Close()
	evs := s2.events(t)
	if len(evs) != 1 || evs[0]["event"] != "message.sent" || evs[0]["from_me"] != true || evs[0]["message_id"] != "OUT3" {
		t.Errorf("message.sent: %v", evs)
	}
}

func TestCLISendEmitsMessageSentOnceEvenIfEchoed(t *testing.T) {
	s := newSink()
	defer s.srv.Close()
	p := newPusher(s.srv.URL, "message.sent")
	d := newDaemon(t, p)
	d.recordSent(jid(alice), "CLI1", time.Unix(1762300000, 0), text("from the cli"))
	d.handleEvent(msg("CLI1", alice, "15551230099@s.whatsapp.net", true, false, text("from the cli"))) // echo
	p.Close()
	if s.n() != 1 || s.events(t)[0]["text"] != "from the cli" {
		t.Fatalf("want 1 deduped message.sent, got %d", s.n())
	}
}

func TestHistorySyncNeverPushed(t *testing.T) {
	s := newSink()
	defer s.srv.Close()
	p := newPusher(s.srv.URL, "*")
	d := newDaemon(t, p)
	d.storeMessage(msg("H1", alice, alice, false, false, text("old")), false)
	p.Close()
	if s.n() != 0 {
		t.Fatalf("history must not be pushed, got %d", s.n())
	}
}

// allEvents feeds one of every supported WhatsApp event into the daemon.
func allEvents(d *Daemon) map[string]func() {
	edit := &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{Type: waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(),
		Key: &waCommon.MessageKey{ID: proto.String("M1")}, EditedMessage: &waE2E.Message{Conversation: proto.String("edited text")}}}
	revoke := &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{Type: waE2E.ProtocolMessage_REVOKE.Enum(),
		Key: &waCommon.MessageKey{ID: proto.String("M1")}}}
	react := &waE2E.Message{ReactionMessage: &waE2E.ReactionMessage{Key: &waCommon.MessageKey{ID: proto.String("M1")}, Text: proto.String("👍")}}
	src := types.MessageSource{Chat: jid(alice), Sender: jid(alice)}
	meta := types.BasicCallMeta{From: jid(alice), CallCreator: jid(alice), CallID: "CALL1", Timestamp: time.Unix(1762300000, 0)}
	topic := &types.GroupTopic{Topic: "new topic"}
	return map[string]func(){
		"message.received": func() { d.handleEvent(msg("M1", alice, alice, false, false, text("hi"))) },
		"message.sent":     func() { d.handleEvent(msg("M9", alice, "15551230099@s.whatsapp.net", true, false, text("mine"))) },
		"message.edited":   func() { d.handleEvent(msg("E1", alice, alice, false, false, edit)) },
		"message.revoked":  func() { d.handleEvent(msg("R1", alice, alice, false, false, revoke)) },
		"message.reaction": func() { d.handleEvent(msg("X1", alice, alice, false, false, react)) },
		"receipt.delivered": func() {
			d.handleEvent(&events.Receipt{MessageSource: src, MessageIDs: []string{"M1"}, Type: types.ReceiptTypeDelivered, Timestamp: time.Unix(1762300001, 0)})
		},
		"receipt.read": func() {
			d.handleEvent(&events.Receipt{MessageSource: src, MessageIDs: []string{"M1"}, Type: types.ReceiptTypeRead, Timestamp: time.Unix(1762300002, 0)})
		},
		"receipt.played": func() {
			d.handleEvent(&events.Receipt{MessageSource: src, MessageIDs: []string{"M1"}, Type: types.ReceiptTypePlayed, Timestamp: time.Unix(1762300003, 0)})
		},
		"presence.typing": func() {
			d.handleEvent(&events.ChatPresence{MessageSource: src, State: types.ChatPresenceComposing})
		},
		"presence.update": func() { d.handleEvent(&events.Presence{From: jid(alice), Unavailable: false}) },
		"group.subject": func() {
			s := jid(bob)
			d.handleEvent(&events.GroupInfo{JID: jid(grp), Sender: &s, Timestamp: time.Unix(1762300000, 0), Name: &types.GroupName{Name: "New Name"}})
		},
		"group.participants": func() {
			d.handleEvent(&events.GroupInfo{JID: jid(grp), Timestamp: time.Unix(1762300000, 0), Join: []types.JID{jid(bob)}, Leave: []types.JID{jid(alice)}})
		},
		"group.updated": func() {
			d.handleEvent(&events.GroupInfo{JID: jid(grp), Timestamp: time.Unix(1762300000, 0), Topic: topic, Locked: &types.GroupLocked{IsLocked: true}})
		},
		"group.joined": func() {
			d.handleEvent(&events.JoinedGroup{Reason: "invite", GroupInfo: types.GroupInfo{JID: jid(grp), GroupName: types.GroupName{Name: "G"}}})
		},
		"call.offer":      func() { d.handleEvent(&events.CallOffer{BasicCallMeta: meta}) },
		"call.accepted":   func() { d.handleEvent(&events.CallAccept{BasicCallMeta: meta}) },
		"call.rejected":   func() { d.handleEvent(&events.CallReject{BasicCallMeta: meta}) },
		"call.terminated": func() { d.handleEvent(&events.CallTerminate{BasicCallMeta: meta, Reason: "timeout"}) },
		"connection.state": func() {
			d.setState("disconnected", "")
		},
	}
}

// Each event type is pushed when enabled (and only that type), and not pushed when disabled.
func TestEveryEventTypeEnabledAndDisabled(t *testing.T) {
	d0 := newDaemon(t, nil)
	for name := range allEvents(d0) {
		name := name
		t.Run(name, func(t *testing.T) {
			// enabled
			s := newSink()
			defer s.srv.Close()
			p := newPusher(s.srv.URL, name)
			d := newDaemon(t, p)
			allEvents(d)[name]()
			p.Close()
			evs := s.events(t) // also verifies X-Hub-Signature-256 / X-Signature
			if len(evs) == 0 {
				t.Fatalf("%s enabled but nothing pushed", name)
			}
			for _, e := range evs {
				if e["event"] != name {
					t.Errorf("got %v while only %s enabled", e["event"], name)
				}
				if e["event_id"] == "" || e["timestamp"] == "" {
					t.Errorf("missing envelope fields: %v", e)
				}
			}
			if name == "group.participants" && len(evs) != 2 {
				t.Errorf("join + leave should be 2 events, got %d", len(evs))
			}

			// disabled: enable a different event, fire this one
			other := "call.offer"
			if name == other {
				other = "message.received"
			}
			s2 := newSink()
			defer s2.srv.Close()
			p2 := newPusher(s2.srv.URL, other)
			d2 := newDaemon(t, p2)
			allEvents(d2)[name]()
			p2.Close()
			if s2.n() != 0 {
				t.Errorf("%s disabled but %d POSTs arrived: %v", name, s2.n(), types_(s2.events(t)))
			}
		})
	}
}

func TestStarEnablesAllAndTypeSpecificFields(t *testing.T) {
	s := newSink()
	defer s.srv.Close()
	p := newPusher(s.srv.URL, "*")
	d := newDaemon(t, p)
	_ = d.db.UpsertGroup(grp, "Test Group", "", "", 0, nil)
	fire := allEvents(d)
	for _, f := range fire {
		f()
	}
	p.Close()
	evs := s.events(t)
	seen := map[string]map[string]any{}
	for _, e := range evs {
		seen[e["event"].(string)] = e
	}
	// Own-sent messages and reactions are suppressed under "*" (noise defaults).
	// Stickers are also suppressed; remaining event types must still fire.
	noisy := map[string]bool{"message.sent": true, "message.reaction": true}
	for name := range fire {
		if noisy[name] {
			if seen[name] != nil {
				t.Errorf("* must not push noisy event %s by default", name)
			}
			continue
		}
		if seen[name] == nil {
			t.Errorf("* did not push %s", name)
		}
	}
	chk := func(ev, key string, want any) {
		t.Helper()
		if e := seen[ev]; e != nil && e[key] != want {
			t.Errorf("%s.%s = %v, want %v", ev, key, e[key], want)
		}
	}
	chk("message.edited", "text", "edited text")
	chk("message.edited", "message_id", "M1")
	chk("message.revoked", "message_id", "M1")
	chk("presence.typing", "state", "composing")
	chk("presence.update", "online", true)
	chk("group.subject", "subject", "New Name")
	chk("call.terminated", "reason", "timeout")
	chk("call.offer", "call_id", "CALL1")
	chk("connection.state", "state", "disconnected")
	chk("connection.state", "previous_state", "connected")
	if ids, _ := seen["receipt.read"]["message_ids"].([]any); len(ids) != 1 || ids[0] != "M1" {
		t.Errorf("receipt ids: %v", seen["receipt.read"])
	}

	// Explicit opt-in still delivers reactions (and their type-specific fields).
	s2 := newSink()
	defer s2.srv.Close()
	p2 := newPusher(s2.srv.URL, "message.reaction")
	d2 := newDaemon(t, p2)
	allEvents(d2)["message.reaction"]()
	p2.Close()
	if evs := s2.events(t); len(evs) != 1 || evs[0]["emoji"] != "👍" {
		t.Errorf("explicit message.reaction opt-in: %v", evs)
	}
}

func TestUnchangedConnectionStateNotPushed(t *testing.T) {
	s := newSink()
	defer s.srv.Close()
	p := newPusher(s.srv.URL, "connection.state")
	d := newDaemon(t, p)
	d.setState("connected", "") // same as current
	d.setState("disconnected", "boom")
	p.Close()
	evs := s.events(t)
	if len(evs) != 1 || evs[0]["error"] != "boom" {
		t.Fatalf("want exactly the one real change: %v", evs)
	}
}

func TestChatFiltersApplyToDaemonEvents(t *testing.T) {
	s := newSink()
	defer s.srv.Close()
	p := push.New(push.Config{URL: s.srv.URL, Secret: secret, Events: []string{"message.*"},
		Chats: []string{"15551230001"}, ExcludeSenders: []string{"15551230003"}})
	d := newDaemon(t, p)
	d.handleEvent(msg("A", alice, alice, false, false, text("in allowed chat")))
	d.handleEvent(msg("B", bob, bob, false, false, text("other chat")))
	d.handleEvent(msg("C", alice, "15551230003@s.whatsapp.net", false, false, text("excluded sender")))
	p.Close()
	evs := s.events(t)
	if len(evs) != 1 || evs[0]["message_id"] != "A" {
		t.Fatalf("filters: %v", evs)
	}
}

func TestNothingPushedWhenDisabled(t *testing.T) {
	s := newSink()
	defer s.srv.Close()
	p := push.FromEnv(func(string) string { return "" }, nil) // nothing configured => nil
	d := newDaemon(t, p)
	for _, f := range allEvents(d) {
		f()
	}
	time.Sleep(100 * time.Millisecond)
	if s.n() != 0 || d.push.Pusher() != nil {
		t.Fatalf("push must be disabled, got %d POSTs", s.n())
	}
	recs, err := d.db.ReadMessages(alice, 10, 0)
	if err != nil || len(recs) == 0 {
		t.Fatalf("messages must still be stored: %v %d", err, len(recs))
	}
}

func TestFailingWebhookDoesNotCrashDaemon(t *testing.T) {
	s := newSink()
	url := s.srv.URL
	s.srv.Close()
	p := push.New(push.Config{URL: url, Secret: secret, Events: []string{"*"}, MaxAttempts: 3, Sleep: func(time.Duration) {}})
	d := newDaemon(t, p)
	for _, f := range allEvents(d) {
		f()
	}
	p.Close()
	recs, _ := d.db.ReadMessages(alice, 10, 0)
	if len(recs) == 0 {
		t.Fatal("messages must still be stored when the webhook is down")
	}
}

func TestPushTestEndpointReportsStatus(t *testing.T) {
	s := newSink()
	defer s.srv.Close()
	p := newPusher(s.srv.URL, "message.received")
	d := newDaemon(t, p)
	rr := httptest.NewRecorder()
	d.hPushTest(rr, httptest.NewRequest("POST", "/push-test", nil))
	p.Close()
	var out struct{ Results []push.TestResult }
	_ = json.Unmarshal(rr.Body.Bytes(), &out)
	if rr.Code != 200 || len(out.Results) != 1 || out.Results[0].Status != 200 || !out.Results[0].OK {
		t.Fatalf("push-test: %d %s", rr.Code, rr.Body.String())
	}
	if evs := s.events(t); len(evs) != 1 || evs[0]["event"] != "push.test" {
		t.Errorf("synthetic event: %v", evs)
	}
	// disabled daemon
	d2 := newDaemon(t, nil)
	rr2 := httptest.NewRecorder()
	d2.hPushTest(rr2, httptest.NewRequest("POST", "/push-test", nil))
	if rr2.Code == 200 {
		t.Error("push-test must fail when push is disabled")
	}
}

func TestInitPushLoadsEnvFileAndEnablesPush(t *testing.T) {
	s := newSink()
	defer s.srv.Close()
	dir := t.TempDir()
	f := filepath.Join(dir, "push.env")
	_ = os.WriteFile(f, []byte("GROKBOT_WEBHOOK_URL="+s.srv.URL+"\nGROKBOT_WEBHOOK_SECRET="+secret+"\nGROKBOT_PUSH_EVENTS=*\n"), 0o600)
	t.Setenv("GROKBOT_ENV_FILE", f)
	for _, k := range []string{"GROKBOT_WEBHOOK_URL", "GROKBOT_WEBHOOK_SECRET", "GROKBOT_PUSH_EVENTS"} {
		t.Setenv(k, "")
		os.Unsetenv(k)
	}
	p := initPush(waLog.Noop)
	if p == nil || !p.Enabled("call.offer") {
		t.Fatal("env file must enable push with all events")
	}
	d := newDaemon(t, p)
	d.handleEvent(msg("M1", alice, alice, false, false, text("hi")))
	p.Close()
	if s.n() != 1 {
		t.Fatalf("want 1 POST, got %d", s.n())
	}
}

func TestInitPushDisabledWithoutEnvFile(t *testing.T) {
	t.Setenv("GROKBOT_ENV_FILE", filepath.Join(t.TempDir(), "missing.env"))
	os.Unsetenv("GROKBOT_WEBHOOK_URL")
	os.Unsetenv("GROKBOT_WEBHOOK_SECRET")
	if p := initPush(waLog.Noop); p != nil {
		t.Fatal("push must be disabled without config")
	}
}

func TestStickersSuppressedByDefault(t *testing.T) {
	s := newSink()
	defer s.srv.Close()
	p := newPusher(s.srv.URL, "*")
	d := newDaemon(t, p)
	sticker := &waE2E.Message{StickerMessage: &waE2E.StickerMessage{Mimetype: proto.String("image/webp")}}
	d.handleEvent(msg("ST1", alice, alice, false, false, sticker))
	d.handleEvent(msg("TX1", alice, alice, false, false, text("not a sticker")))
	p.Close()
	evs := s.events(t)
	if len(evs) != 1 || evs[0]["message_id"] != "TX1" {
		t.Fatalf("stickers must be suppressed by default: %v", evs)
	}
}

func TestWebhookRoutingPriorityIgnoreBatch(t *testing.T) {
	s := newSink()
	defer s.srv.Close()
	p := newPusher(s.srv.URL)
	d := newDaemon(t, p)
	_, err := d.db.SetWebhookSettings(store.WebhookModeBatched, "1h", "", "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.db.SetWebhookPriority(alice, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := d.db.SetWebhookIgnore(bob); err != nil {
		t.Fatal(err)
	}
	other := "15551230099@s.whatsapp.net"

	d.handleEvent(msg("P1", alice, alice, false, false, text("priority")))
	d.handleEvent(msg("I1", bob, bob, false, false, text("ignored")))
	d.handleEvent(msg("B1", other, other, false, false, text("batched")))
	time.Sleep(30 * time.Millisecond)
	if s.n() != 1 || s.events(t)[0]["message_id"] != "P1" {
		t.Fatalf("only priority should be instant: %v", s.events(t))
	}
	d.push.FlushNow()
	p.Close()
	evs := s.events(t)
	if len(evs) != 2 || evs[1]["event"] != "message.batch" {
		t.Fatalf("batched flush: %v", evs)
	}
	msgs, _ := evs[1]["messages"].([]any)
	if len(msgs) != 1 {
		t.Fatalf("batch should contain only the non-priority chat: %v", msgs)
	}
}
