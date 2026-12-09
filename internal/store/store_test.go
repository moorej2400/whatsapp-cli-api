package store

import (
	"errors"
	"path/filepath"
	"testing"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"google.golang.org/protobuf/proto"

	"whatsapp-tool/internal/extract"
)

func TestReadPaths(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "t.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	alice := "15551230001@s.whatsapp.net"
	aliceLID := "987654321@lid"
	bob := "15551230002@s.whatsapp.net"
	bob2 := "15551230003@s.whatsapp.net"
	grp := "120363000000000001@g.us"
	must := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	must(db.UpsertContact(alice, "", "Alice Smith", "Alice", "ali", "", ""))
	must(db.UpsertContact(bob, "", "Bob Jones", "Bob", "", "", ""))
	must(db.UpsertContact(bob2, "", "Bob Miller", "Bob", "", "", ""))
	must(db.UpsertGroup(grp, "Family Chat", "", alice, 3, []struct {
		UserJID string
		IsAdmin bool
	}{{alice, true}, {bob, false}}))

	// message arrives under LID before mapping known
	m1 := &waE2E.Message{Conversation: proto.String("hello from lid")}
	p := extract.Parse(m1)
	raw, _ := proto.Marshal(p.Inner)
	must(db.UpsertMessage(UpsertMessageParams{ID: "M1", ChatJID: aliceLID, SenderJID: aliceLID, Timestamp: 1762300000, Text: p.Text, RawProto: raw, IncrementUnread: true}, p.Text))
	must(db.RecordLIDMapping(aliceLID, alice))

	// reply with image in same chat (now via PN)
	img := &waE2E.Message{ImageMessage: &waE2E.ImageMessage{Caption: proto.String("look at this"), DirectPath: proto.String("/v/t62/x"), Mimetype: proto.String("image/jpeg"), FileLength: proto.Uint64(2048),
		ContextInfo: &waE2E.ContextInfo{StanzaID: proto.String("M1"), Participant: proto.String(aliceLID), QuotedMessage: &waE2E.Message{Conversation: proto.String("hello from lid")}}}}
	p2 := extract.Parse(img)
	if p2.MediaType != "image" || p2.QuotedID != "M1" || !p2.HasMedia {
		t.Fatalf("parse image: %+v", p2)
	}
	raw2, _ := proto.Marshal(p2.Inner)
	must(db.UpsertMessage(UpsertMessageParams{ID: "M2", ChatJID: alice, SenderJID: "me@s.whatsapp.net", IsFromMe: true, Timestamp: 1762300100, Text: p2.Text,
		MediaType: p2.MediaType, MimeType: p2.MimeType, MediaSize: p2.FileSize, HasMedia: true, QuotedID: p2.QuotedID, QuotedSender: p2.QuotedSender, QuotedText: p2.QuotedText, RawProto: raw2, IsRead: true}, "photo"))
	must(db.UpsertMessage(UpsertMessageParams{ID: "G1", ChatJID: grp, SenderJID: bob, Timestamp: 1762300200, Text: "dinner sunday?", IncrementUnread: true}, "dinner sunday?"))
	must(db.ApplyReaction(grp, "G1", alice, "👍", 1762300250))

	// edit via ephemeral wrapper
	ed := &waE2E.Message{EphemeralMessage: &waE2E.FutureProofMessage{Message: &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{Type: waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(), Key: nil,
		EditedMessage: &waE2E.Message{Conversation: proto.String("dinner saturday?")}}}}}
	pe := extract.Parse(ed)
	t.Logf("edit parse action=%s text=%q", pe.Action, pe.Text)
	must(db.ApplyEdit(grp, "G1", "dinner saturday?", "dinner saturday?"))

	// LID merge
	chats, err := db.ListChats(10, false)
	must(err)
	for _, c := range chats {
		t.Logf("chat %s %q unread=%d last=%q %s", c.JID, c.Name, c.UnreadCount, c.LastMsgText, c.LastMsgTime)
		if c.JID == aliceLID {
			t.Fatal("lid chat not merged")
		}
	}
	if len(chats) != 2 {
		t.Fatalf("want 2 chats got %d", len(chats))
	}
	un, _ := db.ListChats(10, true)
	t.Logf("unread chats: %d", len(un))

	msgs, err := db.ReadMessages(alice, 10, 0)
	must(err)
	if len(msgs) != 2 || msgs[0].ID != "M1" || msgs[1].QuotedID != "M1" || msgs[1].MediaType != "image" {
		t.Fatalf("read: %+v", msgs)
	}
	if msgs[0].SenderName == "" || msgs[0].SenderJID != alice {
		t.Fatalf("sender canonicalization: %+v", msgs[0])
	}
	t.Logf("msg0 sender=%q time=%s; msg1 quoted_sender=%s", msgs[0].SenderName, msgs[0].TimeLocal, msgs[1].QuotedSender)
	gm, _ := db.ReadMessages(grp, 10, 0)
	if len(gm) != 1 || gm[0].Text != "dinner saturday?" || !gm[0].IsEdited || len(gm[0].Reactions) != 1 {
		t.Fatalf("group msg: %+v", gm)
	}
	older, _ := db.ReadMessages(alice, 10, 1762300100)
	if len(older) != 1 {
		t.Fatalf("before filter: %d", len(older))
	}

	s, _ := db.SearchMessages("saturday", "", 10)
	if len(s) != 1 {
		t.Fatalf("search: %d", len(s))
	}
	s2, _ := db.SearchMessages("hello", grp, 10)
	if len(s2) != 0 {
		t.Fatal("chat-scoped search leaked")
	}

	// resolver
	if c, err := db.ResolveChat("alice", false); err != nil || c.JID != alice {
		t.Fatalf("resolve alice: %v %+v", err, c)
	}
	if c, err := db.ResolveChat("Alce Smith", false); err != nil || c.JID != alice {
		t.Fatalf("fuzzy alice: %v %+v", err, c)
	}
	if c, err := db.ResolveChat("family", false); err != nil || c.JID != grp {
		t.Fatalf("resolve group: %v %+v", err, c)
	}
	if c, err := db.ResolveChat("(555) 123-0002", false); err != nil || c.JID != bob {
		t.Fatalf("resolve phone: %v %+v", err, c)
	}
	if c, err := db.ResolveChat(aliceLID, false); err != nil || c.JID != alice {
		t.Fatalf("resolve lid: %v %+v", err, c)
	}
	_, err = db.ResolveChat("bob", false)
	var amb *AmbiguousChatError
	if !errors.As(err, &amb) || len(amb.Candidates) != 2 {
		t.Fatalf("expected ambiguity for bob, got %v", err)
	}
	t.Logf("ambiguity message:\n%s", err)
	_, err = db.ResolveChat("zzqqxx", false)
	var nf *ChatNotFoundError
	if !errors.As(err, &nf) {
		t.Fatalf("expected not found, got %v", err)
	}
	if c, err := db.ResolveChat("+1 555 999 0000", true); err != nil || c.JID != "15559990000@s.whatsapp.net" {
		t.Fatalf("new phone: %v %+v", err, c)
	}
	cs, _ := db.SearchContacts("bob", 10)
	if len(cs) != 2 {
		t.Fatalf("contacts: %d", len(cs))
	}
	sm, err := db.GetMessageByID("M2", "")
	must(err)
	var back waE2E.Message
	must(proto.Unmarshal(sm.RawProto, &back))
	if back.GetImageMessage() == nil {
		t.Fatal("raw proto lost image")
	}
	refs, _ := db.GetMessagesToMarkRead(grp)
	t.Logf("to mark read in group: %+v", refs)
	st, _ := db.Stats()
	t.Logf("stats %+v", st)
}
