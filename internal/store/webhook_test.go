package store

import (
	"path/filepath"
	"testing"
	"time"
)

func TestWebhookSettingsDefaultInstant(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "w.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s, err := db.GetWebhookSettings()
	if err != nil {
		t.Fatal(err)
	}
	if s.Mode != WebhookModeInstant || s.BatchInterval == "" {
		t.Fatalf("defaults: %+v", s)
	}
	d, err := db.WebhookDeliveryForChat("15551230001@s.whatsapp.net")
	if err != nil || d != WebhookInstant {
		t.Fatalf("default delivery: %v %v", d, err)
	}
}

func TestWebhookSettingsSetBatchedAndValidate(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "w.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s, err := db.SetWebhookSettings(WebhookModeBatched, "1h")
	if err != nil {
		t.Fatal(err)
	}
	if s.Mode != WebhookModeBatched || s.BatchInterval != "1h" {
		t.Fatalf("set: %+v", s)
	}
	if db.BatchIntervalDuration() != time.Hour {
		t.Fatalf("interval duration: %v", db.BatchIntervalDuration())
	}
	if _, err := db.SetWebhookSettings("nope", ""); err == nil {
		t.Fatal("invalid mode must fail")
	}
	if _, err := db.SetWebhookSettings(WebhookModeBatched, "0"); err == nil {
		t.Fatal("invalid interval must fail")
	}
	s2, err := db.SetWebhookSettings(WebhookModeInstant, "")
	if err != nil || s2.Mode != WebhookModeInstant {
		t.Fatalf("back to instant: %+v %v", s2, err)
	}
}

func TestWebhookPriorityIgnoreAndClear(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "w.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	_, _ = db.SetWebhookSettings(WebhookModeBatched, "30m")

	alice := "15551230001@s.whatsapp.net"
	bob := "15551230002@s.whatsapp.net"
	grp := "120363000000000001@g.us"

	pr, err := db.SetWebhookPriority(alice, 0)
	if err != nil || pr.Rule != WebhookRulePriority || pr.ExpiresAt != nil {
		t.Fatalf("permanent priority: %+v %v", pr, err)
	}
	ig, err := db.SetWebhookIgnore(bob)
	if err != nil || ig.Rule != WebhookRuleIgnore {
		t.Fatalf("ignore: %+v %v", ig, err)
	}
	tmp, err := db.SetWebhookPriority(grp, time.Second)
	if err != nil || tmp.ExpiresAt == nil || tmp.ExpiresIn == "" {
		t.Fatalf("temp priority: %+v %v", tmp, err)
	}

	if d, _ := db.WebhookDeliveryForChat(alice); d != WebhookInstant {
		t.Errorf("priority chat: %s", d)
	}
	if d, _ := db.WebhookDeliveryForChat(bob); d != WebhookDrop {
		t.Errorf("ignored chat: %s", d)
	}
	if d, _ := db.WebhookDeliveryForChat(grp); d != WebhookInstant {
		t.Errorf("temp priority: %s", d)
	}
	if d, _ := db.WebhookDeliveryForChat("15551230099@s.whatsapp.net"); d != WebhookBatch {
		t.Errorf("default batched: %s", d)
	}

	rules, err := db.ListWebhookChatRules()
	if err != nil || len(rules) != 3 {
		t.Fatalf("list: %d %v", len(rules), err)
	}

	// Force-expire the temporary rule by rewriting expires_at into the past.
	_, err = db.sql.Exec(`UPDATE webhook_chat_rules SET expires_at = ? WHERE chat_jid = ?`, time.Now().Unix()-1, grp)
	if err != nil {
		t.Fatal(err)
	}
	if d, _ := db.WebhookDeliveryForChat(grp); d != WebhookBatch {
		t.Errorf("expired temp priority must revert to batched, got %s", d)
	}
	n, err := db.CleanupExpiredWebhookRules()
	if err != nil {
		t.Fatal(err)
	}
	if n < 0 {
		t.Fatalf("cleanup: %d", n)
	}
	rules, _ = db.ListWebhookChatRules()
	for _, r := range rules {
		if r.ChatJID == grp {
			t.Fatal("expired rule should be cleaned")
		}
	}

	cleared, err := db.ClearWebhookChatRule(alice)
	if err != nil || !cleared {
		t.Fatalf("clear: %v %v", cleared, err)
	}
	if d, _ := db.WebhookDeliveryForChat(alice); d != WebhookBatch {
		t.Errorf("cleared priority reverts to batched: %s", d)
	}
}

func TestWebhookSchemaMigratesOnOpen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "mig.db")
	db, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	var name string
	err = db.sql.QueryRow(`SELECT name FROM sqlite_master WHERE type='table' AND name='webhook_chat_rules'`).Scan(&name)
	if err != nil || name != "webhook_chat_rules" {
		t.Fatalf("webhook_chat_rules missing: %v", err)
	}
	db.Close()
	db2, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	_, err = db2.SetWebhookPriority("15551230001@s.whatsapp.net", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
}
