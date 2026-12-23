package store

import (
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	_ "github.com/mattn/go-sqlite3"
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
	s, err := db.SetWebhookSettings(WebhookModeBatched, "1h", "", "")
	if err != nil {
		t.Fatal(err)
	}
	if s.Mode != WebhookModeBatched || s.BatchInterval != "1h" {
		t.Fatalf("set: %+v", s)
	}
	if db.BatchIntervalDuration() != time.Hour {
		t.Fatalf("interval duration: %v", db.BatchIntervalDuration())
	}
	if _, err := db.SetWebhookSettings("nope", "", "", ""); err == nil {
		t.Fatal("invalid mode must fail")
	}
	if _, err := db.SetWebhookSettings(WebhookModeBatched, "0", "", ""); err == nil {
		t.Fatal("invalid interval must fail")
	}
	s2, err := db.SetWebhookSettings(WebhookModeInstant, "", "", "")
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
	_, _ = db.SetWebhookSettings(WebhookModeBatched, "30m", "", "")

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
	if err := db.TestingForceExpireWebhookRule(grp, time.Now().Unix()-1); err != nil {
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

func TestRecordLIDMappingMigratesWebhookRules(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "lid.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	lid := "987654321000@lid"
	pn := "15551230001@s.whatsapp.net"
	otherPN := "15551230002@s.whatsapp.net"

	// Rule stored under LID before mapping is known.
	if _, err := db.SetWebhookIgnore(lid); err != nil {
		t.Fatal(err)
	}
	// Confirm lookup by PN misses until migration (CanonicalJID can't map yet).
	if d, _ := db.WebhookDeliveryForChat(pn); d != WebhookInstant {
		t.Fatalf("before mapping PN should use default, got %s", d)
	}

	if err := db.RecordLIDMapping(lid, pn); err != nil {
		t.Fatal(err)
	}
	if d, _ := db.WebhookDeliveryForChat(pn); d != WebhookDrop {
		t.Fatalf("after LID merge ignore rule must apply to PN, got %s", d)
	}
	rule, err := db.GetWebhookChatRule(pn)
	if err != nil || rule == nil || rule.Rule != WebhookRuleIgnore {
		t.Fatalf("PN rule: %+v %v", rule, err)
	}
	// LID row must be gone.
	var n int
	_ = db.sql.QueryRow(`SELECT COUNT(*) FROM webhook_chat_rules WHERE chat_jid = ?`, lid).Scan(&n)
	if n != 0 {
		t.Fatalf("lid webhook rule still present: %d", n)
	}

	// Existing PN rule must not be overwritten by a later lid merge.
	if _, err := db.SetWebhookPriority(otherPN, 0); err != nil {
		t.Fatal(err)
	}
	otherLID := "111222333000@lid"
	if _, err := db.SetWebhookIgnore(otherLID); err != nil {
		t.Fatal(err)
	}
	if err := db.RecordLIDMapping(otherLID, otherPN); err != nil {
		t.Fatal(err)
	}
	rule, err = db.GetWebhookChatRule(otherPN)
	if err != nil || rule == nil || rule.Rule != WebhookRulePriority {
		t.Fatalf("existing PN priority must win over lid ignore: %+v %v", rule, err)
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

func TestWebhookSettingsAutoPriorityAndIdleDefaults(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "w.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s, err := db.GetWebhookSettings()
	if err != nil {
		t.Fatal(err)
	}
	if s.AutoPriorityTTL != "24h" {
		t.Fatalf("auto ttl default: %q", s.AutoPriorityTTL)
	}
	if s.PriorityIdleExpiry != "7d" {
		t.Fatalf("idle default: %q", s.PriorityIdleExpiry)
	}
	if db.AutoPriorityTTLDuration() != DefaultAutoPriorityTTL {
		t.Fatalf("auto ttl dur: %v", db.AutoPriorityTTLDuration())
	}
	if db.PriorityIdleExpiryDuration() != DefaultPriorityIdleExpiry {
		t.Fatalf("idle dur: %v", db.PriorityIdleExpiryDuration())
	}

	s, err = db.SetWebhookSettings("", "", "off", "0")
	if err != nil {
		t.Fatal(err)
	}
	if s.AutoPriorityTTL != "off" || s.PriorityIdleExpiry != "off" {
		t.Fatalf("disabled: %+v", s)
	}
	if db.AutoPriorityTTLDuration() != 0 || db.PriorityIdleExpiryDuration() != 0 {
		t.Fatal("durations should be 0 when off")
	}
	s, err = db.SetWebhookSettings("", "", "7d", "48h")
	if err != nil {
		t.Fatal(err)
	}
	// 48h normalizes to compact "2d".
	if s.AutoPriorityTTL != "7d" || s.PriorityIdleExpiry != "2d" {
		t.Fatalf("set durations: %+v", s)
	}
}

func TestAutoPromoteWebhookPriority(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "auto.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	_, _ = db.SetWebhookSettings(WebhookModeBatched, "1h", "1h", "7d")

	alice := "15551230001@s.whatsapp.net"
	bob := "15551230002@s.whatsapp.net"
	carol := "15551230003@s.whatsapp.net"
	dave := "15551230004@s.whatsapp.net"

	// Fresh chat → auto promote + flush.
	res, err := db.AutoPromoteWebhookPriority(alice)
	if err != nil || !res.Promoted || !res.FlushPending || res.Rule == nil || res.Rule.Source != WebhookSourceAuto {
		t.Fatalf("promote alice: %+v %v", res, err)
	}
	if d, _ := db.WebhookDeliveryForChat(alice); d != WebhookInstant {
		t.Fatalf("alice should be instant, got %s", d)
	}

	// Refresh TTL on already-auto chat (still promoted, no flush needed).
	res2, err := db.AutoPromoteWebhookPriority(alice)
	if err != nil || !res2.Promoted || res2.FlushPending {
		t.Fatalf("refresh alice: %+v %v", res2, err)
	}

	// Ignore is never overridden.
	if _, err := db.SetWebhookIgnore(bob); err != nil {
		t.Fatal(err)
	}
	res, err = db.AutoPromoteWebhookPriority(bob)
	if err != nil || res.Promoted || res.SkippedReason != "ignore" {
		t.Fatalf("ignore skip: %+v %v", res, err)
	}

	// Permanent priority left alone.
	if _, err := db.SetWebhookPriority(carol, 0); err != nil {
		t.Fatal(err)
	}
	res, err = db.AutoPromoteWebhookPriority(carol)
	if err != nil || res.Promoted || res.SkippedReason != "permanent" {
		t.Fatalf("permanent skip: %+v %v", res, err)
	}
	rule, _ := db.GetWebhookChatRule(carol)
	if rule == nil || rule.Source != WebhookSourceManual || rule.ExpiresAt != nil {
		t.Fatalf("carol still permanent manual: %+v", rule)
	}

	// Manual temp with longer TTL is not shortened.
	if _, err := db.SetWebhookPriority(dave, 48*time.Hour); err != nil {
		t.Fatal(err)
	}
	before, _ := db.GetWebhookChatRule(dave)
	res, err = db.AutoPromoteWebhookPriority(dave)
	if err != nil || res.Promoted || res.SkippedReason != "longer_ttl" {
		t.Fatalf("longer ttl skip: %+v %v", res, err)
	}
	after, _ := db.GetWebhookChatRule(dave)
	if after == nil || after.ExpiresAt == nil || before.ExpiresAt == nil || *after.ExpiresAt != *before.ExpiresAt {
		t.Fatalf("dave expiry changed: before=%v after=%v", before, after)
	}

	// Disabled auto-priority.
	_, _ = db.SetWebhookSettings("", "", "off", "")
	res, err = db.AutoPromoteWebhookPriority("15551230099@s.whatsapp.net")
	if err != nil || !res.Disabled || res.Promoted {
		t.Fatalf("disabled: %+v %v", res, err)
	}
}

func TestCleanupExpiredAndIdle(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "clean.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	_, _ = db.SetWebhookSettings(WebhookModeBatched, "30m", "1h", "1h")

	a := "15551230001@s.whatsapp.net"
	b := "15551230002@s.whatsapp.net"
	c := "15551230003@s.whatsapp.net"

	if _, err := db.SetWebhookPriority(a, time.Minute); err != nil {
		t.Fatal(err)
	}
	res, err := db.AutoPromoteWebhookPriority(b)
	if err != nil || !res.Promoted {
		t.Fatalf("promote b: %+v %v", res, err)
	}
	// Make b idle (activity far in the past) but not expired.
	if err := db.TestingForceExpireWebhookRule(b, time.Now().Unix()+3600); err != nil {
		t.Fatal(err)
	}
	if err := db.TestingSetWebhookActivity(b, time.Now().Unix()-int64((2*time.Hour)/time.Second)); err != nil {
		t.Fatal(err)
	}

	// Permanent manual must survive idle cleanup.
	if _, err := db.SetWebhookPriority(c, 0); err != nil {
		t.Fatal(err)
	}
	if err := db.TestingSetWebhookActivity(c, time.Now().Unix()-int64((48*time.Hour)/time.Second)); err != nil {
		t.Fatal(err)
	}

	// Create expired auto rule last so lazy cleanup in earlier calls cannot remove it first.
	_, _ = db.ClearWebhookChatRule(a)
	if _, err := db.AutoPromoteWebhookPriority(a); err != nil {
		t.Fatal(err)
	}
	if err := db.TestingForceExpireWebhookRule(a, time.Now().Unix()-10); err != nil {
		t.Fatal(err)
	}

	out, err := db.CleanupWebhookRules()
	if err != nil {
		t.Fatal(err)
	}
	if out.ExpiredRemoved < 1 {
		t.Fatalf("expected expired removed, got %+v", out)
	}
	if out.IdleRemoved < 1 {
		t.Fatalf("expected idle removed, got %+v", out)
	}
	if rule, _ := db.GetWebhookChatRule(c); rule == nil || rule.ExpiresAt != nil {
		t.Fatalf("permanent rule must survive: %+v", rule)
	}
	if rule, _ := db.GetWebhookChatRule(a); rule != nil {
		t.Fatal("expired a should be gone")
	}
	if rule, _ := db.GetWebhookChatRule(b); rule != nil {
		t.Fatal("idle auto b should be gone")
	}
}

func TestWebhookSourceVisibleInList(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "src.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	_, _ = db.SetWebhookSettings("", "", "1h", "")
	alice := "15551230001@s.whatsapp.net"
	if _, err := db.AutoPromoteWebhookPriority(alice); err != nil {
		t.Fatal(err)
	}
	rules, err := db.ListWebhookChatRules()
	if err != nil || len(rules) != 1 || rules[0].Source != WebhookSourceAuto {
		t.Fatalf("list source: %+v %v", rules, err)
	}
}

func TestWebhookMigratesLegacyFourColumnTable(t *testing.T) {
	// Simulate a PR #1 database: webhook_chat_rules without source / last_activity_at.
	path := filepath.Join(t.TempDir(), "legacy.db")
	raw, err := sql.Open("sqlite3", "file:"+path+"?_busy_timeout=5000")
	if err != nil {
		t.Fatal(err)
	}
	_, err = raw.Exec(`
CREATE TABLE webhook_chat_rules (
	chat_jid   TEXT PRIMARY KEY,
	rule       TEXT NOT NULL CHECK(rule IN ('priority','ignore')),
	expires_at INTEGER,
	updated_at INTEGER NOT NULL
);
CREATE INDEX idx_webhook_rules_expires ON webhook_chat_rules(expires_at);
INSERT INTO webhook_chat_rules(chat_jid, rule, expires_at, updated_at)
VALUES('15551230001@s.whatsapp.net', 'priority', NULL, 1700000000);
`)
	if err != nil {
		t.Fatal(err)
	}
	if err := raw.Close(); err != nil {
		t.Fatal(err)
	}

	db, err := Open(path)
	if err != nil {
		t.Fatalf("Open must migrate legacy webhook_chat_rules: %v", err)
	}
	defer db.Close()

	cols, err := db.tableColumns("webhook_chat_rules")
	if err != nil {
		t.Fatal(err)
	}
	if !cols["source"] || !cols["last_activity_at"] {
		t.Fatalf("expected source + last_activity_at columns, got %v", cols)
	}
	var idx int
	err = db.sql.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name='idx_webhook_rules_activity'`).Scan(&idx)
	if err != nil || idx != 1 {
		t.Fatalf("activity index missing: %d %v", idx, err)
	}
	rule, err := db.GetWebhookChatRule("15551230001@s.whatsapp.net")
	if err != nil || rule == nil || rule.Rule != WebhookRulePriority {
		t.Fatalf("legacy row: %+v %v", rule, err)
	}
	if rule.Source != WebhookSourceManual {
		t.Fatalf("legacy source default: %q", rule.Source)
	}
	if _, err := db.SetWebhookPriority("15551230002@s.whatsapp.net", time.Minute); err != nil {
		t.Fatalf("post-migration write: %v", err)
	}
}
