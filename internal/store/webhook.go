package store

import (
	"database/sql"
	"fmt"
	"strings"
	"time"

	"whatsapp-tool/internal/push"
)

// Webhook delivery modes and per-chat rule kinds (stored in SQLite).
const (
	WebhookModeInstant = "instant"
	WebhookModeBatched = "batched"

	WebhookRulePriority = "priority"
	WebhookRuleIgnore   = "ignore"

	metaWebhookMode     = "webhook.delivery_mode"
	metaWebhookInterval = "webhook.batch_interval"

	DefaultBatchInterval = 30 * time.Minute
)

// WebhookSettings is the global webhook delivery configuration.
type WebhookSettings struct {
	Mode          string `json:"mode"`           // instant | batched
	BatchInterval string `json:"batch_interval"` // e.g. "30m"; meaningful when mode=batched
}

// WebhookChatRule is a per-chat override stored in SQLite.
type WebhookChatRule struct {
	ChatJID     string `json:"chat_jid"`
	ChatName    string `json:"chat_name,omitempty"`
	Rule        string `json:"rule"`                   // priority | ignore
	ExpiresAt   *int64 `json:"expires_at,omitempty"`   // unix seconds; nil = permanent
	ExpiresIn   string `json:"expires_in,omitempty"`   // human remaining TTL when temporary
	Expired     bool   `json:"expired,omitempty"`      // true if TTL has elapsed (pending cleanup)
	UpdatedAt   int64  `json:"updated_at"`
	UpdatedTime string `json:"updated_time,omitempty"`
}

// WebhookDecision is how a chat's qualifying messages should be delivered right now.
type WebhookDecision string

const (
	WebhookDrop    WebhookDecision = "drop"    // ignored chat
	WebhookInstant WebhookDecision = "instant" // send immediately
	WebhookBatch   WebhookDecision = "batch"   // accumulate for interval flush
)

func (db *DB) migrateWebhook() error {
	_, err := db.sql.Exec(`
CREATE TABLE IF NOT EXISTS webhook_chat_rules (
	chat_jid   TEXT PRIMARY KEY,
	rule       TEXT NOT NULL CHECK(rule IN ('priority','ignore')),
	expires_at INTEGER,
	updated_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_webhook_rules_expires ON webhook_chat_rules(expires_at);
`)
	return err
}

// GetWebhookSettings returns global delivery settings. Defaults: instant mode, 30m interval
// (interval is stored so switching to batched has a sensible value out of the box).
func (db *DB) GetWebhookSettings() (WebhookSettings, error) {
	mode := strings.TrimSpace(db.GetMeta(metaWebhookMode))
	if mode == "" {
		mode = WebhookModeInstant
	}
	if mode != WebhookModeInstant && mode != WebhookModeBatched {
		mode = WebhookModeInstant
	}
	interval := strings.TrimSpace(db.GetMeta(metaWebhookInterval))
	if interval == "" {
		interval = push.FormatDuration(DefaultBatchInterval)
	}
	return WebhookSettings{Mode: mode, BatchInterval: interval}, nil
}

// SetWebhookSettings validates and persists global delivery settings.
func (db *DB) SetWebhookSettings(mode, intervalStr string) (WebhookSettings, error) {
	mode = strings.ToLower(strings.TrimSpace(mode))
	switch mode {
	case WebhookModeInstant, WebhookModeBatched:
	case "":
		cur, err := db.GetWebhookSettings()
		if err != nil {
			return WebhookSettings{}, err
		}
		mode = cur.Mode
	default:
		return WebhookSettings{}, fmt.Errorf("invalid webhook mode %q (want instant or batched)", mode)
	}

	cur, err := db.GetWebhookSettings()
	if err != nil {
		return WebhookSettings{}, err
	}
	interval := cur.BatchInterval
	if strings.TrimSpace(intervalStr) != "" {
		d, err := push.ParseDuration(intervalStr)
		if err != nil {
			return WebhookSettings{}, err
		}
		if d < time.Second {
			return WebhookSettings{}, fmt.Errorf("batch interval must be at least 1s")
		}
		interval = push.FormatDuration(d)
	} else if mode == WebhookModeBatched && interval == "" {
		interval = push.FormatDuration(DefaultBatchInterval)
	}

	if err := db.SetMeta(metaWebhookMode, mode); err != nil {
		return WebhookSettings{}, err
	}
	if err := db.SetMeta(metaWebhookInterval, interval); err != nil {
		return WebhookSettings{}, err
	}
	return WebhookSettings{Mode: mode, BatchInterval: interval}, nil
}

// BatchIntervalDuration parses the configured batch interval (default 30m).
func (db *DB) BatchIntervalDuration() time.Duration {
	s, err := db.GetWebhookSettings()
	if err != nil {
		return DefaultBatchInterval
	}
	d, err := push.ParseDuration(s.BatchInterval)
	if err != nil || d <= 0 {
		return DefaultBatchInterval
	}
	return d
}

// SetWebhookPriority marks chatJID as always-instant. ttl=0 means permanent;
// a positive ttl sets temporary priority that expires automatically.
func (db *DB) SetWebhookPriority(chatJID string, ttl time.Duration) (*WebhookChatRule, error) {
	chatJID = db.CanonicalJID(chatJID)
	if chatJID == "" {
		return nil, fmt.Errorf("chat JID cannot be empty")
	}
	if ttl < 0 {
		return nil, fmt.Errorf("TTL cannot be negative")
	}
	now := time.Now().Unix()
	var expires any
	if ttl > 0 {
		sec := int64((ttl + time.Second - 1) / time.Second) // round up; min 1s
		if sec < 1 {
			sec = 1
		}
		expires = now + sec
	}
	_, err := db.sql.Exec(`
		INSERT INTO webhook_chat_rules(chat_jid, rule, expires_at, updated_at)
		VALUES(?, ?, ?, ?)
		ON CONFLICT(chat_jid) DO UPDATE SET
			rule = excluded.rule,
			expires_at = excluded.expires_at,
			updated_at = excluded.updated_at
	`, chatJID, WebhookRulePriority, expires, now)
	if err != nil {
		return nil, err
	}
	return db.GetWebhookChatRule(chatJID)
}

// SetWebhookIgnore marks chatJID so it never triggers webhook alerts.
func (db *DB) SetWebhookIgnore(chatJID string) (*WebhookChatRule, error) {
	chatJID = db.CanonicalJID(chatJID)
	if chatJID == "" {
		return nil, fmt.Errorf("chat JID cannot be empty")
	}
	now := time.Now().Unix()
	_, err := db.sql.Exec(`
		INSERT INTO webhook_chat_rules(chat_jid, rule, expires_at, updated_at)
		VALUES(?, ?, NULL, ?)
		ON CONFLICT(chat_jid) DO UPDATE SET
			rule = excluded.rule,
			expires_at = NULL,
			updated_at = excluded.updated_at
	`, chatJID, WebhookRuleIgnore, now)
	if err != nil {
		return nil, err
	}
	return db.GetWebhookChatRule(chatJID)
}

// ClearWebhookChatRule removes any per-chat override (reverts to global default).
func (db *DB) ClearWebhookChatRule(chatJID string) (bool, error) {
	chatJID = db.CanonicalJID(chatJID)
	if chatJID == "" {
		return false, fmt.Errorf("chat JID cannot be empty")
	}
	res, err := db.sql.Exec(`DELETE FROM webhook_chat_rules WHERE chat_jid = ?`, chatJID)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

// CleanupExpiredWebhookRules deletes temporary priority rules past their TTL.
// Returns the number of rows removed.
func (db *DB) CleanupExpiredWebhookRules() (int, error) {
	now := time.Now().Unix()
	res, err := db.sql.Exec(`
		DELETE FROM webhook_chat_rules
		WHERE expires_at IS NOT NULL AND expires_at <= ?
	`, now)
	if err != nil {
		return 0, err
	}
	n, _ := res.RowsAffected()
	return int(n), nil
}

// GetWebhookChatRule returns the rule for chatJID, or nil if none / expired.
// Expired rows are deleted as a side effect (lazy cleanup).
func (db *DB) GetWebhookChatRule(chatJID string) (*WebhookChatRule, error) {
	chatJID = db.CanonicalJID(chatJID)
	if chatJID == "" {
		return nil, nil
	}
	_, _ = db.CleanupExpiredWebhookRules()
	var rule string
	var expires sql.NullInt64
	var updated int64
	err := db.sql.QueryRow(`
		SELECT rule, expires_at, updated_at FROM webhook_chat_rules WHERE chat_jid = ?
	`, chatJID).Scan(&rule, &expires, &updated)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	r := &WebhookChatRule{
		ChatJID:   chatJID,
		ChatName:  db.DisplayNameForJID(chatJID),
		Rule:      rule,
		UpdatedAt: updated,
	}
	if expires.Valid {
		v := expires.Int64
		r.ExpiresAt = &v
		remain := v - time.Now().Unix()
		if remain <= 0 {
			r.Expired = true
		} else {
			r.ExpiresIn = push.FormatDuration(time.Duration(remain) * time.Second)
		}
	}
	return r, nil
}

// ListWebhookChatRules returns active (non-expired) per-chat rules after cleanup.
func (db *DB) ListWebhookChatRules() ([]WebhookChatRule, error) {
	_, _ = db.CleanupExpiredWebhookRules()
	rows, err := db.sql.Query(`
		SELECT chat_jid, rule, expires_at, updated_at
		FROM webhook_chat_rules
		ORDER BY
			CASE rule WHEN 'priority' THEN 0 WHEN 'ignore' THEN 1 ELSE 2 END,
			updated_at DESC
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	now := time.Now().Unix()
	var out []WebhookChatRule
	for rows.Next() {
		var r WebhookChatRule
		var expires sql.NullInt64
		if err := rows.Scan(&r.ChatJID, &r.Rule, &expires, &r.UpdatedAt); err != nil {
			return nil, err
		}
		r.ChatName = db.DisplayNameForJID(r.ChatJID)
		if expires.Valid {
			v := expires.Int64
			r.ExpiresAt = &v
			remain := v - now
			if remain > 0 {
				r.ExpiresIn = push.FormatDuration(time.Duration(remain) * time.Second)
			} else {
				r.Expired = true
			}
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// WebhookDeliveryForChat returns how qualifying messages for chatJID should be delivered.
// Ignored chats drop; priority (including temporary) always instant; otherwise the global mode applies.
func (db *DB) WebhookDeliveryForChat(chatJID string) (WebhookDecision, error) {
	chatJID = db.CanonicalJID(chatJID)
	rule, err := db.GetWebhookChatRule(chatJID)
	if err != nil {
		return WebhookInstant, err
	}
	if rule != nil {
		switch rule.Rule {
		case WebhookRuleIgnore:
			return WebhookDrop, nil
		case WebhookRulePriority:
			if !rule.Expired {
				return WebhookInstant, nil
			}
		}
	}
	settings, err := db.GetWebhookSettings()
	if err != nil {
		return WebhookInstant, err
	}
	if settings.Mode == WebhookModeBatched {
		return WebhookBatch, nil
	}
	return WebhookInstant, nil
}
