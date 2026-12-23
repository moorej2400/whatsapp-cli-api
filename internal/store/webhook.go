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

	WebhookSourceManual = "manual"
	WebhookSourceAuto   = "auto"

	metaWebhookMode             = "webhook.delivery_mode"
	metaWebhookInterval         = "webhook.batch_interval"
	metaWebhookAutoPriorityTTL  = "webhook.auto_priority_ttl"
	metaWebhookPriorityIdleExp  = "webhook.priority_idle_expiry"

	DefaultBatchInterval      = 30 * time.Minute
	DefaultAutoPriorityTTL    = 24 * time.Hour
	DefaultPriorityIdleExpiry = 7 * 24 * time.Hour
)

// WebhookSettings is the global webhook delivery configuration.
type WebhookSettings struct {
	Mode               string `json:"mode"`                 // instant | batched
	BatchInterval      string `json:"batch_interval"`       // e.g. "30m"; meaningful when mode=batched
	AutoPriorityTTL    string `json:"auto_priority_ttl"`    // e.g. "24h"; "off" disables auto-promote
	PriorityIdleExpiry string `json:"priority_idle_expiry"` // e.g. "7d"; "off" disables idle prune
}

// WebhookChatRule is a per-chat override stored in SQLite.
type WebhookChatRule struct {
	ChatJID        string `json:"chat_jid"`
	ChatName       string `json:"chat_name,omitempty"`
	Rule           string `json:"rule"`                     // priority | ignore
	Source         string `json:"source,omitempty"`         // manual | auto
	ExpiresAt      *int64 `json:"expires_at,omitempty"`     // unix seconds; nil = permanent
	ExpiresIn      string `json:"expires_in,omitempty"`     // human remaining TTL when temporary
	Expired        bool   `json:"expired,omitempty"`        // true if TTL has elapsed (pending cleanup)
	LastActivityAt int64  `json:"last_activity_at,omitempty"`
	UpdatedAt      int64  `json:"updated_at"`
	UpdatedTime    string `json:"updated_time,omitempty"`
}

// WebhookDecision is how a chat's qualifying messages should be delivered right now.
type WebhookDecision string

const (
	WebhookDrop    WebhookDecision = "drop"    // ignored chat
	WebhookInstant WebhookDecision = "instant" // send immediately
	WebhookBatch   WebhookDecision = "batch"   // accumulate for interval flush
)

// AutoPromoteResult describes the outcome of AutoPromoteWebhookPriority.
type AutoPromoteResult struct {
	Promoted      bool             // true when a rule was created or TTL refreshed
	FlushPending  bool             // true when the chat newly became instant (flush batched msgs)
	Disabled      bool             // true when auto-priority TTL is off
	SkippedReason string           // ignore | permanent | longer_ttl | "" when promoted/disabled
	Rule          *WebhookChatRule // resulting rule when present
}

// CleanupResult counts rows removed by CleanupWebhookRules.
type CleanupResult struct {
	ExpiredRemoved int `json:"expired_removed"`
	IdleRemoved    int `json:"idle_removed"`
}

func (c CleanupResult) Total() int { return c.ExpiredRemoved + c.IdleRemoved }

// TestingForceExpireWebhookRule rewrites expires_at for tests only.
func (db *DB) TestingForceExpireWebhookRule(chatJID string, expiresAtUnix int64) error {
	chatJID = db.CanonicalJID(chatJID)
	_, err := db.sql.Exec(`UPDATE webhook_chat_rules SET expires_at = ? WHERE chat_jid = ?`, expiresAtUnix, chatJID)
	return err
}

// TestingSetWebhookActivity rewrites last_activity_at for tests only.
func (db *DB) TestingSetWebhookActivity(chatJID string, activityUnix int64) error {
	chatJID = db.CanonicalJID(chatJID)
	_, err := db.sql.Exec(`UPDATE webhook_chat_rules SET last_activity_at = ? WHERE chat_jid = ?`, activityUnix, chatJID)
	return err
}

func (db *DB) migrateWebhook() error {
	// Create the table (and expires index) first. Do NOT create the activity index here:
	// existing PR #1 databases already have webhook_chat_rules without last_activity_at,
	// and CREATE INDEX on a missing column would fail before ensureWebhookColumns runs.
	_, err := db.sql.Exec(`
CREATE TABLE IF NOT EXISTS webhook_chat_rules (
	chat_jid          TEXT PRIMARY KEY,
	rule              TEXT NOT NULL CHECK(rule IN ('priority','ignore')),
	expires_at        INTEGER,
	source            TEXT NOT NULL DEFAULT 'manual',
	last_activity_at  INTEGER NOT NULL DEFAULT 0,
	updated_at        INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_webhook_rules_expires ON webhook_chat_rules(expires_at);
`)
	if err != nil {
		return err
	}
	if err := db.ensureWebhookColumns(); err != nil {
		return err
	}
	_, err = db.sql.Exec(`CREATE INDEX IF NOT EXISTS idx_webhook_rules_activity ON webhook_chat_rules(last_activity_at)`)
	return err
}

// ensureWebhookColumns adds source / last_activity_at on DBs created before those columns existed.
func (db *DB) ensureWebhookColumns() error {
	cols, err := db.tableColumns("webhook_chat_rules")
	if err != nil {
		return err
	}
	if !cols["source"] {
		if _, err := db.sql.Exec(`ALTER TABLE webhook_chat_rules ADD COLUMN source TEXT NOT NULL DEFAULT 'manual'`); err != nil {
			return err
		}
	}
	if !cols["last_activity_at"] {
		if _, err := db.sql.Exec(`ALTER TABLE webhook_chat_rules ADD COLUMN last_activity_at INTEGER NOT NULL DEFAULT 0`); err != nil {
			return err
		}
		// Seed activity from updated_at so existing rules are not immediately idle-pruned.
		_, _ = db.sql.Exec(`UPDATE webhook_chat_rules SET last_activity_at = updated_at WHERE last_activity_at = 0`)
	}
	return nil
}

func (db *DB) tableColumns(table string) (map[string]bool, error) {
	rows, err := db.sql.Query(`PRAGMA table_info(` + table + `)`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]bool{}
	for rows.Next() {
		var cid int
		var name, ctype string
		var notnull, pk int
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err != nil {
			return nil, err
		}
		out[name] = true
	}
	return out, rows.Err()
}

// GetWebhookSettings returns global delivery settings.
// Defaults: instant mode, 30m batch interval, 24h auto-priority TTL, 7d idle expiry.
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
	autoTTL := strings.TrimSpace(db.GetMeta(metaWebhookAutoPriorityTTL))
	if autoTTL == "" {
		autoTTL = push.FormatOptionalDuration(DefaultAutoPriorityTTL)
	} else {
		autoTTL = normalizeOptionalDurationMeta(autoTTL, DefaultAutoPriorityTTL)
	}
	idle := strings.TrimSpace(db.GetMeta(metaWebhookPriorityIdleExp))
	if idle == "" {
		idle = push.FormatOptionalDuration(DefaultPriorityIdleExpiry)
	} else {
		idle = normalizeOptionalDurationMeta(idle, DefaultPriorityIdleExpiry)
	}
	return WebhookSettings{
		Mode:               mode,
		BatchInterval:      interval,
		AutoPriorityTTL:    autoTTL,
		PriorityIdleExpiry: idle,
	}, nil
}

func normalizeOptionalDurationMeta(raw string, fallback time.Duration) string {
	d, err := push.ParseOptionalDuration(raw)
	if err != nil {
		return push.FormatOptionalDuration(fallback)
	}
	return push.FormatOptionalDuration(d)
}

// SetWebhookSettings validates and persists global delivery settings.
// Empty fields leave the current value unchanged. Optional durations accept "off"/"0".
func (db *DB) SetWebhookSettings(mode, intervalStr, autoPriorityTTL, priorityIdleExpiry string) (WebhookSettings, error) {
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

	autoTTL := cur.AutoPriorityTTL
	if strings.TrimSpace(autoPriorityTTL) != "" {
		d, err := push.ParseOptionalDuration(autoPriorityTTL)
		if err != nil {
			return WebhookSettings{}, fmt.Errorf("auto-priority-ttl: %w", err)
		}
		autoTTL = push.FormatOptionalDuration(d)
	}

	idleExp := cur.PriorityIdleExpiry
	if strings.TrimSpace(priorityIdleExpiry) != "" {
		d, err := push.ParseOptionalDuration(priorityIdleExpiry)
		if err != nil {
			return WebhookSettings{}, fmt.Errorf("priority-idle-expiry: %w", err)
		}
		idleExp = push.FormatOptionalDuration(d)
	}

	if err := db.SetMeta(metaWebhookMode, mode); err != nil {
		return WebhookSettings{}, err
	}
	if err := db.SetMeta(metaWebhookInterval, interval); err != nil {
		return WebhookSettings{}, err
	}
	if err := db.SetMeta(metaWebhookAutoPriorityTTL, autoTTL); err != nil {
		return WebhookSettings{}, err
	}
	if err := db.SetMeta(metaWebhookPriorityIdleExp, idleExp); err != nil {
		return WebhookSettings{}, err
	}
	return WebhookSettings{
		Mode:               mode,
		BatchInterval:      interval,
		AutoPriorityTTL:    autoTTL,
		PriorityIdleExpiry: idleExp,
	}, nil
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

// AutoPriorityTTLDuration returns the configured auto-promote TTL, or 0 when disabled.
func (db *DB) AutoPriorityTTLDuration() time.Duration {
	s, err := db.GetWebhookSettings()
	if err != nil {
		return DefaultAutoPriorityTTL
	}
	d, err := push.ParseOptionalDuration(s.AutoPriorityTTL)
	if err != nil {
		return DefaultAutoPriorityTTL
	}
	return d
}

// PriorityIdleExpiryDuration returns the idle prune window, or 0 when disabled.
func (db *DB) PriorityIdleExpiryDuration() time.Duration {
	s, err := db.GetWebhookSettings()
	if err != nil {
		return DefaultPriorityIdleExpiry
	}
	d, err := push.ParseOptionalDuration(s.PriorityIdleExpiry)
	if err != nil {
		return DefaultPriorityIdleExpiry
	}
	return d
}

func expiresAtFromTTL(now int64, ttl time.Duration) any {
	if ttl <= 0 {
		return nil
	}
	sec := int64((ttl + time.Second - 1) / time.Second) // round up; min 1s
	if sec < 1 {
		sec = 1
	}
	return now + sec
}

// SetWebhookPriority marks chatJID as always-instant (manual source).
// ttl=0 means permanent; a positive ttl sets temporary priority that expires automatically.
func (db *DB) SetWebhookPriority(chatJID string, ttl time.Duration) (*WebhookChatRule, error) {
	chatJID = db.CanonicalJID(chatJID)
	if chatJID == "" {
		return nil, fmt.Errorf("chat JID cannot be empty")
	}
	if ttl < 0 {
		return nil, fmt.Errorf("TTL cannot be negative")
	}
	now := time.Now().Unix()
	expires := expiresAtFromTTL(now, ttl)
	_, err := db.sql.Exec(`
		INSERT INTO webhook_chat_rules(chat_jid, rule, expires_at, source, last_activity_at, updated_at)
		VALUES(?, ?, ?, ?, ?, ?)
		ON CONFLICT(chat_jid) DO UPDATE SET
			rule = excluded.rule,
			expires_at = excluded.expires_at,
			source = excluded.source,
			last_activity_at = excluded.last_activity_at,
			updated_at = excluded.updated_at
	`, chatJID, WebhookRulePriority, expires, WebhookSourceManual, now, now)
	if err != nil {
		return nil, err
	}
	return db.GetWebhookChatRule(chatJID)
}

// SetWebhookIgnore marks chatJID so it never triggers webhook alerts (manual source).
func (db *DB) SetWebhookIgnore(chatJID string) (*WebhookChatRule, error) {
	chatJID = db.CanonicalJID(chatJID)
	if chatJID == "" {
		return nil, fmt.Errorf("chat JID cannot be empty")
	}
	now := time.Now().Unix()
	_, err := db.sql.Exec(`
		INSERT INTO webhook_chat_rules(chat_jid, rule, expires_at, source, last_activity_at, updated_at)
		VALUES(?, ?, NULL, ?, ?, ?)
		ON CONFLICT(chat_jid) DO UPDATE SET
			rule = excluded.rule,
			expires_at = NULL,
			source = excluded.source,
			last_activity_at = excluded.last_activity_at,
			updated_at = excluded.updated_at
	`, chatJID, WebhookRuleIgnore, WebhookSourceManual, now, now)
	if err != nil {
		return nil, err
	}
	return db.GetWebhookChatRule(chatJID)
}

// AutoPromoteWebhookPriority temporarily promotes chatJID to instant delivery after a
// user send (CLI or phone IsFromMe). Behavior:
//   - Disabled when webhook.auto_priority_ttl is off/0.
//   - Never overrides an ignore rule or a permanent (manual) priority rule.
//   - Never shortens a manual temporary priority that already has a longer expiry.
//   - Creates or refreshes an auto priority rule with the configured TTL (refresh on
//     every subsequent send in an already auto-promoted chat).
// FlushPending is true when the chat was not already instant (so batched messages should flush).
func (db *DB) AutoPromoteWebhookPriority(chatJID string) (AutoPromoteResult, error) {
	chatJID = db.CanonicalJID(chatJID)
	if chatJID == "" {
		return AutoPromoteResult{}, fmt.Errorf("chat JID cannot be empty")
	}
	ttl := db.AutoPriorityTTLDuration()
	if ttl <= 0 {
		return AutoPromoteResult{Disabled: true}, nil
	}

	wasInstant := false
	if d, err := db.WebhookDeliveryForChat(chatJID); err == nil && d == WebhookInstant {
		wasInstant = true
	}

	existing, err := db.GetWebhookChatRule(chatJID)
	if err != nil {
		return AutoPromoteResult{}, err
	}
	now := time.Now().Unix()
	newExpiry := now + int64((ttl+time.Second-1)/time.Second)
	if newExpiry <= now {
		newExpiry = now + 1
	}

	if existing != nil && !existing.Expired {
		switch existing.Rule {
		case WebhookRuleIgnore:
			return AutoPromoteResult{SkippedReason: "ignore", Rule: existing}, nil
		case WebhookRulePriority:
			if existing.ExpiresAt == nil {
				// Permanent priority — leave alone, but touch activity for idle tracking.
				_, _ = db.sql.Exec(`UPDATE webhook_chat_rules SET last_activity_at = ? WHERE chat_jid = ?`, now, chatJID)
				rule, _ := db.GetWebhookChatRule(chatJID)
				return AutoPromoteResult{SkippedReason: "permanent", Rule: rule}, nil
			}
			src := existing.Source
			if src == "" {
				src = WebhookSourceManual
			}
			if src == WebhookSourceManual && *existing.ExpiresAt > newExpiry {
				// Manual temp with longer remaining TTL — do not shorten.
				_, _ = db.sql.Exec(`UPDATE webhook_chat_rules SET last_activity_at = ? WHERE chat_jid = ?`, now, chatJID)
				rule, _ := db.GetWebhookChatRule(chatJID)
				return AutoPromoteResult{SkippedReason: "longer_ttl", Rule: rule}, nil
			}
			// Refresh TTL for auto rules (or replace shorter manual temp / expired-handled).
			_, err = db.sql.Exec(`
				UPDATE webhook_chat_rules
				SET rule = ?, expires_at = ?, source = ?, last_activity_at = ?, updated_at = ?
				WHERE chat_jid = ?
			`, WebhookRulePriority, newExpiry, WebhookSourceAuto, now, now, chatJID)
			if err != nil {
				return AutoPromoteResult{}, err
			}
			rule, err := db.GetWebhookChatRule(chatJID)
			if err != nil {
				return AutoPromoteResult{}, err
			}
			return AutoPromoteResult{Promoted: true, FlushPending: !wasInstant, Rule: rule}, nil
		}
	}

	_, err = db.sql.Exec(`
		INSERT INTO webhook_chat_rules(chat_jid, rule, expires_at, source, last_activity_at, updated_at)
		VALUES(?, ?, ?, ?, ?, ?)
		ON CONFLICT(chat_jid) DO UPDATE SET
			rule = excluded.rule,
			expires_at = excluded.expires_at,
			source = excluded.source,
			last_activity_at = excluded.last_activity_at,
			updated_at = excluded.updated_at
	`, chatJID, WebhookRulePriority, newExpiry, WebhookSourceAuto, now, now)
	if err != nil {
		return AutoPromoteResult{}, err
	}
	rule, err := db.GetWebhookChatRule(chatJID)
	if err != nil {
		return AutoPromoteResult{}, err
	}
	return AutoPromoteResult{Promoted: true, FlushPending: !wasInstant, Rule: rule}, nil
}

// TouchWebhookRuleActivity updates last_activity_at for an existing priority rule
// (used when inbound traffic arrives in an already-priority chat). No-op if no rule.
func (db *DB) TouchWebhookRuleActivity(chatJID string) error {
	chatJID = db.CanonicalJID(chatJID)
	if chatJID == "" {
		return nil
	}
	now := time.Now().Unix()
	_, err := db.sql.Exec(`
		UPDATE webhook_chat_rules SET last_activity_at = ?
		WHERE chat_jid = ? AND rule = ?
	`, now, chatJID, WebhookRulePriority)
	return err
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

// CleanupIdleWebhookRules removes auto-sourced temporary priority rules whose
// last_activity_at is older than the configured idle window. Permanent rules
// and manual rules are never removed by idle expiry.
// Returns 0 when idle expiry is disabled.
func (db *DB) CleanupIdleWebhookRules() (int, error) {
	idle := db.PriorityIdleExpiryDuration()
	if idle <= 0 {
		return 0, nil
	}
	cutoff := time.Now().Unix() - int64(idle/time.Second)
	// Only auto-sourced temporary priority rules are idle-pruned by default.
	// Permanent (expires_at IS NULL) rules are never pruned by idle expiry.
	res, err := db.sql.Exec(`
		DELETE FROM webhook_chat_rules
		WHERE rule = ?
		  AND source = ?
		  AND expires_at IS NOT NULL
		  AND last_activity_at > 0
		  AND last_activity_at <= ?
	`, WebhookRulePriority, WebhookSourceAuto, cutoff)
	if err != nil {
		return 0, err
	}
	n, _ := res.RowsAffected()
	return int(n), nil
}

// CleanupWebhookRules runs expired + idle cleanup and returns counts.
func (db *DB) CleanupWebhookRules() (CleanupResult, error) {
	var out CleanupResult
	n, err := db.CleanupExpiredWebhookRules()
	if err != nil {
		return out, err
	}
	out.ExpiredRemoved = n
	n, err = db.CleanupIdleWebhookRules()
	if err != nil {
		return out, err
	}
	out.IdleRemoved = n
	return out, nil
}

// GetWebhookChatRule returns the rule for chatJID, or nil if none / expired.
// Expired rows are deleted as a side effect (lazy cleanup).
func (db *DB) GetWebhookChatRule(chatJID string) (*WebhookChatRule, error) {
	chatJID = db.CanonicalJID(chatJID)
	if chatJID == "" {
		return nil, nil
	}
	_, _ = db.CleanupExpiredWebhookRules()
	var rule, source string
	var expires sql.NullInt64
	var updated, lastAct int64
	err := db.sql.QueryRow(`
		SELECT rule, expires_at, source, last_activity_at, updated_at
		FROM webhook_chat_rules WHERE chat_jid = ?
	`, chatJID).Scan(&rule, &expires, &source, &lastAct, &updated)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if source == "" {
		source = WebhookSourceManual
	}
	r := &WebhookChatRule{
		ChatJID:        chatJID,
		ChatName:       db.DisplayNameForJID(chatJID),
		Rule:           rule,
		Source:         source,
		LastActivityAt: lastAct,
		UpdatedAt:      updated,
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
		SELECT chat_jid, rule, expires_at, source, last_activity_at, updated_at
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
		if err := rows.Scan(&r.ChatJID, &r.Rule, &expires, &r.Source, &r.LastActivityAt, &r.UpdatedAt); err != nil {
			return nil, err
		}
		if r.Source == "" {
			r.Source = WebhookSourceManual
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
