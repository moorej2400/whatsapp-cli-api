package store

import (
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
	"unicode"

	_ "github.com/mattn/go-sqlite3"
	"whatsapp-tool/internal/config"
)

type DB struct {
	sql *sql.DB
}

type ChatSummary struct {
	JID           string `json:"jid"`
	RawJID        string `json:"raw_jid,omitempty"`
	Kind          string `json:"kind"`
	Name          string `json:"name"`
	Phone         string `json:"phone,omitempty"`
	UnreadCount   int    `json:"unread_count"`
	LastMsgTS     int64  `json:"last_msg_ts"`
	LastMsgTime   string `json:"last_msg_time"`
	LastMsgID     string `json:"last_msg_id,omitempty"`
	LastMsgSender string `json:"last_msg_sender,omitempty"`
	LastMsgText   string `json:"last_msg_text,omitempty"`
}

type ContactRecord struct {
	JID          string `json:"jid"`
	LID          string `json:"lid_jid,omitempty"`
	Phone        string `json:"phone,omitempty"`
	DisplayName  string `json:"display_name"`
	FullName     string `json:"full_name,omitempty"`
	FirstName    string `json:"first_name,omitempty"`
	PushName     string `json:"push_name,omitempty"`
	BusinessName string `json:"business_name,omitempty"`
	Username     string `json:"username,omitempty"`
}

type ReactionItem struct {
	SenderJID  string `json:"sender_jid"`
	SenderName string `json:"sender_name,omitempty"`
	Emoji      string `json:"emoji"`
}

type MessageRecord struct {
	ID            string         `json:"id"`
	ChatJID       string         `json:"chat_jid"`
	RawChatJID    string         `json:"raw_chat_jid,omitempty"`
	ChatName      string         `json:"chat_name,omitempty"`
	SenderJID     string         `json:"sender_jid"`
	RawSenderJID  string         `json:"raw_sender_jid,omitempty"`
	SenderName    string         `json:"sender_name"`
	IsFromMe      bool           `json:"is_from_me"`
	Timestamp     int64          `json:"timestamp"`
	TimeLocal     string         `json:"time_local"`
	Text          string         `json:"text"`
	MediaType     string         `json:"media_type,omitempty"`
	MimeType      string         `json:"mime_type,omitempty"`
	MediaFilename string         `json:"media_filename,omitempty"`
	MediaSize     int64          `json:"media_size,omitempty"`
	HasMedia      bool           `json:"has_media"`
	MediaPath     string         `json:"media_path,omitempty"`
	QuotedID      string         `json:"quoted_id,omitempty"`
	QuotedSender  string         `json:"quoted_sender,omitempty"`
	QuotedText    string         `json:"quoted_text,omitempty"`
	IsEdited      bool           `json:"is_edited,omitempty"`
	IsRevoked     bool           `json:"is_revoked,omitempty"`
	Reactions     []ReactionItem `json:"reactions,omitempty"`
}

type UpsertMessageParams struct {
	ID            string
	ChatJID       string
	RawChatJID    string
	SenderJID     string
	RawSenderJID  string
	SenderName    string
	IsFromMe      bool
	Timestamp     int64
	Text          string
	MediaType     string
	MimeType      string
	MediaFilename string
	MediaSize     int64
	HasMedia      bool
	QuotedID      string
	QuotedSender  string
	QuotedText    string
	IsEdited      bool
	IsRevoked     bool
	IsRead        bool
	RawProto      []byte
	IncrementUnread bool
}

type DBStats struct {
	Chats    int `json:"chats"`
	Messages int `json:"messages"`
	Contacts int `json:"contacts"`
	Groups   int `json:"groups"`
}

type ChatCandidate struct {
	JID       string `json:"jid"`
	RawJID    string `json:"raw_jid,omitempty"`
	Kind      string `json:"kind"`
	Name      string `json:"name"`
	PushName  string `json:"push_name,omitempty"`
	Phone     string `json:"phone,omitempty"`
	LastMsgTS int64  `json:"last_msg_ts,omitempty"`
	LastTime  string `json:"last_time,omitempty"`
}

type AmbiguousChatError struct {
	Query      string
	Candidates []ChatCandidate
}

func (e *AmbiguousChatError) Error() string {
	var b strings.Builder
	fmt.Fprintf(&b, "ambiguous chat %q matches %d candidates (specify full name, phone, or JID):\n", e.Query, len(e.Candidates))
	for _, c := range e.Candidates {
		extra := c.JID
		if c.Phone != "" {
			extra = "+" + c.Phone + " (" + c.JID + ")"
		}
		last := ""
		if c.LastMsgTS > 0 {
			last = " | last active " + config.FormatTS(c.LastMsgTS)
		}
		fmt.Fprintf(&b, "  - %s [%s] %s%s\n", c.Name, c.Kind, extra, last)
	}
	return strings.TrimRight(b.String(), "\n")
}

type ChatNotFoundError struct {
	Query string
}

func (e *ChatNotFoundError) Error() string {
	return fmt.Sprintf("no chat or contact found matching %q", e.Query)
}

func Open(path string) (*DB, error) {
	dsn := fmt.Sprintf("file:%s?_busy_timeout=10000&_journal_mode=WAL&_synchronous=NORMAL&_foreign_keys=on", path)
	sqldb, err := sql.Open("sqlite3", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite %s: %w", path, err)
	}
	sqldb.SetMaxOpenConns(4)
	db := &DB{sql: sqldb}
	if err := db.migrate(); err != nil {
		_ = sqldb.Close()
		return nil, err
	}
	return db, nil
}

func (db *DB) Close() error {
	return db.sql.Close()
}

func (db *DB) migrate() error {
	schema := `
CREATE TABLE IF NOT EXISTS lid_map (
	lid_jid    TEXT PRIMARY KEY,
	pn_jid     TEXT NOT NULL,
	updated_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_lid_map_pn ON lid_map(pn_jid);

CREATE TABLE IF NOT EXISTS contacts (
	jid           TEXT PRIMARY KEY,
	lid_jid       TEXT NOT NULL DEFAULT '',
	phone         TEXT NOT NULL DEFAULT '',
	full_name     TEXT NOT NULL DEFAULT '',
	first_name    TEXT NOT NULL DEFAULT '',
	push_name     TEXT NOT NULL DEFAULT '',
	business_name TEXT NOT NULL DEFAULT '',
	username      TEXT NOT NULL DEFAULT '',
	updated_at    INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_contacts_phone ON contacts(phone);
CREATE INDEX IF NOT EXISTS idx_contacts_lid ON contacts(lid_jid);

CREATE TABLE IF NOT EXISTS groups (
	jid               TEXT PRIMARY KEY,
	name              TEXT NOT NULL DEFAULT '',
	topic             TEXT NOT NULL DEFAULT '',
	owner_jid         TEXT NOT NULL DEFAULT '',
	participant_count INTEGER NOT NULL DEFAULT 0,
	updated_at        INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS group_participants (
	group_jid TEXT NOT NULL,
	user_jid  TEXT NOT NULL,
	is_admin  INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (group_jid, user_jid)
);

CREATE TABLE IF NOT EXISTS chats (
	jid             TEXT PRIMARY KEY,
	raw_jid         TEXT NOT NULL DEFAULT '',
	kind            TEXT NOT NULL DEFAULT 'dm',
	name            TEXT NOT NULL DEFAULT '',
	unread_count    INTEGER NOT NULL DEFAULT 0,
	last_msg_ts     INTEGER NOT NULL DEFAULT 0,
	last_msg_id     TEXT NOT NULL DEFAULT '',
	last_msg_sender TEXT NOT NULL DEFAULT '',
	last_msg_text   TEXT NOT NULL DEFAULT '',
	updated_at      INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_chats_last_ts ON chats(last_msg_ts DESC);

CREATE TABLE IF NOT EXISTS messages (
	id             TEXT NOT NULL,
	chat_jid       TEXT NOT NULL,
	raw_chat_jid   TEXT NOT NULL DEFAULT '',
	sender_jid     TEXT NOT NULL DEFAULT '',
	raw_sender_jid TEXT NOT NULL DEFAULT '',
	sender_name    TEXT NOT NULL DEFAULT '',
	is_from_me     INTEGER NOT NULL DEFAULT 0,
	timestamp      INTEGER NOT NULL DEFAULT 0,
	text           TEXT NOT NULL DEFAULT '',
	media_type     TEXT NOT NULL DEFAULT '',
	mime_type      TEXT NOT NULL DEFAULT '',
	media_filename TEXT NOT NULL DEFAULT '',
	media_size     INTEGER NOT NULL DEFAULT 0,
	has_media      INTEGER NOT NULL DEFAULT 0,
	media_path     TEXT NOT NULL DEFAULT '',
	quoted_id      TEXT NOT NULL DEFAULT '',
	quoted_sender  TEXT NOT NULL DEFAULT '',
	quoted_text    TEXT NOT NULL DEFAULT '',
	is_edited      INTEGER NOT NULL DEFAULT 0,
	is_revoked     INTEGER NOT NULL DEFAULT 0,
	is_read        INTEGER NOT NULL DEFAULT 0,
	raw_proto      BLOB,
	PRIMARY KEY (chat_jid, id)
);
CREATE INDEX IF NOT EXISTS idx_messages_id ON messages(id);
CREATE INDEX IF NOT EXISTS idx_messages_chat_ts ON messages(chat_jid, timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_messages_ts ON messages(timestamp DESC);

CREATE TABLE IF NOT EXISTS reactions (
	message_id TEXT NOT NULL,
	chat_jid   TEXT NOT NULL,
	sender_jid TEXT NOT NULL,
	emoji      TEXT NOT NULL,
	timestamp  INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (message_id, sender_jid)
);

CREATE TABLE IF NOT EXISTS meta (
	key   TEXT PRIMARY KEY,
	value TEXT NOT NULL
);
`
	if _, err := db.sql.Exec(schema); err != nil {
		return err
	}
	return db.migrateWebhook()
}

// CleanJID strips device suffixes like ":12" from user@server JIDs.
func CleanJID(jid string) string {
	jid = strings.TrimSpace(jid)
	if jid == "" {
		return ""
	}
	at := strings.IndexByte(jid, '@')
	if at < 0 {
		return jid
	}
	user := jid[:at]
	server := jid[at+1:]
	if colon := strings.IndexByte(user, ':'); colon >= 0 {
		user = user[:colon]
	}
	if server == "c.us" {
		server = "s.whatsapp.net"
	}
	return user + "@" + server
}

func PhoneFromJID(jid string) string {
	jid = CleanJID(jid)
	if strings.HasSuffix(jid, "@s.whatsapp.net") {
		user := strings.TrimSuffix(jid, "@s.whatsapp.net")
		if isDigits(user) {
			return user
		}
	}
	return ""
}

func ChatKindFromJID(jid string) string {
	switch {
	case strings.HasSuffix(jid, "@g.us"):
		return "group"
	case jid == "status@broadcast" || strings.HasSuffix(jid, "@broadcast"):
		return "broadcast"
	case strings.HasSuffix(jid, "@newsletter"):
		return "newsletter"
	default:
		return "dm"
	}
}

func isDigits(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

func DigitsOnly(s string) string {
	var b strings.Builder
	for _, r := range s {
		if r >= '0' && r <= '9' {
			b.WriteRune(r)
		}
	}
	return b.String()
}

// CanonicalJID maps @lid JIDs to their @s.whatsapp.net JID if known in lid_map.
func (db *DB) CanonicalJID(raw string) string {
	clean := CleanJID(raw)
	if clean == "" {
		return ""
	}
	if strings.HasSuffix(clean, "@lid") {
		var pn string
		err := db.sql.QueryRow(`SELECT pn_jid FROM lid_map WHERE lid_jid = ?`, clean).Scan(&pn)
		if err == nil && pn != "" {
			return pn
		}
	}
	return clean
}

// RecordLIDMapping records a LID <-> PN JID mapping and merges any previously split @lid rows into @s.whatsapp.net.
func (db *DB) RecordLIDMapping(lidRaw, pnRaw string) error {
	lid := CleanJID(lidRaw)
	pn := CleanJID(pnRaw)
	if !strings.HasSuffix(lid, "@lid") || !strings.HasSuffix(pn, "@s.whatsapp.net") {
		return nil
	}
	now := time.Now().Unix()

	tx, err := db.sql.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.Exec(`
		INSERT INTO lid_map(lid_jid, pn_jid, updated_at) VALUES(?, ?, ?)
		ON CONFLICT(lid_jid) DO UPDATE SET pn_jid = excluded.pn_jid, updated_at = excluded.updated_at
	`, lid, pn, now); err != nil {
		return err
	}

	phone := PhoneFromJID(pn)

	// Merge any existing contact row keyed by lid into pn
	var lidFull, lidFirst, lidPush, lidBiz, lidUser string
	err = tx.QueryRow(`SELECT full_name, first_name, push_name, business_name, username FROM contacts WHERE jid = ?`, lid).
		Scan(&lidFull, &lidFirst, &lidPush, &lidBiz, &lidUser)
	if err == nil {
		_, _ = tx.Exec(`
			INSERT INTO contacts(jid, lid_jid, phone, full_name, first_name, push_name, business_name, username, updated_at)
			VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(jid) DO UPDATE SET
				lid_jid = CASE WHEN excluded.lid_jid != '' THEN excluded.lid_jid ELSE contacts.lid_jid END,
				phone = CASE WHEN excluded.phone != '' THEN excluded.phone ELSE contacts.phone END,
				full_name = CASE WHEN contacts.full_name != '' THEN contacts.full_name ELSE excluded.full_name END,
				first_name = CASE WHEN contacts.first_name != '' THEN contacts.first_name ELSE excluded.first_name END,
				push_name = CASE WHEN contacts.push_name != '' THEN contacts.push_name ELSE excluded.push_name END,
				business_name = CASE WHEN contacts.business_name != '' THEN contacts.business_name ELSE excluded.business_name END,
				username = CASE WHEN contacts.username != '' THEN contacts.username ELSE excluded.username END,
				updated_at = excluded.updated_at
		`, pn, lid, phone, lidFull, lidFirst, lidPush, lidBiz, lidUser, now)
		_, _ = tx.Exec(`DELETE FROM contacts WHERE jid = ?`, lid)
	} else {
		_, _ = tx.Exec(`
			INSERT INTO contacts(jid, lid_jid, phone, updated_at) VALUES(?, ?, ?, ?)
			ON CONFLICT(jid) DO UPDATE SET
				lid_jid = excluded.lid_jid,
				phone = CASE WHEN excluded.phone != '' THEN excluded.phone ELSE contacts.phone END
		`, pn, lid, phone, now)
	}

	// Merge any existing chat row keyed by lid into pn
	var rawJID, name, lastID, lastSender, lastText string
	var unread int
	var lastTS int64
	err = tx.QueryRow(`SELECT raw_jid, name, unread_count, last_msg_ts, last_msg_id, last_msg_sender, last_msg_text FROM chats WHERE jid = ?`, lid).
		Scan(&rawJID, &name, &unread, &lastTS, &lastID, &lastSender, &lastText)
	if err == nil {
		if rawJID == "" {
			rawJID = lid
		}
		_, _ = tx.Exec(`
			INSERT INTO chats(jid, raw_jid, kind, name, unread_count, last_msg_ts, last_msg_id, last_msg_sender, last_msg_text, updated_at)
			VALUES(?, ?, 'dm', ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(jid) DO UPDATE SET
				raw_jid = CASE WHEN chats.raw_jid != '' THEN chats.raw_jid ELSE excluded.raw_jid END,
				name = CASE WHEN chats.name != '' THEN chats.name ELSE excluded.name END,
				unread_count = MAX(chats.unread_count, excluded.unread_count),
				last_msg_ts = CASE WHEN excluded.last_msg_ts > chats.last_msg_ts THEN excluded.last_msg_ts ELSE chats.last_msg_ts END,
				last_msg_id = CASE WHEN excluded.last_msg_ts > chats.last_msg_ts THEN excluded.last_msg_id ELSE chats.last_msg_id END,
				last_msg_sender = CASE WHEN excluded.last_msg_ts > chats.last_msg_ts THEN excluded.last_msg_sender ELSE chats.last_msg_sender END,
				last_msg_text = CASE WHEN excluded.last_msg_ts > chats.last_msg_ts THEN excluded.last_msg_text ELSE chats.last_msg_text END,
				updated_at = excluded.updated_at
		`, pn, rawJID, name, unread, lastTS, lastID, lastSender, lastText, now)

		// Move messages over (ignore duplicates if same message ID exists under pn)
		_, _ = tx.Exec(`
			UPDATE OR IGNORE messages
			SET chat_jid = ?, raw_chat_jid = CASE WHEN raw_chat_jid = '' THEN ? ELSE raw_chat_jid END
			WHERE chat_jid = ?
		`, pn, lid, lid)
		_, _ = tx.Exec(`DELETE FROM messages WHERE chat_jid = ?`, lid)
		_, _ = tx.Exec(`DELETE FROM chats WHERE jid = ?`, lid)
	}

	_, _ = tx.Exec(`UPDATE messages SET sender_jid = ? WHERE sender_jid = ?`, pn, lid)
	_, _ = tx.Exec(`UPDATE reactions SET chat_jid = ? WHERE chat_jid = ?`, pn, lid)
	_, _ = tx.Exec(`UPDATE OR IGNORE reactions SET sender_jid = ? WHERE sender_jid = ?`, pn, lid)
	_, _ = tx.Exec(`DELETE FROM reactions WHERE sender_jid = ?`, lid)

	// Migrate webhook_chat_rules keyed by @lid onto the canonical PN JID.
	// If a PN rule already exists, keep it (do not overwrite) and drop the lid row.
	var lidRule, lidSource string
	var lidExpires sql.NullInt64
	var lidUpdated, lidActivity int64
	err = tx.QueryRow(`SELECT rule, expires_at, COALESCE(source, 'manual'), COALESCE(last_activity_at, 0), updated_at FROM webhook_chat_rules WHERE chat_jid = ?`, lid).
		Scan(&lidRule, &lidExpires, &lidSource, &lidActivity, &lidUpdated)
	if err == nil {
		var pnExists int
		_ = tx.QueryRow(`SELECT 1 FROM webhook_chat_rules WHERE chat_jid = ?`, pn).Scan(&pnExists)
		if pnExists == 0 {
			var expires any
			if lidExpires.Valid {
				expires = lidExpires.Int64
			}
			if lidSource == "" {
				lidSource = WebhookSourceManual
			}
			if lidActivity == 0 {
				lidActivity = lidUpdated
			}
			_, _ = tx.Exec(`
				INSERT INTO webhook_chat_rules(chat_jid, rule, expires_at, source, last_activity_at, updated_at)
				VALUES(?, ?, ?, ?, ?, ?)
			`, pn, lidRule, expires, lidSource, lidActivity, lidUpdated)
		}
		_, _ = tx.Exec(`DELETE FROM webhook_chat_rules WHERE chat_jid = ?`, lid)
	}

	return tx.Commit()
}

func (db *DB) UpsertContact(rawJID, lidRaw, fullName, firstName, pushName, bizName, username string) error {
	if lidRaw != "" && strings.HasSuffix(CleanJID(rawJID), "@s.whatsapp.net") {
		_ = db.RecordLIDMapping(lidRaw, rawJID)
	} else if strings.HasSuffix(CleanJID(rawJID), "@lid") && strings.HasSuffix(CleanJID(lidRaw), "@s.whatsapp.net") {
		_ = db.RecordLIDMapping(rawJID, lidRaw)
	}
	jid := db.CanonicalJID(rawJID)
	if jid == "" || strings.HasSuffix(jid, "@g.us") || strings.HasSuffix(jid, "@broadcast") {
		return nil
	}
	lid := CleanJID(lidRaw)
	if !strings.HasSuffix(lid, "@lid") {
		if strings.HasSuffix(CleanJID(rawJID), "@lid") {
			lid = CleanJID(rawJID)
		} else {
			lid = ""
		}
	}
	phone := PhoneFromJID(jid)
	now := time.Now().Unix()

	_, err := db.sql.Exec(`
		INSERT INTO contacts(jid, lid_jid, phone, full_name, first_name, push_name, business_name, username, updated_at)
		VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(jid) DO UPDATE SET
			lid_jid = CASE WHEN excluded.lid_jid != '' THEN excluded.lid_jid ELSE contacts.lid_jid END,
			phone = CASE WHEN excluded.phone != '' THEN excluded.phone ELSE contacts.phone END,
			full_name = CASE WHEN excluded.full_name != '' THEN excluded.full_name ELSE contacts.full_name END,
			first_name = CASE WHEN excluded.first_name != '' THEN excluded.first_name ELSE contacts.first_name END,
			push_name = CASE WHEN excluded.push_name != '' THEN excluded.push_name ELSE contacts.push_name END,
			business_name = CASE WHEN excluded.business_name != '' THEN excluded.business_name ELSE contacts.business_name END,
			username = CASE WHEN excluded.username != '' THEN excluded.username ELSE contacts.username END,
			updated_at = excluded.updated_at
	`, jid, lid, phone, strings.TrimSpace(fullName), strings.TrimSpace(firstName), strings.TrimSpace(pushName), strings.TrimSpace(bizName), strings.TrimSpace(username), now)
	return err
}

func (db *DB) UpsertGroup(groupJID, name, topic, ownerJID string, participantCount int, participants []struct {
	UserJID string
	IsAdmin bool
}) error {
	jid := CleanJID(groupJID)
	if !strings.HasSuffix(jid, "@g.us") {
		return nil
	}
	now := time.Now().Unix()
	tx, err := db.sql.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.Exec(`
		INSERT INTO groups(jid, name, topic, owner_jid, participant_count, updated_at)
		VALUES(?, ?, ?, ?, ?, ?)
		ON CONFLICT(jid) DO UPDATE SET
			name = CASE WHEN excluded.name != '' THEN excluded.name ELSE groups.name END,
			topic = CASE WHEN excluded.topic != '' THEN excluded.topic ELSE groups.topic END,
			owner_jid = CASE WHEN excluded.owner_jid != '' THEN excluded.owner_jid ELSE groups.owner_jid END,
			participant_count = CASE WHEN excluded.participant_count > 0 THEN excluded.participant_count ELSE groups.participant_count END,
			updated_at = excluded.updated_at
	`, jid, strings.TrimSpace(name), strings.TrimSpace(topic), CleanJID(ownerJID), participantCount, now); err != nil {
		return err
	}

	if strings.TrimSpace(name) != "" {
		_, _ = tx.Exec(`
			INSERT INTO chats(jid, raw_jid, kind, name, updated_at)
			VALUES(?, ?, 'group', ?, ?)
			ON CONFLICT(jid) DO UPDATE SET
				name = excluded.name,
				updated_at = excluded.updated_at
		`, jid, jid, strings.TrimSpace(name), now)
	}

	if len(participants) > 0 {
		_, _ = tx.Exec(`DELETE FROM group_participants WHERE group_jid = ?`, jid)
		for _, p := range participants {
			u := db.CanonicalJID(p.UserJID)
			if u == "" {
				continue
			}
			admin := 0
			if p.IsAdmin {
				admin = 1
			}
			_, _ = tx.Exec(`INSERT OR REPLACE INTO group_participants(group_jid, user_jid, is_admin) VALUES(?, ?, ?)`, jid, u, admin)
		}
	}
	return tx.Commit()
}

func (db *DB) UpsertChatMeta(rawChatJID, name string, unreadCount *int, lastTS int64) error {
	rawClean := CleanJID(rawChatJID)
	chatJID := db.CanonicalJID(rawClean)
	if chatJID == "" {
		return nil
	}
	kind := ChatKindFromJID(chatJID)
	now := time.Now().Unix()
	name = strings.TrimSpace(name)

	if kind == "group" && name != "" {
		_, _ = db.sql.Exec(`
			INSERT INTO groups(jid, name, updated_at) VALUES(?, ?, ?)
			ON CONFLICT(jid) DO UPDATE SET name = CASE WHEN excluded.name != '' THEN excluded.name ELSE groups.name END, updated_at = excluded.updated_at
		`, chatJID, name, now)
	}

	unreadVal := 0
	hasUnread := 0
	if unreadCount != nil {
		hasUnread = 1
		if *unreadCount > 0 {
			unreadVal = *unreadCount
		}
	}

	_, err := db.sql.Exec(`
		INSERT INTO chats(jid, raw_jid, kind, name, unread_count, last_msg_ts, updated_at)
		VALUES(?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(jid) DO UPDATE SET
			raw_jid = CASE WHEN excluded.raw_jid != '' THEN excluded.raw_jid ELSE chats.raw_jid END,
			name = CASE WHEN excluded.name != '' THEN excluded.name ELSE chats.name END,
			unread_count = CASE WHEN ? = 1 THEN excluded.unread_count ELSE chats.unread_count END,
			last_msg_ts = CASE WHEN excluded.last_msg_ts > chats.last_msg_ts THEN excluded.last_msg_ts ELSE chats.last_msg_ts END,
			updated_at = excluded.updated_at
	`, chatJID, rawClean, kind, name, unreadVal, lastTS, now, hasUnread)
	return err
}

func (db *DB) UpsertMessage(p UpsertMessageParams, summaryPreview string) error {
	rawChat := CleanJID(p.RawChatJID)
	if rawChat == "" {
		rawChat = CleanJID(p.ChatJID)
	}
	chatJID := db.CanonicalJID(p.ChatJID)
	if chatJID == "" {
		chatJID = db.CanonicalJID(rawChat)
	}
	if chatJID == "" || p.ID == "" {
		return nil
	}
	rawSender := CleanJID(p.RawSenderJID)
	if rawSender == "" {
		rawSender = CleanJID(p.SenderJID)
	}
	senderJID := db.CanonicalJID(p.SenderJID)
	if senderJID == "" {
		senderJID = db.CanonicalJID(rawSender)
	}
	if p.QuotedSender != "" {
		p.QuotedSender = db.CanonicalJID(p.QuotedSender)
	}

	// Opportunistically record push_name if present on incoming messages
	if !p.IsFromMe && senderJID != "" && strings.TrimSpace(p.SenderName) != "" {
		_ = db.UpsertContact(senderJID, rawSender, "", "", p.SenderName, "", "")
	} else if !p.IsFromMe && senderJID != "" && PhoneFromJID(senderJID) != "" {
		_ = db.UpsertContact(senderJID, rawSender, "", "", "", "", "")
	}

	fromMe := boolInt(p.IsFromMe)
	hasMedia := boolInt(p.HasMedia)
	isEdited := boolInt(p.IsEdited)
	isRevoked := boolInt(p.IsRevoked)
	isRead := boolInt(p.IsRead || p.IsFromMe)
	now := time.Now().Unix()

	tx, err := db.sql.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	// Check if message already existed so we don't double-increment unread_count on duplicate deliveries
	var existing int
	_ = tx.QueryRow(`SELECT 1 FROM messages WHERE chat_jid = ? AND id = ?`, chatJID, p.ID).Scan(&existing)

	_, err = tx.Exec(`
		INSERT INTO messages(
			id, chat_jid, raw_chat_jid, sender_jid, raw_sender_jid, sender_name,
			is_from_me, timestamp, text, media_type, mime_type, media_filename,
			media_size, has_media, quoted_id, quoted_sender, quoted_text,
			is_edited, is_revoked, is_read, raw_proto
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(chat_jid, id) DO UPDATE SET
			raw_chat_jid = CASE WHEN excluded.raw_chat_jid != '' THEN excluded.raw_chat_jid ELSE messages.raw_chat_jid END,
			sender_jid = CASE WHEN excluded.sender_jid != '' THEN excluded.sender_jid ELSE messages.sender_jid END,
			raw_sender_jid = CASE WHEN excluded.raw_sender_jid != '' THEN excluded.raw_sender_jid ELSE messages.raw_sender_jid END,
			sender_name = CASE WHEN excluded.sender_name != '' THEN excluded.sender_name ELSE messages.sender_name END,
			text = CASE WHEN excluded.text != '' THEN excluded.text ELSE messages.text END,
			media_type = CASE WHEN excluded.media_type != '' THEN excluded.media_type ELSE messages.media_type END,
			mime_type = CASE WHEN excluded.mime_type != '' THEN excluded.mime_type ELSE messages.mime_type END,
			media_filename = CASE WHEN excluded.media_filename != '' THEN excluded.media_filename ELSE messages.media_filename END,
			media_size = CASE WHEN excluded.media_size > 0 THEN excluded.media_size ELSE messages.media_size END,
			has_media = CASE WHEN excluded.has_media > 0 THEN excluded.has_media ELSE messages.has_media END,
			quoted_id = CASE WHEN excluded.quoted_id != '' THEN excluded.quoted_id ELSE messages.quoted_id END,
			quoted_sender = CASE WHEN excluded.quoted_sender != '' THEN excluded.quoted_sender ELSE messages.quoted_sender END,
			quoted_text = CASE WHEN excluded.quoted_text != '' THEN excluded.quoted_text ELSE messages.quoted_text END,
			is_edited = MAX(messages.is_edited, excluded.is_edited),
			is_revoked = MAX(messages.is_revoked, excluded.is_revoked),
			is_read = MAX(messages.is_read, excluded.is_read),
			raw_proto = CASE WHEN length(excluded.raw_proto) > 0 THEN excluded.raw_proto ELSE messages.raw_proto END
	`,
		p.ID, chatJID, rawChat, senderJID, rawSender, strings.TrimSpace(p.SenderName),
		fromMe, p.Timestamp, p.Text, p.MediaType, p.MimeType, p.MediaFilename,
		p.MediaSize, hasMedia, p.QuotedID, p.QuotedSender, p.QuotedText,
		isEdited, isRevoked, isRead, p.RawProto,
	)
	if err != nil {
		return err
	}

	unreadDelta := 0
	if p.IncrementUnread && !p.IsFromMe && existing == 0 {
		unreadDelta = 1
	}

	kind := ChatKindFromJID(chatJID)
	senderLabel := senderJID
	if p.IsFromMe {
		senderLabel = "me"
	} else if p.SenderName != "" {
		senderLabel = p.SenderName
	}

	_, err = tx.Exec(`
		INSERT INTO chats(jid, raw_jid, kind, unread_count, last_msg_ts, last_msg_id, last_msg_sender, last_msg_text, updated_at)
		VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(jid) DO UPDATE SET
			raw_jid = CASE WHEN excluded.raw_jid != '' THEN excluded.raw_jid ELSE chats.raw_jid END,
			unread_count = chats.unread_count + ?,
			last_msg_ts = CASE WHEN excluded.last_msg_ts >= chats.last_msg_ts THEN excluded.last_msg_ts ELSE chats.last_msg_ts END,
			last_msg_id = CASE WHEN excluded.last_msg_ts >= chats.last_msg_ts THEN excluded.last_msg_id ELSE chats.last_msg_id END,
			last_msg_sender = CASE WHEN excluded.last_msg_ts >= chats.last_msg_ts THEN excluded.last_msg_sender ELSE chats.last_msg_sender END,
			last_msg_text = CASE WHEN excluded.last_msg_ts >= chats.last_msg_ts THEN excluded.last_msg_text ELSE chats.last_msg_text END,
			updated_at = excluded.updated_at
	`, chatJID, rawChat, kind, unreadDelta, p.Timestamp, p.ID, senderLabel, summaryPreview, now, unreadDelta)
	if err != nil {
		return err
	}

	return tx.Commit()
}

func (db *DB) ApplyEdit(rawChatJID, targetID, newText, summaryPreview string) error {
	chatJID := db.CanonicalJID(rawChatJID)
	if chatJID == "" || targetID == "" {
		return nil
	}
	_, err := db.sql.Exec(`UPDATE messages SET text = ?, is_edited = 1 WHERE chat_jid = ? AND id = ?`, newText, chatJID, targetID)
	_, _ = db.sql.Exec(`UPDATE chats SET last_msg_text = ? WHERE jid = ? AND last_msg_id = ?`, summaryPreview, chatJID, targetID)
	return err
}

func (db *DB) ApplyRevoke(rawChatJID, targetID string) error {
	chatJID := db.CanonicalJID(rawChatJID)
	if chatJID == "" || targetID == "" {
		return nil
	}
	_, err := db.sql.Exec(`UPDATE messages SET is_revoked = 1, text = '[message deleted]' WHERE chat_jid = ? AND id = ?`, chatJID, targetID)
	_, _ = db.sql.Exec(`UPDATE chats SET last_msg_text = '[message deleted]' WHERE jid = ? AND last_msg_id = ?`, chatJID, targetID)
	return err
}

func (db *DB) ApplyReaction(rawChatJID, targetID, rawSenderJID, emoji string, ts int64) error {
	chatJID := db.CanonicalJID(rawChatJID)
	senderJID := db.CanonicalJID(rawSenderJID)
	if chatJID == "" || targetID == "" || senderJID == "" {
		return nil
	}
	if emoji == "" {
		_, err := db.sql.Exec(`DELETE FROM reactions WHERE message_id = ? AND sender_jid = ?`, targetID, senderJID)
		return err
	}
	_, err := db.sql.Exec(`
		INSERT INTO reactions(message_id, chat_jid, sender_jid, emoji, timestamp)
		VALUES(?, ?, ?, ?, ?)
		ON CONFLICT(message_id, sender_jid) DO UPDATE SET emoji = excluded.emoji, timestamp = excluded.timestamp
	`, targetID, chatJID, senderJID, emoji, ts)
	return err
}

func (db *DB) MarkChatReadInDB(chatJID string, read bool) error {
	chatJID = db.CanonicalJID(chatJID)
	if chatJID == "" {
		return nil
	}
	if read {
		_, _ = db.sql.Exec(`UPDATE messages SET is_read = 1 WHERE chat_jid = ? AND is_read = 0`, chatJID)
		_, err := db.sql.Exec(`UPDATE chats SET unread_count = 0, updated_at = ? WHERE jid = ?`, time.Now().Unix(), chatJID)
		return err
	}
	_, err := db.sql.Exec(`UPDATE chats SET unread_count = CASE WHEN unread_count = 0 THEN 1 ELSE unread_count END, updated_at = ? WHERE jid = ?`, time.Now().Unix(), chatJID)
	return err
}

type UnreadMessageRef struct {
	ID           string
	RawChatJID   string
	RawSenderJID string
	Timestamp    int64
}

// GetMessagesToMarkRead returns unread incoming message IDs (or most recent incoming messages if unread_count > 0).
func (db *DB) GetMessagesToMarkRead(chatJID string) ([]UnreadMessageRef, error) {
	chatJID = db.CanonicalJID(chatJID)
	rows, err := db.sql.Query(`
		SELECT id, CASE WHEN raw_chat_jid != '' THEN raw_chat_jid ELSE chat_jid END,
		       CASE WHEN raw_sender_jid != '' THEN raw_sender_jid ELSE sender_jid END,
		       timestamp
		FROM messages
		WHERE chat_jid = ? AND is_from_me = 0 AND is_read = 0
		ORDER BY timestamp DESC
		LIMIT 100
	`, chatJID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []UnreadMessageRef
	for rows.Next() {
		var r UnreadMessageRef
		if err := rows.Scan(&r.ID, &r.RawChatJID, &r.RawSenderJID, &r.Timestamp); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	if len(out) > 0 {
		return out, nil
	}

	// Fallback if history sync set unread_count > 0 without marking individual message rows unread
	var unreadCount int
	_ = db.sql.QueryRow(`SELECT unread_count FROM chats WHERE jid = ?`, chatJID).Scan(&unreadCount)
	if unreadCount <= 0 {
		return nil, nil
	}
	if unreadCount > 50 {
		unreadCount = 50
	}
	rows2, err := db.sql.Query(`
		SELECT id, CASE WHEN raw_chat_jid != '' THEN raw_chat_jid ELSE chat_jid END,
		       CASE WHEN raw_sender_jid != '' THEN raw_sender_jid ELSE sender_jid END,
		       timestamp
		FROM messages
		WHERE chat_jid = ? AND is_from_me = 0
		ORDER BY timestamp DESC
		LIMIT ?
	`, chatJID, unreadCount)
	if err != nil {
		return nil, err
	}
	defer rows2.Close()
	for rows2.Next() {
		var r UnreadMessageRef
		if err := rows2.Scan(&r.ID, &r.RawChatJID, &r.RawSenderJID, &r.Timestamp); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, nil
}

func (db *DB) SetMeta(key, value string) error {
	_, err := db.sql.Exec(`INSERT INTO meta(key, value) VALUES(?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value`, key, value)
	return err
}

func (db *DB) GetMeta(key string) string {
	var val string
	_ = db.sql.QueryRow(`SELECT value FROM meta WHERE key = ?`, key).Scan(&val)
	return val
}

func (db *DB) Stats() (DBStats, error) {
	var s DBStats
	_ = db.sql.QueryRow(`SELECT COUNT(*) FROM chats WHERE jid != 'status@broadcast'`).Scan(&s.Chats)
	_ = db.sql.QueryRow(`SELECT COUNT(*) FROM messages WHERE chat_jid != 'status@broadcast'`).Scan(&s.Messages)
	_ = db.sql.QueryRow(`SELECT COUNT(*) FROM contacts`).Scan(&s.Contacts)
	_ = db.sql.QueryRow(`SELECT COUNT(*) FROM groups`).Scan(&s.Groups)
	return s, nil
}

// DisplayNameForJID returns the best human-readable name for a user or group JID.
func (db *DB) DisplayNameForJID(rawJID string) string {
	jid := db.CanonicalJID(rawJID)
	if jid == "" {
		return ""
	}
	if strings.HasSuffix(jid, "@g.us") {
		var gname, cname string
		_ = db.sql.QueryRow(`SELECT name FROM groups WHERE jid = ?`, jid).Scan(&gname)
		if gname != "" {
			return gname
		}
		_ = db.sql.QueryRow(`SELECT name FROM chats WHERE jid = ?`, jid).Scan(&cname)
		if cname != "" {
			return cname
		}
		return jid
	}
	var full, first, push, biz, phone string
	_ = db.sql.QueryRow(`SELECT full_name, first_name, push_name, business_name, phone FROM contacts WHERE jid = ?`, jid).
		Scan(&full, &first, &push, &biz, &phone)
	for _, v := range []string{full, first, biz} {
		if v != "" {
			return v
		}
	}
	var cname string
	_ = db.sql.QueryRow(`SELECT name FROM chats WHERE jid = ?`, jid).Scan(&cname)
	if cname != "" && cname != jid && !strings.Contains(cname, "@") {
		return cname
	}
	if push != "" {
		return push
	}
	if phone == "" {
		phone = PhoneFromJID(jid)
	}
	if phone != "" {
		return "+" + phone
	}
	return jid
}

func (db *DB) ListChats(limit int, unreadOnly bool) ([]ChatSummary, error) {
	if limit <= 0 {
		limit = 30
	}
	query := `
		SELECT
			c.jid,
			c.raw_jid,
			c.kind,
			c.name,
			c.unread_count,
			c.last_msg_ts,
			c.last_msg_id,
			c.last_msg_sender,
			c.last_msg_text,
			COALESCE(ct.full_name, ''),
			COALESCE(ct.first_name, ''),
			COALESCE(ct.push_name, ''),
			COALESCE(ct.business_name, ''),
			COALESCE(ct.phone, ''),
			COALESCE(g.name, '')
		FROM chats c
		LEFT JOIN contacts ct ON ct.jid = c.jid
		LEFT JOIN groups g ON g.jid = c.jid
		WHERE c.jid != 'status@broadcast'
	`
	if unreadOnly {
		query += ` AND c.unread_count > 0`
	}
	query += ` ORDER BY c.last_msg_ts DESC, c.updated_at DESC LIMIT ?`

	rows, err := db.sql.Query(query, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []ChatSummary
	for rows.Next() {
		var cs ChatSummary
		var cname, full, first, push, biz, phone, gname string
		if err := rows.Scan(
			&cs.JID, &cs.RawJID, &cs.Kind, &cname, &cs.UnreadCount,
			&cs.LastMsgTS, &cs.LastMsgID, &cs.LastMsgSender, &cs.LastMsgText,
			&full, &first, &push, &biz, &phone, &gname,
		); err != nil {
			return nil, err
		}
		if phone == "" {
			phone = PhoneFromJID(cs.JID)
		}
		cs.Phone = phone
		cs.Name = chooseChatName(cs.JID, cs.Kind, cname, gname, full, first, biz, push, phone)
		cs.LastMsgTime = config.FormatTS(cs.LastMsgTS)
		if cs.LastMsgSender != "" && cs.LastMsgSender != "me" && strings.Contains(cs.LastMsgSender, "@") {
			cs.LastMsgSender = db.DisplayNameForJID(cs.LastMsgSender)
		}
		out = append(out, cs)
	}
	return out, nil
}

func chooseChatName(jid, kind, cname, gname, full, first, biz, push, phone string) string {
	if kind == "group" {
		if gname != "" {
			return gname
		}
		if cname != "" {
			return cname
		}
		return jid
	}
	for _, v := range []string{full, first, biz} {
		if v != "" {
			return v
		}
	}
	if cname != "" && cname != jid && !strings.Contains(cname, "@") {
		return cname
	}
	if push != "" {
		return push
	}
	if phone != "" {
		return "+" + phone
	}
	return jid
}

func (db *DB) ReadMessages(chatJID string, limit int, beforeTS int64) ([]MessageRecord, error) {
	chatJID = db.CanonicalJID(chatJID)
	if limit <= 0 {
		limit = 25
	}
	var rows *sql.Rows
	var err error
	baseSQL := `
		SELECT
			m.id, m.chat_jid, m.raw_chat_jid, m.sender_jid, m.raw_sender_jid, m.sender_name,
			m.is_from_me, m.timestamp, m.text, m.media_type, m.mime_type, m.media_filename,
			m.media_size, m.has_media, m.media_path, m.quoted_id, m.quoted_sender, m.quoted_text,
			m.is_edited, m.is_revoked
		FROM messages m
		WHERE m.chat_jid = ?
	`
	if beforeTS > 0 {
		rows, err = db.sql.Query(baseSQL+` AND m.timestamp < ? ORDER BY m.timestamp DESC, m.rowid DESC LIMIT ?`, chatJID, beforeTS, limit)
	} else {
		rows, err = db.sql.Query(baseSQL+` ORDER BY m.timestamp DESC, m.rowid DESC LIMIT ?`, chatJID, limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	recs, err := db.scanMessages(rows)
	if err != nil {
		return nil, err
	}
	// Reverse to chronological order (oldest -> newest) for natural reading
	for i, j := 0, len(recs)-1; i < j; i, j = i+1, j-1 {
		recs[i], recs[j] = recs[j], recs[i]
	}
	return recs, nil
}

func (db *DB) SearchMessages(queryText, chatJID string, limit int) ([]MessageRecord, error) {
	if limit <= 0 {
		limit = 30
	}
	q := strings.ToLower(strings.TrimSpace(queryText))
	if q == "" {
		return nil, errors.New("search query cannot be empty")
	}

	sqlStr := `
		SELECT
			m.id, m.chat_jid, m.raw_chat_jid, m.sender_jid, m.raw_sender_jid, m.sender_name,
			m.is_from_me, m.timestamp, m.text, m.media_type, m.mime_type, m.media_filename,
			m.media_size, m.has_media, m.media_path, m.quoted_id, m.quoted_sender, m.quoted_text,
			m.is_edited, m.is_revoked
		FROM messages m
		WHERE m.chat_jid != 'status@broadcast'
		  AND (
			INSTR(LOWER(m.text), ?) > 0
			OR INSTR(LOWER(m.media_filename), ?) > 0
			OR INSTR(LOWER(m.quoted_text), ?) > 0
		  )
	`
	args := []any{q, q, q}
	if chatJID != "" {
		chatJID = db.CanonicalJID(chatJID)
		sqlStr += ` AND m.chat_jid = ?`
		args = append(args, chatJID)
	}
	sqlStr += ` ORDER BY m.timestamp DESC LIMIT ?`
	args = append(args, limit)

	rows, err := db.sql.Query(sqlStr, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return db.scanMessages(rows)
}

func (db *DB) scanMessages(rows *sql.Rows) ([]MessageRecord, error) {
	var recs []MessageRecord
	for rows.Next() {
		var m MessageRecord
		var fromMe, hasMedia, isEdited, isRevoked int
		if err := rows.Scan(
			&m.ID, &m.ChatJID, &m.RawChatJID, &m.SenderJID, &m.RawSenderJID, &m.SenderName,
			&fromMe, &m.Timestamp, &m.Text, &m.MediaType, &m.MimeType, &m.MediaFilename,
			&m.MediaSize, &hasMedia, &m.MediaPath, &m.QuotedID, &m.QuotedSender, &m.QuotedText,
			&isEdited, &isRevoked,
		); err != nil {
			return nil, err
		}
		m.IsFromMe = fromMe != 0
		m.HasMedia = hasMedia != 0
		m.IsEdited = isEdited != 0
		m.IsRevoked = isRevoked != 0
		m.TimeLocal = config.FormatTS(m.Timestamp)
		recs = append(recs, m)
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}

	nameCache := map[string]string{}
	resolveName := func(jid string) string {
		if jid == "" {
			return ""
		}
		if v, ok := nameCache[jid]; ok {
			return v
		}
		v := db.DisplayNameForJID(jid)
		nameCache[jid] = v
		return v
	}

	for i := range recs {
		m := &recs[i]
		m.ChatName = resolveName(m.ChatJID)
		if m.IsFromMe {
			m.SenderName = "Me"
		} else if m.SenderJID != "" {
			resolved := resolveName(m.SenderJID)
			if resolved != "" && resolved != m.SenderJID && !strings.HasPrefix(resolved, "+") {
				m.SenderName = resolved
			} else if m.SenderName == "" {
				m.SenderName = resolved
			}
		}
		if m.QuotedSender != "" {
			m.QuotedSender = resolveName(m.QuotedSender)
		} else if m.QuotedID != "" {
			// Try resolving quoted message from local DB if quoted_text or sender was missing
			var qText, qSender string
			var qFromMe int
			err := db.sql.QueryRow(`SELECT text, sender_jid, is_from_me FROM messages WHERE id = ? LIMIT 1`, m.QuotedID).
				Scan(&qText, &qSender, &qFromMe)
			if err == nil {
				if m.QuotedText == "" {
					m.QuotedText = qText
				}
				if qFromMe != 0 {
					m.QuotedSender = "Me"
				} else {
					m.QuotedSender = resolveName(qSender)
				}
			}
		}
		// Attach reactions if any
		rRows, err := db.sql.Query(`SELECT sender_jid, emoji FROM reactions WHERE message_id = ? ORDER BY timestamp ASC`, m.ID)
		if err == nil {
			for rRows.Next() {
				var r ReactionItem
				if err := rRows.Scan(&r.SenderJID, &r.Emoji); err == nil {
					r.SenderName = resolveName(r.SenderJID)
					m.Reactions = append(m.Reactions, r)
				}
			}
			_ = rRows.Close()
		}
	}
	return recs, nil
}

type StoredMessageProto struct {
	ID            string
	ChatJID       string
	RawChatJID    string
	SenderJID     string
	RawSenderJID  string
	IsFromMe      bool
	MediaType     string
	MimeType      string
	MediaFilename string
	MediaSize     int64
	HasMedia      bool
	MediaPath     string
	RawProto      []byte
}

func (db *DB) GetMessageByID(msgID, chatJID string) (*StoredMessageProto, error) {
	var row *sql.Row
	if chatJID != "" {
		chatJID = db.CanonicalJID(chatJID)
		row = db.sql.QueryRow(`
			SELECT id, chat_jid, raw_chat_jid, sender_jid, raw_sender_jid, is_from_me,
			       media_type, mime_type, media_filename, media_size, has_media, media_path, raw_proto
			FROM messages WHERE id = ? AND chat_jid = ? LIMIT 1
		`, msgID, chatJID)
	} else {
		row = db.sql.QueryRow(`
			SELECT id, chat_jid, raw_chat_jid, sender_jid, raw_sender_jid, is_from_me,
			       media_type, mime_type, media_filename, media_size, has_media, media_path, raw_proto
			FROM messages WHERE id = ? ORDER BY timestamp DESC LIMIT 1
		`, msgID)
	}
	var sm StoredMessageProto
	var fromMe, hasMedia int
	if err := row.Scan(
		&sm.ID, &sm.ChatJID, &sm.RawChatJID, &sm.SenderJID, &sm.RawSenderJID, &fromMe,
		&sm.MediaType, &sm.MimeType, &sm.MediaFilename, &sm.MediaSize, &hasMedia, &sm.MediaPath, &sm.RawProto,
	); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("message %q not found in wa.db", msgID)
		}
		return nil, err
	}
	sm.IsFromMe = fromMe != 0
	sm.HasMedia = hasMedia != 0
	return &sm, nil
}

func (db *DB) UpdateMediaPath(chatJID, msgID, mediaPath string) error {
	_, err := db.sql.Exec(`UPDATE messages SET media_path = ? WHERE chat_jid = ? AND id = ?`, mediaPath, db.CanonicalJID(chatJID), msgID)
	return err
}

func (db *DB) SearchContacts(query string, limit int) ([]ContactRecord, error) {
	if limit <= 0 {
		limit = 50
	}
	q := strings.ToLower(strings.TrimSpace(query))
	qDigits := DigitsOnly(query)

	rows, err := db.sql.Query(`
		SELECT jid, lid_jid, phone, full_name, first_name, push_name, business_name, username
		FROM contacts
		ORDER BY
			CASE WHEN full_name != '' THEN 0 WHEN first_name != '' THEN 1 WHEN business_name != '' THEN 2 WHEN push_name != '' THEN 3 ELSE 4 END,
			LOWER(COALESCE(NULLIF(full_name, ''), NULLIF(push_name, ''), phone, jid)) ASC
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []ContactRecord
	for rows.Next() {
		var c ContactRecord
		if err := rows.Scan(&c.JID, &c.LID, &c.Phone, &c.FullName, &c.FirstName, &c.PushName, &c.BusinessName, &c.Username); err != nil {
			return nil, err
		}
		if c.Phone == "" {
			c.Phone = PhoneFromJID(c.JID)
		}
		c.DisplayName = chooseChatName(c.JID, "dm", "", "", c.FullName, c.FirstName, c.BusinessName, c.PushName, c.Phone)
		if q == "" {
			out = append(out, c)
			if len(out) >= limit {
				break
			}
			continue
		}
		if contactMatches(c, q, qDigits) {
			out = append(out, c)
			if len(out) >= limit {
				break
			}
		}
	}
	return out, nil
}

func contactMatches(c ContactRecord, qLower, qDigits string) bool {
	fields := []string{c.FullName, c.FirstName, c.PushName, c.BusinessName, c.Username, c.JID, c.LID}
	for _, f := range fields {
		if f != "" && strings.Contains(strings.ToLower(f), qLower) {
			return true
		}
	}
	// Multi-token match across combined name
	tokens := strings.Fields(qLower)
	if len(tokens) > 1 {
		combined := strings.ToLower(strings.Join([]string{c.FullName, c.FirstName, c.PushName, c.BusinessName, c.Username}, " "))
		all := true
		for _, tok := range tokens {
			if !strings.Contains(combined, tok) {
				all = false
				break
			}
		}
		if all {
			return true
		}
	}
	if len(qDigits) >= 3 && c.Phone != "" {
		if strings.Contains(c.Phone, qDigits) || (len(qDigits) == 10 && c.Phone == "1"+qDigits) || (len(qDigits) == 11 && strings.HasPrefix(qDigits, "1") && c.Phone == qDigits[1:]) {
			return true
		}
	}
	return false
}

// ResolveChat resolves a JID, phone number, contact name, or group name to a single canonical ChatCandidate.
// If multiple distinct chats/contacts match at the best matching tier, it returns *AmbiguousChatError instead of guessing.
func (db *DB) ResolveChat(input string, allowNewPhone bool) (*ChatCandidate, error) {
	q := strings.TrimSpace(input)
	if q == "" {
		return nil, errors.New("chat target cannot be empty")
	}

	// 1. Explicit JID (contains '@')
	if strings.Contains(q, "@") {
		clean := CleanJID(q)
		canon := db.CanonicalJID(clean)
		all, err := db.loadAllCandidates()
		if err != nil {
			return nil, err
		}
		for _, c := range all {
			if strings.EqualFold(c.JID, canon) || strings.EqualFold(c.RawJID, clean) {
				cc := c.ChatCandidate
				return &cc, nil
			}
		}
		// Valid JID syntax even if not yet in DB
		return &ChatCandidate{
			JID:    canon,
			RawJID: clean,
			Kind:   ChatKindFromJID(canon),
			Name:   db.DisplayNameForJID(canon),
			Phone:  PhoneFromJID(canon),
		}, nil
	}

	all, err := db.loadAllCandidates()
	if err != nil {
		return nil, err
	}

	// 2. Phone number input (only digits + phone punctuation like +, -, spaces, parens, dots)
	if looksLikePhoneInput(q) {
		digits := DigitsOnly(q)
		if len(digits) >= 7 {
			var exactMatches []ChatCandidate
			for _, c := range all {
				if c.Phone == "" {
					continue
				}
				if phoneEquivalent(c.Phone, digits) {
					exactMatches = append(exactMatches, c.ChatCandidate)
				}
			}
			if len(exactMatches) == 1 {
				return &exactMatches[0], nil
			}
			if len(exactMatches) > 1 {
				return nil, &AmbiguousChatError{Query: input, Candidates: exactMatches}
			}
			// Partial suffix match if user gave >= 7 digits
			var suffixMatches []ChatCandidate
			for _, c := range all {
				if c.Phone != "" && strings.HasSuffix(c.Phone, digits) {
					suffixMatches = append(suffixMatches, c.ChatCandidate)
				}
			}
			if len(suffixMatches) == 1 {
				return &suffixMatches[0], nil
			}
			if len(suffixMatches) > 1 {
				return nil, &AmbiguousChatError{Query: input, Candidates: suffixMatches}
			}
			if allowNewPhone && len(digits) >= 10 {
				normalized := digits
				if len(normalized) == 10 && !strings.HasPrefix(strings.TrimSpace(q), "+") && normalized[0] >= '2' && normalized[0] <= '9' {
					normalized = "1" + normalized
				}
				jid := normalized + "@s.whatsapp.net"
				return &ChatCandidate{
					JID:    jid,
					RawJID: jid,
					Kind:   "dm",
					Name:   "+" + normalized,
					Phone:  normalized,
				}, nil
			}
			return nil, &ChatNotFoundError{Query: input}
		}
	}

	// 3. Name matching across 4 strict tiers (never guesses within a tier)
	qLower := normalizeSpaces(strings.ToLower(q))
	qTokens := strings.Fields(qLower)

	var tier1, tier2, tier3, tier4 []ChatCandidate
	for _, c := range all {
		meta := c.matchStrings
		// Tier 1: Exact case-insensitive primary name (full_name, group name, or primary display name)
		if equalsAny(qLower, meta.primaryNames...) {
			tier1 = append(tier1, c.ChatCandidate)
			continue
		}
		// Tier 2: Exact case-insensitive first_name, push_name, business_name, or username
		if equalsAny(qLower, meta.secondaryNames...) {
			tier2 = append(tier2, c.ChatCandidate)
			continue
		}
		// Tier 3: Substring or all-tokens match across all name fields
		if containsOrAllTokens(qLower, qTokens, meta.allNames) {
			tier3 = append(tier3, c.ChatCandidate)
			continue
		}
		// Tier 4: Slight typo tolerance (edit distance <= 2 on single word >= 4 chars, or <= 1 on 3 chars)
		if fuzzyWordMatch(qLower, qTokens, meta.words) {
			tier4 = append(tier4, c.ChatCandidate)
		}
	}

	for _, tier := range [][]ChatCandidate{tier1, tier2, tier3, tier4} {
		if len(tier) == 1 {
			return &tier[0], nil
		}
		if len(tier) > 1 {
			sortCandidates(tier)
			return nil, &AmbiguousChatError{Query: input, Candidates: tier}
		}
	}

	return nil, &ChatNotFoundError{Query: input}
}

type candidateWithMeta struct {
	ChatCandidate
	matchStrings struct {
		primaryNames   []string
		secondaryNames []string
		allNames       string
		words          []string
	}
}

func (db *DB) loadAllCandidates() ([]candidateWithMeta, error) {
	byJID := map[string]*candidateWithMeta{}

	// Load chats + joined contacts + groups
	rows, err := db.sql.Query(`
		SELECT
			c.jid, c.raw_jid, c.kind, c.name, c.last_msg_ts,
			COALESCE(ct.full_name, ''), COALESCE(ct.first_name, ''), COALESCE(ct.push_name, ''),
			COALESCE(ct.business_name, ''), COALESCE(ct.username, ''), COALESCE(ct.phone, ''),
			COALESCE(g.name, '')
		FROM chats c
		LEFT JOIN contacts ct ON ct.jid = c.jid
		LEFT JOIN groups g ON g.jid = c.jid
		WHERE c.jid != 'status@broadcast'
	`)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var jid, rawJID, kind, cname, full, first, push, biz, user, phone, gname string
		var lastTS int64
		if err := rows.Scan(&jid, &rawJID, &kind, &cname, &lastTS, &full, &first, &push, &biz, &user, &phone, &gname); err != nil {
			_ = rows.Close()
			return nil, err
		}
		if phone == "" {
			phone = PhoneFromJID(jid)
		}
		disp := chooseChatName(jid, kind, cname, gname, full, first, biz, push, phone)
		cm := buildCandidateMeta(jid, rawJID, kind, disp, cname, gname, full, first, push, biz, user, phone, lastTS)
		byJID[jid] = cm
	}
	_ = rows.Close()

	// Also include contacts that don't have an active row in chats yet
	cRows, err := db.sql.Query(`
		SELECT jid, lid_jid, phone, full_name, first_name, push_name, business_name, username
		FROM contacts
	`)
	if err != nil {
		return nil, err
	}
	for cRows.Next() {
		var jid, lid, phone, full, first, push, biz, user string
		if err := cRows.Scan(&jid, &lid, &phone, &full, &first, &push, &biz, &user); err != nil {
			_ = cRows.Close()
			return nil, err
		}
		if _, exists := byJID[jid]; exists {
			continue
		}
		if phone == "" {
			phone = PhoneFromJID(jid)
		}
		disp := chooseChatName(jid, "dm", "", "", full, first, biz, push, phone)
		raw := jid
		if raw == "" {
			raw = lid
		}
		byJID[jid] = buildCandidateMeta(jid, raw, "dm", disp, "", "", full, first, push, biz, user, phone, 0)
	}
	_ = cRows.Close()

	// Also include groups not yet in chats
	gRows, err := db.sql.Query(`SELECT jid, name FROM groups`)
	if err == nil {
		for gRows.Next() {
			var jid, gname string
			if err := gRows.Scan(&jid, &gname); err == nil {
				if _, exists := byJID[jid]; !exists {
					disp := gname
					if disp == "" {
						disp = jid
					}
					byJID[jid] = buildCandidateMeta(jid, jid, "group", disp, "", gname, "", "", "", "", "", "", 0)
				}
			}
		}
		_ = gRows.Close()
	}

	out := make([]candidateWithMeta, 0, len(byJID))
	for _, v := range byJID {
		out = append(out, *v)
	}
	return out, nil
}

func buildCandidateMeta(jid, rawJID, kind, disp, cname, gname, full, first, push, biz, user, phone string, lastTS int64) *candidateWithMeta {
	cm := &candidateWithMeta{
		ChatCandidate: ChatCandidate{
			JID:       jid,
			RawJID:    rawJID,
			Kind:      kind,
			Name:      disp,
			PushName:  push,
			Phone:     phone,
			LastMsgTS: lastTS,
		},
	}
	if lastTS > 0 {
		cm.LastTime = config.FormatTS(lastTS)
	}
	addNorm := func(dst *[]string, vals ...string) {
		for _, v := range vals {
			n := normalizeSpaces(strings.ToLower(v))
			if n != "" && !strings.Contains(n, "@s.whatsapp.net") && !strings.Contains(n, "@lid") {
				*dst = append(*dst, n)
			}
		}
	}
	addNorm(&cm.matchStrings.primaryNames, full, gname, cname, disp)
	addNorm(&cm.matchStrings.secondaryNames, first, push, biz, user, strings.TrimPrefix(user, "@"))

	combined := normalizeSpaces(strings.ToLower(strings.Join([]string{disp, cname, gname, full, first, push, biz, user}, " ")))
	cm.matchStrings.allNames = combined
	cm.matchStrings.words = tokenizeAlphaNum(combined)
	return cm
}

func sortCandidates(cs []ChatCandidate) {
	sort.Slice(cs, func(i, j int) bool {
		if cs[i].LastMsgTS != cs[j].LastMsgTS {
			return cs[i].LastMsgTS > cs[j].LastMsgTS
		}
		return strings.ToLower(cs[i].Name) < strings.ToLower(cs[j].Name)
	})
}

func looksLikePhoneInput(s string) bool {
	hasDigit := false
	for _, r := range s {
		switch {
		case r >= '0' && r <= '9':
			hasDigit = true
		case r == '+' || r == '-' || r == '(' || r == ')' || r == ' ' || r == '.':
		default:
			return false
		}
	}
	return hasDigit
}

func phoneEquivalent(a, b string) bool {
	if a == b {
		return true
	}
	if len(a) == 11 && strings.HasPrefix(a, "1") && a[1:] == b {
		return true
	}
	if len(b) == 11 && strings.HasPrefix(b, "1") && b[1:] == a {
		return true
	}
	return false
}

func normalizeSpaces(s string) string {
	return strings.Join(strings.Fields(s), " ")
}

func equalsAny(q string, candidates ...string) bool {
	for _, c := range candidates {
		if c != "" && c == q {
			return true
		}
	}
	return false
}

func containsOrAllTokens(q string, qTokens []string, haystack string) bool {
	if haystack == "" {
		return false
	}
	if strings.Contains(haystack, q) {
		return true
	}
	if len(qTokens) > 1 {
		for _, tok := range qTokens {
			if !strings.Contains(haystack, tok) {
				return false
			}
		}
		return true
	}
	return false
}

func tokenizeAlphaNum(s string) []string {
	return strings.FieldsFunc(s, func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsNumber(r)
	})
}

func fuzzyWordMatch(q string, qTokens []string, candidateWords []string) bool {
	if len(candidateWords) == 0 || len(qTokens) == 0 {
		return false
	}
	for _, qt := range qTokens {
		if len([]rune(qt)) < 4 {
			return false
		}
		maxDist := 1
		if len([]rune(qt)) >= 6 {
			maxDist = 2
		}
		matched := false
		for _, cw := range candidateWords {
			if levenshtein(qt, cw) <= maxDist {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	return true
}

func levenshtein(a, b string) int {
	ra := []rune(a)
	rb := []rune(b)
	la, lb := len(ra), len(rb)
	if la == 0 {
		return lb
	}
	if lb == 0 {
		return la
	}
	if la-lb > 3 || lb-la > 3 {
		return 99
	}
	prev := make([]int, lb+1)
	curr := make([]int, lb+1)
	for j := 0; j <= lb; j++ {
		prev[j] = j
	}
	for i := 1; i <= la; i++ {
		curr[0] = i
		for j := 1; j <= lb; j++ {
			cost := 1
			if ra[i-1] == rb[j-1] {
				cost = 0
			}
			del := prev[j] + 1
			ins := curr[j-1] + 1
			sub := prev[j-1] + cost
			m := del
			if ins < m {
				m = ins
			}
			if sub < m {
				m = sub
			}
			curr[j] = m
		}
		prev, curr = curr, prev
	}
	return prev[lb]
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}
