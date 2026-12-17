package main

import (
	"fmt"
	"strings"
	"time"

	"whatsapp-tool/internal/push"
	"whatsapp-tool/internal/store"
)

const webhookUsage = `wa webhook — SQLite-backed webhook routing (reads/writes wa.db; no daemon needed)

  wa webhook status                         show global mode + per-chat rules
  wa webhook set --mode instant|batched [--interval 30m]
  wa webhook priority <chat> [--ttl 15m]    always-instant (optional temporary TTL)
  wa webhook ignore <chat>                  never alert for this chat
  wa webhook clear <chat>                   remove per-chat rule (revert to global)
  wa webhook list                           list per-chat rules

Default mode is instant. Batching is opt-in via --mode batched.
Own-sent messages, reactions, and stickers never trigger alerts by default.
`

func cmdWebhook(o opts) {
	if len(o.pos) == 0 {
		cmdWebhookStatus(o)
		return
	}
	sub := o.pos[0]
	rest := opts{pos: o.pos[1:], flags: o.flags, bools: o.bools, jsonOut: o.jsonOut}
	switch sub {
	case "status", "show":
		cmdWebhookStatus(rest)
	case "set":
		cmdWebhookSet(rest)
	case "priority":
		cmdWebhookPriority(rest)
	case "ignore":
		cmdWebhookIgnore(rest)
	case "clear", "reset":
		cmdWebhookClear(rest)
	case "list":
		cmdWebhookList(rest)
	case "help", "-h", "--help":
		fmt.Print(webhookUsage)
	default:
		fatalf("unknown webhook subcommand %q\n\n%s", sub, webhookUsage)
	}
}

func cmdWebhookStatus(o opts) {
	db := openDB()
	defer db.Close()
	settings, err := db.GetWebhookSettings()
	must(err)
	rules, err := db.ListWebhookChatRules()
	must(err)
	if rules == nil {
		rules = []store.WebhookChatRule{}
	}
	payload := map[string]any{
		"settings": settings,
		"rules":    rules,
		"defaults": map[string]any{
			"mode":                    store.WebhookModeInstant,
			"batch_interval":          push.FormatDuration(store.DefaultBatchInterval),
			"noise_filter":            []string{"message.sent", "message.reaction", "sticker"},
			"noise_filter_note":       "own-sent messages, reactions, and stickers are suppressed unless the exact event type is listed in GROKBOT_PUSH_EVENTS",
		},
	}
	if o.jsonOut {
		printJSON(payload)
		return
	}
	fmt.Printf("webhook delivery: mode=%s batch_interval=%s\n", settings.Mode, settings.BatchInterval)
	fmt.Printf("noise filter (default): suppress own-sent, reactions, stickers\n")
	if len(rules) == 0 {
		fmt.Println("per-chat rules: (none — all chats use global mode)")
		return
	}
	fmt.Printf("per-chat rules (%d):\n", len(rules))
	for _, r := range rules {
		printWebhookRule(r)
	}
}

func cmdWebhookSet(o opts) {
	mode := strings.TrimSpace(o.flags["mode"])
	interval := strings.TrimSpace(o.flags["interval"])
	if mode == "" && interval == "" {
		fatalf("usage: wa webhook set --mode instant|batched [--interval 30m]")
	}
	db := openDB()
	defer db.Close()
	settings, err := db.SetWebhookSettings(mode, interval)
	must(err)
	out(o, settings, fmt.Sprintf("webhook delivery: mode=%s batch_interval=%s", settings.Mode, settings.BatchInterval))
}

func cmdWebhookPriority(o opts) {
	if len(o.pos) == 0 {
		fatalf("usage: wa webhook priority <chat> [--ttl 15m]")
	}
	db := openDB()
	defer db.Close()
	c := resolveOrDie(db, strings.Join(o.pos, " "), false, o)
	var ttl time.Duration
	if raw := strings.TrimSpace(o.flags["ttl"]); raw != "" {
		d, err := push.ParseDuration(raw)
		must(err)
		ttl = d
	}
	rule, err := db.SetWebhookPriority(c.JID, ttl)
	must(err)
	if o.jsonOut {
		printJSON(map[string]any{"chat": c, "rule": rule})
		return
	}
	if ttl > 0 {
		fmt.Printf("priority (temporary %s): %s <%s>\n", push.FormatDuration(ttl), c.Name, c.JID)
	} else {
		fmt.Printf("priority (permanent): %s <%s>\n", c.Name, c.JID)
	}
}

func cmdWebhookIgnore(o opts) {
	if len(o.pos) == 0 {
		fatalf("usage: wa webhook ignore <chat>")
	}
	db := openDB()
	defer db.Close()
	c := resolveOrDie(db, strings.Join(o.pos, " "), false, o)
	rule, err := db.SetWebhookIgnore(c.JID)
	must(err)
	if o.jsonOut {
		printJSON(map[string]any{"chat": c, "rule": rule})
		return
	}
	fmt.Printf("ignored: %s <%s>\n", c.Name, c.JID)
}

func cmdWebhookClear(o opts) {
	if len(o.pos) == 0 {
		fatalf("usage: wa webhook clear <chat>")
	}
	db := openDB()
	defer db.Close()
	c := resolveOrDie(db, strings.Join(o.pos, " "), false, o)
	cleared, err := db.ClearWebhookChatRule(c.JID)
	must(err)
	payload := map[string]any{"chat": c, "cleared": cleared}
	if o.jsonOut {
		printJSON(payload)
		return
	}
	if cleared {
		fmt.Printf("cleared rule for %s <%s> (reverted to global mode)\n", c.Name, c.JID)
	} else {
		fmt.Printf("no rule to clear for %s <%s>\n", c.Name, c.JID)
	}
}

func cmdWebhookList(o opts) {
	db := openDB()
	defer db.Close()
	rules, err := db.ListWebhookChatRules()
	must(err)
	if rules == nil {
		rules = []store.WebhookChatRule{}
	}
	if o.jsonOut {
		printJSON(rules)
		return
	}
	if len(rules) == 0 {
		fmt.Println("(no per-chat webhook rules)")
		return
	}
	for _, r := range rules {
		printWebhookRule(r)
	}
}

func printWebhookRule(r store.WebhookChatRule) {
	name := r.ChatName
	if name == "" {
		name = r.ChatJID
	}
	extra := ""
	switch {
	case r.Rule == store.WebhookRulePriority && r.ExpiresAt != nil:
		extra = fmt.Sprintf(" expires_in=%s", orDash(r.ExpiresIn))
	case r.Rule == store.WebhookRulePriority:
		extra = " permanent"
	}
	fmt.Printf("  %-8s  %s <%s>%s\n", r.Rule, name, r.ChatJID, extra)
}
