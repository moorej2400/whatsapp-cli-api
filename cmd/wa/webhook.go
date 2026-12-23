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
                 [--auto-priority-ttl 24h|off] [--priority-idle-expiry 7d|off]
  wa webhook priority <chat> [--ttl 15m]    always-instant (optional temporary TTL; manual)
  wa webhook ignore <chat>                  never alert for this chat
  wa webhook clear <chat>                   remove per-chat rule (revert to global)
  wa webhook list                           list per-chat rules
  wa webhook cleanup                        prune expired + idle auto-priority rules

Default mode is instant. Batching is opt-in via --mode batched.
Own-sent messages, reactions, and stickers never trigger alerts by default.

Auto-priority: when you send in a chat (wa send or from your phone), that chat is
temporarily promoted to instant delivery for webhook.auto_priority_ttl (default 24h;
set to off/0 to disable). TTL refreshes on each subsequent send. Permanent/manual
priority and ignore rules are never overridden; a manual temp priority with a longer
remaining TTL is not shortened. Pending batched messages for the chat are flushed
immediately on promotion.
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
	case "cleanup":
		cmdWebhookCleanup(rest)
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
			"auto_priority_ttl":       push.FormatOptionalDuration(store.DefaultAutoPriorityTTL),
			"priority_idle_expiry":    push.FormatOptionalDuration(store.DefaultPriorityIdleExpiry),
			"noise_filter":            []string{"message.sent", "message.reaction", "sticker"},
			"noise_filter_note":       "own-sent messages, reactions, and stickers are suppressed unless the exact event type is listed in GROKBOT_PUSH_EVENTS",
			"auto_priority_note":      "sending in a chat (CLI or phone) auto-promotes it to temporary priority; TTL refreshes on each send; set auto_priority_ttl=off to disable",
		},
	}
	if o.jsonOut {
		printJSON(payload)
		return
	}
	fmt.Printf("webhook delivery: mode=%s batch_interval=%s auto_priority_ttl=%s priority_idle_expiry=%s\n",
		settings.Mode, settings.BatchInterval, settings.AutoPriorityTTL, settings.PriorityIdleExpiry)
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
	autoTTL := firstFlag(o, "auto-priority-ttl", "auto_priority_ttl")
	idleExp := firstFlag(o, "priority-idle-expiry", "priority_idle_expiry")
	if mode == "" && interval == "" && autoTTL == "" && idleExp == "" {
		fatalf("usage: wa webhook set --mode instant|batched [--interval 30m] [--auto-priority-ttl 24h|off] [--priority-idle-expiry 7d|off]")
	}
	db := openDB()
	defer db.Close()
	settings, err := db.SetWebhookSettings(mode, interval, autoTTL, idleExp)
	must(err)
	out(o, settings, fmt.Sprintf("webhook delivery: mode=%s batch_interval=%s auto_priority_ttl=%s priority_idle_expiry=%s",
		settings.Mode, settings.BatchInterval, settings.AutoPriorityTTL, settings.PriorityIdleExpiry))
}

func firstFlag(o opts, names ...string) string {
	for _, n := range names {
		if v := strings.TrimSpace(o.flags[n]); v != "" {
			return v
		}
	}
	return ""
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
		fmt.Printf("priority (temporary %s, manual): %s <%s>\n", push.FormatDuration(ttl), c.Name, c.JID)
	} else {
		fmt.Printf("priority (permanent, manual): %s <%s>\n", c.Name, c.JID)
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

func cmdWebhookCleanup(o opts) {
	db := openDB()
	defer db.Close()
	res, err := db.CleanupWebhookRules()
	must(err)
	payload := map[string]any{
		"expired_removed": res.ExpiredRemoved,
		"idle_removed":    res.IdleRemoved,
		"total":           res.Total(),
	}
	if o.jsonOut {
		printJSON(payload)
		return
	}
	fmt.Printf("webhook cleanup: removed %d rule(s) (expired=%d idle=%d)\n",
		res.Total(), res.ExpiredRemoved, res.IdleRemoved)
}

func printWebhookRule(r store.WebhookChatRule) {
	name := r.ChatName
	if name == "" {
		name = r.ChatJID
	}
	src := r.Source
	if src == "" {
		src = store.WebhookSourceManual
	}
	extra := ""
	switch {
	case r.Rule == store.WebhookRulePriority && r.ExpiresAt != nil:
		extra = fmt.Sprintf(" expires_in=%s source=%s", orDash(r.ExpiresIn), src)
	case r.Rule == store.WebhookRulePriority:
		extra = fmt.Sprintf(" permanent source=%s", src)
	default:
		extra = fmt.Sprintf(" source=%s", src)
	}
	fmt.Printf("  %-8s  %s <%s>%s\n", r.Rule, name, r.ChatJID, extra)
}
