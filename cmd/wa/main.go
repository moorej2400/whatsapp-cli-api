// Command wa: local WhatsApp CLI + daemon (whatsmeow companion device).
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"whatsapp-tool/internal/config"
	"whatsapp-tool/internal/daemon"
	"whatsapp-tool/internal/store"
)

const usage = `wa - local WhatsApp CLI (linked companion device)

Read (straight from SQLite, works even if daemon is down):
  wa status                               daemon/link/sync state + DB counts
  wa chats [--limit N] [--unread]         recent chats (default 30)
  wa read <chat> [--limit N] [--before TS] messages, oldest->newest (default 40)
  wa search <text> [--chat X] [--limit N] full-text-ish search of message bodies
  wa contacts <query> [--limit N]         find contacts by name / phone / JID

Via daemon (unix socket ~/.config/whatsapp/daemon.sock):
  wa media <message-id> [--chat X]        download media on demand, prints file path
  wa send <chat> <text...> [--reply-to ID] [--dry-run]
  wa send-file <chat> <path> [--caption TEXT] [--reply-to ID] [--dry-run]
  wa mark-read <chat>
  wa link [--timeout SEC] [--wait]        start pairing; QR PNG at /workspace/whatsapp/link-qr.png
  wa refresh                              re-pull contacts + groups from server
  wa push-test                            send a synthetic push.test event to the webhook target(s); prints HTTP status
  wa webhook status|set|priority|ignore|clear|list|cleanup
                                          SQLite webhook routing (instant/batched, priority, ignore, auto-priority)

Daemon control:
  wa daemon start|stop|restart|status|run|logs

Global: --json for machine-readable output.
<chat> may be a name (fuzzy), phone number, or JID. Ambiguous matches are listed, never guessed.
--before accepts unix seconds or "YYYY-MM-DD[ HH:MM]" (America/New_York).
`

type opts struct {
	pos     []string
	flags   map[string]string
	bools   map[string]bool
	jsonOut bool
}

var boolFlags = map[string]bool{"unread": true, "json": true, "wait": true, "dry-run": true, "help": true, "h": true}

func parseArgs(args []string) opts {
	o := opts{flags: map[string]string{}, bools: map[string]bool{}}
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			o.pos = append(o.pos, args[i+1:]...)
			break
		}
		if strings.HasPrefix(a, "-") && len(a) > 1 && !isNumberish(a) {
			name := strings.TrimLeft(a, "-")
			val := ""
			hasVal := false
			if k, v, ok := strings.Cut(name, "="); ok {
				name, val, hasVal = k, v, true
			}
			if boolFlags[name] {
				o.bools[name] = true
				continue
			}
			if !hasVal && i+1 < len(args) {
				i++
				val = args[i]
			}
			o.flags[name] = val
			continue
		}
		o.pos = append(o.pos, a)
	}
	o.jsonOut = o.bools["json"]
	return o
}

func isNumberish(s string) bool {
	// allow "+15551234567" style positional; "-" prefixed numbers are rare, treat "-5" as flag-free
	_, err := strconv.ParseFloat(s, 64)
	return err == nil
}

func (o opts) intFlag(name string, def int) int {
	if v, ok := o.flags[name]; ok {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
		fatalf("--%s needs a positive integer", name)
	}
	return def
}

func fatalf(f string, a ...any) {
	fmt.Fprintf(os.Stderr, "wa: "+f+"\n", a...)
	os.Exit(1)
}

func printJSON(v any) {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
}

func main() {
	if len(os.Args) < 2 {
		fmt.Print(usage)
		os.Exit(2)
	}
	cmd := os.Args[1]
	o := parseArgs(os.Args[2:])
	if o.bools["help"] || o.bools["h"] || cmd == "help" || cmd == "--help" || cmd == "-h" {
		fmt.Print(usage)
		return
	}
	switch cmd {
	case "status":
		cmdStatus(o)
	case "chats":
		cmdChats(o)
	case "read":
		cmdRead(o)
	case "search":
		cmdSearch(o)
	case "contacts":
		cmdContacts(o)
	case "media":
		cmdMedia(o)
	case "send":
		cmdSend(o)
	case "send-file":
		cmdSendFile(o)
	case "mark-read":
		cmdMarkRead(o)
	case "link":
		cmdLink(o)
	case "refresh":
		var r map[string]any
		must(daemonCall("/refresh", map[string]any{}, &r, 15*time.Second, true))
		out(o, r, fmt.Sprint(r["result"]))
	case "push-test":
		// Sends a synthetic push.test event to every configured webhook target and prints the HTTP status
		// per target (target names only; URLs and secrets are never shown). Sends no WhatsApp message.
		var r map[string]any
		must(daemonCall("/push-test", map[string]any{}, &r, 30*time.Second, true))
		out(o, r, formatPushTest(r))
	case "webhook":
		cmdWebhook(o)
	case "daemon":
		cmdDaemon(o)
	case "__resolve": // debug helper: resolve a chat argument without side effects
		db := openDB()
		c := resolveOrDie(db, strings.Join(o.pos, " "), true, o)
		out(o, c, fmt.Sprintf("%s [%s] %s", c.Name, c.Kind, c.JID))
	default:
		fmt.Fprintf(os.Stderr, "wa: unknown command %q\n\n%s", cmd, usage)
		os.Exit(2)
	}
}

func must(err error) {
	if err != nil {
		fatalf("%v", err)
	}
}

func out(o opts, v any, text string) {
	if o.jsonOut {
		printJSON(v)
	} else {
		fmt.Println(text)
	}
}

func openDB() *store.DB {
	db, err := store.Open(config.DBPath)
	if err != nil {
		fatalf("open db: %v", err)
	}
	return db
}

func resolveOrDie(db *store.DB, q string, allowNewPhone bool, o opts) *store.ChatCandidate {
	c, err := db.ResolveChat(q, allowNewPhone)
	if err != nil {
		var amb *store.AmbiguousChatError
		if errors.As(err, &amb) && o.jsonOut {
			printJSON(map[string]any{"error": "ambiguous", "query": amb.Query, "candidates": amb.Candidates})
			os.Exit(3)
		}
		if errors.As(err, &amb) {
			fmt.Fprintln(os.Stderr, "wa: "+err.Error())
			os.Exit(3)
		}
		fatalf("%v", err)
	}
	return c
}

// ---------- read commands ----------

func cmdStatus(o opts) {
	db := openDB()
	defer db.Close()
	stats, _ := db.Stats()
	var st daemon.StatusResp
	derr := daemonCall("/status", nil, &st, 3*time.Second, false)
	wdPID := readPID(config.WatchdogPID)
	wdAlive := wdPID > 0 && pidAlive(wdPID)
	daemonPID := readPID(config.DaemonPIDPath)
	daemonAlive := daemonPID > 0 && pidAlive(daemonPID)
	res := map[string]any{"db": stats, "db_path": config.DBPath, "watchdog_pid": wdPID, "watchdog_running": wdAlive}
	if derr == nil {
		res["daemon"] = st
	} else {
		res["daemon_error"] = derr.Error()
		if isTimeoutErr(derr) && daemonAlive {
			res["daemon_unresponsive"] = true
			res["daemon_pid"] = daemonPID
		}
	}
	if o.jsonOut {
		printJSON(res)
		return
	}
	if derr != nil {
		if isTimeoutErr(derr) && daemonAlive {
			fmt.Printf("daemon: UNRESPONSIVE (pid %d; %v)\n", daemonPID, derr)
		} else {
			fmt.Printf("daemon: NOT RUNNING (%v)\n", derr)
		}
	} else {
		acct := st.Account
		if st.PushName != "" {
			acct += " (" + st.PushName + ")"
		}
		uptimeStr := st.Uptime
		if st.HostSuspendCount > 0 && st.WallUptime != "" && st.WallUptime != st.Uptime {
			uptimeStr = fmt.Sprintf("%s (wall %s)", st.Uptime, st.WallUptime)
		}
		fmt.Printf("daemon: pid %d up %s | state %s | linked=%v connected=%v logged_in=%v\n", st.PID, uptimeStr, st.State, st.Linked, st.Connected, st.LoggedIn)
		if acct != "" {
			fmt.Printf("account: %s\n", acct)
		}
		fmt.Printf("liveness: ok=%v keepalive_age=%ds (last %s) last_event=%s\n",
			st.LivenessOK, st.KeepAliveAgeSec, orDash(st.LastKeepAliveOK), orDash(st.LastEventAt))
		if st.HostSuspendCount > 0 {
			fmt.Printf("host suspend: %d detected (last %s, gap %s) — host/VM pause, not a daemon stall\n",
				st.HostSuspendCount, orDash(st.LastHostSuspendAt), orDash(st.LastHostSuspendGap))
		}
		if st.Pairing {
			fmt.Printf("pairing: QR #%d at %s (updated %s, gives up %s)\n", st.QRCount, orDash(st.QRPath), orDash(st.QRUpdated), st.PairDeadline)
		}
		if st.LastError != "" {
			fmt.Printf("last error: %s\n", st.LastError)
		}
		fmt.Printf("history sync: %d chunks, %d msgs (last %s)\n", st.HistoryChunks, st.HistoryMessages, orDash(st.LastHistorySync))
	}
	fmt.Printf("watchdog: %s\n", map[bool]string{true: fmt.Sprintf("running (pid %d)", wdPID), false: "not running"}[wdAlive])
	fmt.Printf("db: %d chats, %d messages, %d contacts, %d groups (%s)\n", stats.Chats, stats.Messages, stats.Contacts, stats.Groups, config.DBPath)
}

func orDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

func cmdChats(o opts) {
	db := openDB()
	defer db.Close()
	chats, err := db.ListChats(o.intFlag("limit", 30), o.bools["unread"])
	must(err)
	if o.jsonOut {
		printJSON(chats)
		return
	}
	if len(chats) == 0 {
		fmt.Println("(no chats)")
		return
	}
	for _, c := range chats {
		unread := ""
		if c.UnreadCount > 0 {
			unread = fmt.Sprintf(" [%d unread]", c.UnreadCount)
		}
		kind := ""
		if c.Kind != "dm" && c.Kind != "" {
			kind = " (" + c.Kind + ")"
		}
		prev := oneLine(c.LastMsgText, 70)
		if c.LastMsgSender != "" && prev != "" {
			prev = c.LastMsgSender + ": " + prev
		}
		fmt.Printf("%s  %s%s%s  <%s>\n    %s\n", c.LastMsgTime, c.Name, kind, unread, c.JID, prev)
	}
}

func parseBefore(s string) int64 {
	if s == "" {
		return 0
	}
	if n, err := strconv.ParseInt(s, 10, 64); err == nil {
		return n
	}
	for _, layout := range []string{"2006-01-02 15:04:05", "2006-01-02 15:04", "2006-01-02T15:04", "2006-01-02"} {
		if t, err := time.ParseInLocation(layout, s, config.DisplayLocation()); err == nil {
			return t.Unix()
		}
	}
	fatalf("cannot parse --before %q (use unix seconds or YYYY-MM-DD[ HH:MM])", s)
	return 0
}

func cmdRead(o opts) {
	if len(o.pos) == 0 {
		fatalf("usage: wa read <chat> [--limit N] [--before TS]")
	}
	db := openDB()
	defer db.Close()
	c := resolveOrDie(db, strings.Join(o.pos, " "), false, o)
	msgs, err := db.ReadMessages(c.JID, o.intFlag("limit", 40), parseBefore(o.flags["before"]))
	must(err)
	if o.jsonOut {
		printJSON(map[string]any{"chat": c, "messages": msgs})
		return
	}
	fmt.Printf("== %s [%s] <%s> — %d messages (times America/New_York)\n", c.Name, c.Kind, c.JID, len(msgs))
	if len(msgs) > 0 {
		fmt.Printf("   (older: wa read %q --before %d)\n", c.JID, msgs[0].Timestamp)
	}
	for _, m := range msgs {
		printMessage(m, false)
	}
}

func printMessage(m store.MessageRecord, withChat bool) {
	sender := m.SenderName
	if m.IsFromMe {
		sender = "me"
	}
	if sender == "" {
		sender = m.SenderJID
	}
	where := ""
	if withChat {
		where = " in " + orDash(m.ChatName)
	}
	flags := ""
	if m.IsEdited {
		flags += " (edited)"
	}
	fmt.Printf("[%s] %s%s  #%s%s\n", m.TimeLocal, sender, where, m.ID, flags)
	if m.QuotedID != "" {
		qs := m.QuotedSender
		if qs == "" {
			qs = "?"
		}
		fmt.Printf("    ↳ reply to #%s %s: %s\n", m.QuotedID, qs, oneLine(m.QuotedText, 80))
	}
	if m.IsRevoked {
		fmt.Println("    (message deleted)")
	} else {
		if m.MediaType != "" {
			info := m.MediaType
			if m.MediaFilename != "" {
				info += " " + m.MediaFilename
			}
			if m.MediaSize > 0 {
				info += " " + humanBytes(m.MediaSize)
			}
			if m.MediaPath != "" {
				info += " -> " + m.MediaPath
			} else if m.HasMedia {
				info += fmt.Sprintf(" (wa media %s)", m.ID)
			}
			fmt.Printf("    [%s]\n", info)
		}
		if m.Text != "" {
			for _, line := range strings.Split(m.Text, "\n") {
				fmt.Printf("    %s\n", line)
			}
		}
	}
	if len(m.Reactions) > 0 {
		var parts []string
		for _, r := range m.Reactions {
			n := r.SenderName
			if n == "" {
				n = r.SenderJID
			}
			parts = append(parts, r.Emoji+" "+n)
		}
		fmt.Printf("    reactions: %s\n", strings.Join(parts, ", "))
	}
}

func humanBytes(n int64) string {
	switch {
	case n >= 1<<20:
		return fmt.Sprintf("%.1fMB", float64(n)/(1<<20))
	case n >= 1<<10:
		return fmt.Sprintf("%.0fKB", float64(n)/(1<<10))
	}
	return fmt.Sprintf("%dB", n)
}

func oneLine(s string, max int) string {
	s = strings.Join(strings.Fields(s), " ")
	r := []rune(s)
	if len(r) > max {
		return string(r[:max-1]) + "…"
	}
	return s
}

func cmdSearch(o opts) {
	if len(o.pos) == 0 {
		fatalf("usage: wa search <text> [--chat X] [--limit N]")
	}
	db := openDB()
	defer db.Close()
	chatJID := ""
	if ch := o.flags["chat"]; ch != "" {
		chatJID = resolveOrDie(db, ch, false, o).JID
	}
	msgs, err := db.SearchMessages(strings.Join(o.pos, " "), chatJID, o.intFlag("limit", 30))
	must(err)
	if o.jsonOut {
		printJSON(msgs)
		return
	}
	if len(msgs) == 0 {
		fmt.Println("(no matches)")
		return
	}
	for _, m := range msgs {
		printMessage(m, true)
	}
}

func cmdContacts(o opts) {
	db := openDB()
	defer db.Close()
	cs, err := db.SearchContacts(strings.Join(o.pos, " "), o.intFlag("limit", 25))
	must(err)
	if o.jsonOut {
		printJSON(cs)
		return
	}
	if len(cs) == 0 {
		fmt.Println("(no contacts)")
		return
	}
	for _, c := range cs {
		extra := []string{}
		if c.PushName != "" && c.PushName != c.DisplayName {
			extra = append(extra, "~"+c.PushName)
		}
		if c.BusinessName != "" && c.BusinessName != c.DisplayName {
			extra = append(extra, "biz:"+c.BusinessName)
		}
		phone := ""
		if c.Phone != "" {
			phone = " +" + c.Phone
		}
		fmt.Printf("%s%s  <%s> %s\n", c.DisplayName, phone, c.JID, strings.Join(extra, " "))
	}
}

// ---------- daemon-backed commands ----------

func cmdMedia(o opts) {
	if len(o.pos) != 1 {
		fatalf("usage: wa media <message-id> [--chat X]")
	}
	chat := ""
	if ch := o.flags["chat"]; ch != "" {
		db := openDB()
		chat = resolveOrDie(db, ch, false, o).JID
		db.Close()
	}
	var r map[string]any
	must(daemonCall("/media", map[string]any{"id": o.pos[0], "chat": chat}, &r, 4*time.Minute, true))
	out(o, r, fmt.Sprint(r["path"]))
}

func cmdSend(o opts) {
	if len(o.pos) < 2 {
		fatalf("usage: wa send <chat> <text...> [--reply-to ID] [--dry-run]")
	}
	db := openDB()
	c := resolveOrDie(db, o.pos[0], true, o)
	db.Close()
	text := strings.Join(o.pos[1:], " ")
	if text == "-" {
		b, _ := io.ReadAll(os.Stdin)
		text = strings.TrimRight(string(b), "\n")
	}
	req := map[string]any{"chat": c.JID, "text": text, "reply_to": o.flags["reply-to"]}
	if o.bools["dry-run"] {
		out(o, map[string]any{"dry_run": true, "target": c, "request": req}, fmt.Sprintf("DRY RUN: would send to %s [%s] <%s>%s:\n%s", c.Name, c.Kind, c.JID, replyNote(o), text))
		return
	}
	var r map[string]any
	// Bound well above daemon SendTimeout (25s) so the CLI surfaces the daemon's clear error.
	must(daemonCall("/send", req, &r, 35*time.Second, true))
	out(o, r, fmt.Sprintf("sent #%v to %s <%s>", r["id"], c.Name, c.JID))
}

func replyNote(o opts) string {
	if id := o.flags["reply-to"]; id != "" {
		return " (reply to #" + id + ")"
	}
	return ""
}

func cmdSendFile(o opts) {
	if len(o.pos) != 2 {
		fatalf("usage: wa send-file <chat> <path> [--caption TEXT] [--reply-to ID] [--dry-run]")
	}
	path, err := filepath.Abs(o.pos[1])
	must(err)
	st, err := os.Stat(path)
	if err != nil || st.IsDir() {
		fatalf("not a readable file: %s", path)
	}
	db := openDB()
	c := resolveOrDie(db, o.pos[0], true, o)
	db.Close()
	req := map[string]any{"chat": c.JID, "path": path, "caption": o.flags["caption"], "reply_to": o.flags["reply-to"]}
	if o.bools["dry-run"] {
		data, _ := os.ReadFile(path)
		kind, mime := daemon.ClassifyFile(path, data)
		out(o, map[string]any{"dry_run": true, "target": c, "request": req, "kind": kind, "mime": mime},
			fmt.Sprintf("DRY RUN: would send %s (%s, %s, %s) to %s [%s] <%s>%s", path, kind, mime, humanBytes(st.Size()), c.Name, c.Kind, c.JID, replyNote(o)))
		return
	}
	var r map[string]any
	must(daemonCall("/send-file", req, &r, 6*time.Minute, true))
	out(o, r, fmt.Sprintf("sent %v #%v to %s <%s>", r["kind"], r["id"], c.Name, c.JID))
}

func cmdMarkRead(o opts) {
	if len(o.pos) == 0 {
		fatalf("usage: wa mark-read <chat>")
	}
	db := openDB()
	c := resolveOrDie(db, strings.Join(o.pos, " "), false, o)
	db.Close()
	var r map[string]any
	must(daemonCall("/mark-read", map[string]any{"chat": c.JID}, &r, 90*time.Second, true))
	out(o, r, fmt.Sprintf("marked %v message(s) read in %s", r["marked"], c.Name))
}

func cmdLink(o opts) {
	timeout := o.intFlag("timeout", 600)
	var r struct {
		Result string             `json:"result"`
		Status daemon.StatusResp `json:"status"`
	}
	must(daemonCall("/link", map[string]any{"timeout_sec": timeout}, &r, 20*time.Second, true))
	if r.Result == "already_linked" {
		out(o, r, fmt.Sprintf("already linked as %s. To re-link: unlink 'wa CLI' on the phone (daemon auto-resets), then `wa link`.", r.Status.Account))
		return
	}
	// wait for first QR
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(config.QRPNGPath); err == nil {
			break
		}
		time.Sleep(300 * time.Millisecond)
	}
	if _, err := os.Stat(config.QRPNGPath); err != nil {
		st, _ := os.ReadFile(daemon.LinkStatusPath)
		fatalf("no QR produced within 30s. status: %s (see %s)", strings.TrimSpace(string(st)), config.LogPath)
	}
	var st daemon.StatusResp
	_ = daemonCall("/status", nil, &st, 3*time.Second, false)
	msg := fmt.Sprintf(`QR ready: %s
  - Phone: WhatsApp > Settings > Linked devices > Link a device, scan the PNG.
  - The daemon rewrites the PNG on every rotation (~20s) until linked or %s (%ds window).
  - Live status: %s   |   wa status
  - If it times out: run "wa link" again.`, config.QRPNGPath, orDash(st.PairDeadline), timeout, daemon.LinkStatusPath)
	if !o.bools["wait"] {
		out(o, map[string]any{"result": r.Result, "qr_path": config.QRPNGPath, "status": st}, msg)
		return
	}
	if !o.jsonOut {
		fmt.Println(msg)
		fmt.Println("waiting for scan...")
	}
	for {
		time.Sleep(2 * time.Second)
		if err := daemonCall("/status", nil, &st, 3*time.Second, false); err != nil {
			continue
		}
		if st.Linked {
			out(o, st, "LINKED as "+st.Account+"; history sync running (watch `wa status`).")
			return
		}
		if !st.Pairing {
			fatalf("pairing ended without link: %s; re-run `wa link`", st.LastError)
		}
	}
}

// ---------- daemon transport ----------

func httpClient(timeout time.Duration) *http.Client {
	return &http.Client{
		Timeout: timeout,
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				var d net.Dialer
				return d.DialContext(ctx, "unix", config.SocketPath)
			},
		},
	}
}

func daemonCall(path string, body any, outV any, timeout time.Duration, autostart bool) error {
	err := daemonCallOnce(path, body, outV, timeout)
	if err == nil || !autostart || !isConnErr(err) {
		return err
	}
	fmt.Fprintln(os.Stderr, "wa: daemon not reachable, starting it...")
	if serr := startWatchdog(); serr != nil {
		return fmt.Errorf("start daemon: %w", serr)
	}
	if werr := waitSocket(20 * time.Second); werr != nil {
		return fmt.Errorf("daemon did not come up (see %s): %w", config.LogPath, werr)
	}
	return daemonCallOnce(path, body, outV, timeout)
}

type connErr struct{ error }

func isConnErr(err error) bool {
	var c connErr
	return errors.As(err, &c)
}

// isTimeoutErr reports whether err is (or wraps) a client/context deadline — used to
// distinguish a live-but-wedged daemon from one that is simply not running.
func isTimeoutErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, os.ErrDeadlineExceeded) {
		return true
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "timeout") || strings.Contains(msg, "deadline exceeded")
}

func daemonCallOnce(path string, body any, outV any, timeout time.Duration) error {
	cl := httpClient(timeout)
	var resp *http.Response
	var err error
	if body == nil {
		resp, err = cl.Get("http://wa" + path)
	} else {
		b, _ := json.Marshal(body)
		resp, err = cl.Post("http://wa"+path, "application/json", bytes.NewReader(b))
	}
	if err != nil {
		var ne *net.OpError
		if errors.As(err, &ne) || errors.Is(err, syscall.ENOENT) || errors.Is(err, syscall.ECONNREFUSED) {
			return connErr{fmt.Errorf("daemon socket %s: %w", config.SocketPath, err)}
		}
		return err
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 {
		var e struct {
			Error string `json:"error"`
		}
		if json.Unmarshal(data, &e) == nil && e.Error != "" {
			return errors.New(e.Error)
		}
		return fmt.Errorf("daemon HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(data)))
	}
	if outV != nil {
		return json.Unmarshal(data, outV)
	}
	return nil
}

func waitSocket(max time.Duration) error {
	deadline := time.Now().Add(max)
	var last error
	for time.Now().Before(deadline) {
		var st daemon.StatusResp
		if last = daemonCallOnce("/status", nil, &st, 2*time.Second); last == nil {
			return nil
		}
		time.Sleep(300 * time.Millisecond)
	}
	return last
}

func readPID(p string) int {
	b, err := os.ReadFile(p)
	if err != nil {
		return 0
	}
	n, _ := strconv.Atoi(strings.TrimSpace(string(b)))
	return n
}

func pidAlive(pid int) bool {
	return syscall.Kill(pid, 0) == nil
}

func startWatchdog() error {
	_ = os.Remove(config.StopSentinel)
	if pid := readPID(config.WatchdogPID); pid > 0 && pidAlive(pid) {
		return nil
	}
	logf, err := os.OpenFile(config.LogPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer logf.Close()
	cmd := exec.Command("/bin/bash", config.WatchdogScript)
	cmd.Stdout, cmd.Stderr = logf, logf
	cmd.Stdin = nil
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	cmd.Env = append(os.Environ(), "WA_BIN="+config.BinaryPath)
	if err := cmd.Start(); err != nil {
		return err
	}
	return cmd.Process.Release()
}

func cmdDaemon(o opts) {
	sub := "status"
	if len(o.pos) > 0 {
		sub = o.pos[0]
	}
	switch sub {
	case "run":
		if err := daemon.Run(); err != nil {
			fatalf("daemon: %v", err)
		}
	case "start":
		must(startWatchdog())
		must(waitSocket(20 * time.Second))
		fmt.Println("daemon running; log:", config.LogPath)
	case "stop":
		stopAll()
		fmt.Println("daemon + watchdog stopped (auto-start re-enabled on next wa command that needs it)")
	case "restart":
		stopAll()
		must(startWatchdog())
		must(waitSocket(20 * time.Second))
		fmt.Println("daemon restarted")
	case "status":
		cmdStatus(o)
	case "logs":
		b, _ := exec.Command("tail", "-n", "60", config.LogPath).CombinedOutput()
		os.Stdout.Write(b)
	default:
		fatalf("usage: wa daemon start|stop|restart|status|run|logs")
	}
}

func stopAll() {
	_ = os.WriteFile(config.StopSentinel, []byte("stop\n"), 0600)
	if pid := readPID(config.WatchdogPID); pid > 0 && pidAlive(pid) {
		_ = syscall.Kill(pid, syscall.SIGTERM)
	}
	if pid := readPID(config.DaemonPIDPath); pid > 0 && pidAlive(pid) {
		_ = syscall.Kill(pid, syscall.SIGTERM)
		for i := 0; i < 50 && pidAlive(pid); i++ {
			time.Sleep(100 * time.Millisecond)
		}
	}
	_ = os.Remove(config.StopSentinel)
}

func formatPushTest(r map[string]any) string {
	res, _ := r["results"].([]any)
	if len(res) == 0 {
		return "no webhook targets configured"
	}
	var b strings.Builder
	for _, x := range res {
		m, _ := x.(map[string]any)
		fmt.Fprintf(&b, "target=%v http=%v ok=%v", m["target"], m["status"], m["ok"])
		if e, _ := m["error"].(string); e != "" {
			fmt.Fprintf(&b, " error=%s", e)
		}
		b.WriteString("\n")
	}
	return strings.TrimRight(b.String(), "\n")
}
