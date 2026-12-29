# wa — WhatsApp CLI + background daemon (Go, whatsmeow)

A small local tool that lets scripts and AI agents **read and send WhatsApp messages from the command line**.
A background daemon links to your WhatsApp account as a companion ("linked device", like WhatsApp Web) using the
unofficial [whatsmeow](https://github.com/tulir/whatsmeow) library, stores all messages in a local SQLite database, and
exposes a CLI (`wa`) for reading, searching and sending.

> **Disclaimer:** this uses an *unofficial* WhatsApp Web multi-device protocol implementation. It is not affiliated
> with or endorsed by WhatsApp/Meta. Automated use may violate WhatsApp's Terms of Service and can get an account
> restricted or banned. **Use at your own risk**, and only with your own account and with the consent of the people you message.

## How it works

```
 wa read / search / chats / contacts ──► SQLite (wa.db, WAL)        (direct read, no daemon needed)
 wa send / send-file / media / link  ──► unix socket ──► daemon ──► WhatsApp (whatsmeow)
 scripts/watchdog.sh keeps the daemon running (restart with backoff)
```

* Reads come straight from the local SQLite DB (fast, offline).
* Sends, media downloads, mark-read and linking go through the daemon over an owner-only unix socket.
* Session/auth keys live in a separate 0700 config dir (`session.db`), never in the message DB.
* WhatsApp's mixed `@lid` / `@s.whatsapp.net` identifiers are unified into phone-number JIDs.

## Commands

Add `--json` to any command for machine-readable output.

```
wa status
wa chats [--limit N] [--unread]
wa read <chat> [--limit N] [--before TS|"YYYY-MM-DD HH:MM"]
wa search <text> [--chat X] [--limit N]
wa contacts <query>
wa media <message-id> [--chat X]                      # downloads on demand, prints local file path
wa send <chat> <text...> [--reply-to ID] [--dry-run]  # text "-" reads stdin
wa send-file <chat> <path> [--caption T] [--reply-to ID] [--dry-run]
wa mark-read <chat>
wa link [--timeout SEC] [--wait]                      # start pairing, writes QR PNG
wa refresh                                            # re-pull contacts + groups
wa daemon start|stop|restart|status|logs|run
wa push-test                                          # send a synthetic push.test event to the webhook target(s), prints HTTP status
wa webhook status|set|priority|ignore|clear|list|cleanup  # SQLite webhook routing (instant/batched, priority, ignore, auto-priority)
```

`<chat>` can be a name (fuzzy match), a phone number in any format (e.g. `+1 555 123 4567`), or a JID such as
`1234567890@s.whatsapp.net` (person) or `120363000000000000@g.us` (group). An ambiguous name exits with code 3 and lists
candidates — it never guesses. `--dry-run` resolves the target without sending.
Message ids appear as `#ID` in `wa read`; use them with `--reply-to` and `wa media`.

## Build & setup

Requirements: Go (see `go.mod`), a C compiler (go-sqlite3 uses cgo), Linux/macOS.

```bash
git clone <this repo> && cd <this repo>
mkdir -p bin && CGO_ENABLED=1 go build -o bin/wa ./cmd/wa
go test ./internal/...            # optional; uses a temp DB, no network
```

### Paths

Paths are constants in `internal/config/config.go` (defaults assume a `/home/YOUR_USER/` layout:
tool dir `/home/YOUR_USER/tools/whatsapp`, session/socket dir `/home/YOUR_USER/.config/whatsapp`, QR output dir
`/workspace/whatsapp`). **Edit these constants (and the paths in `scripts/*.sh`) to match where you install it**, then rebuild.
The message DB path can be overridden with `WA_DB=/path/test.db` (testing, read commands only). Display timezone defaults
to `America/New_York` (`DefaultTimezone` in config.go). See `.env.example`.

### First-time pairing

1. `wa link` — the daemon starts pairing and writes a QR PNG (`QRPNGPath`), refreshed as it rotates.
2. On your phone: WhatsApp → Settings → Linked devices → Link a device → scan the QR.
3. History sync begins; `wa status` shows progress. If you unlink the device from the phone, the daemon wipes its session and waits for `wa link`.

Never commit or share the QR image, `session.db`, or `wa.db` — they grant access to your account / contain your messages.

### Keeping the daemon alive

`scripts/watchdog.sh` (flock single-instance) runs `wa daemon run` and restarts it on crash with backoff (2s→60s).
It probes `/status` every ~30s (after a startup grace) and treats consecutive failures — including HTTP 200 with
**stale keepalive age** / `liveness_ok=false` while `state=connected` — as a live-but-wedged daemon, then
SIGTERM/SIGKILL. Override with `WA_WATCHDOG_HEALTH_*`, `WA_WATCHDOG_STARTUP_GRACE`, `WA_WATCHDOG_MAX_KEEPALIVE_AGE`
(default 180s).

The daemon also:
* actively probes WhatsApp keepalive every health tick and tracks `last_keepalive_ok` / `keepalive_age_sec` on `/status`;
* treats a silent-dead connection (connected but no successful keepalive for ~3m) as a stall even when no timeout events arrive;
* detects wall-clock jumps (e.g. host/VM suspend-resume) within seconds, resets the connection, and tracks host suspends separately from connection stalls in `wa status`;
* bounds `wa send` (~25s) and counts send timeouts as a health signal that triggers recovery;
* exits non-zero if in-process recovery stays wedged so the watchdog can restart it.

`wa status` distinguishes **UNRESPONSIVE** (process alive, socket timed out) from **NOT RUNNING**, and surfaces liveness fields.
`scripts/ensure-daemon.sh` starts the watchdog if it is not running; call it from `~/.profile`/`~/.bashrc` or a cron/systemd unit.
`wa daemon stop` stops both. Any command that needs the daemon will auto-start it.

#### Host / VM suspend and real-time delivery

If you run `wa daemon` inside a cloud sandbox, container, or laptop VM that **suspends or snapshots the guest while idle**, no process inside the guest can execute while suspended. During a host pause, WhatsApp events cannot be received or pushed to webhooks in real time — they queue on WhatsApp's servers until the host wakes.

When the host resumes, `wa daemon` detects the wall-clock vs monotonic-clock jump (checked every ~5s), logs a `host suspend/resume detected` message, resets the stale WebSocket, and delivers any queued messages. `wa status` surfaces `host suspend: ...` and `up <mono> (wall <wall>)` separately from `last error` so host pauses are not mistaken for daemon stalls.

Code inside a guest VM cannot prevent the hypervisor from suspending an idle VM. For uninterrupted 24/7 real-time webhook delivery, run `wa daemon` on an always-on host that does not suspend on idle.

## Integrating from another agent (e.g. a Grok Bot)

The interface is just a CLI, so an agent with shell access can drive it:

1. **Call via Shell**, preferring `--json`: `wa read "Family chat" --limit 20 --json`, `wa search "invoice" --json`.
2. **Parse the output** (JSON) — message ids, sender, timestamp, text, media flags. Use `wa media <id>` to fetch attachments.
3. **Resolve first**: `wa send <chat> "text" --dry-run` confirms who the message would go to. Handle exit code 3 (ambiguous) by asking the human.
4. **Keep a human in the loop.** Draft the message, show it to the user (with a translation/preview if relevant), and only run `wa send` after explicit approval of the exact text and recipient.
5. **Verify before retrying a failed send.** A send can time out yet still be delivered. After any error, run `wa read <chat> --limit 5` and check whether your message is already there before retrying — otherwise you may send duplicates.
6. If sends keep failing with usync/"info query timed out" errors while `wa status` says connected, run `wa daemon restart` (then `wa daemon start` if it stays down) and verify with `wa read` before retrying.
7. For alerts, prefer the real-time webhook push below (no polling). Default delivery is instant incoming messages only; own-sent messages, reactions, and stickers are suppressed so bots do not loop on their own traffic. Without webhooks, poll `wa chats --unread --json` and compare against the last seen message id.

## Real-time webhook push (optional, opt-in)

Instead of polling `wa read` / `wa chats --unread`, the daemon can **push WhatsApp events to a webhook the moment they happen**
(for incoming messages by default; any event type if you ask). Nothing is sent unless a webhook target is configured.

### Noise filter (default)

To prevent loopback and noisy alerts, these are **suppressed by default** even when `GROKBOT_PUSH_EVENTS` is `*` or `message.*`:

* **Own sent messages** (`message.sent` / `from_me`)
* **Reactions** (`message.reaction`)
* **Stickers** (`message.received` with `media_type=sticker`)

Opt back in by listing the **exact** event name in `GROKBOT_PUSH_EVENTS` (e.g. `message.received,message.sent`). Stickers stay filtered unless `GROKBOT_PUSH_INCLUDE_STICKERS=true` (there is no separate sticker event type).

### SQLite webhook routing

Delivery mode and per-chat overrides live in `wa.db` (not the env file), so a bot or human can change them on demand without restarting secrets:

```
wa webhook status                         # global mode + rules (--json OK)
wa webhook set --mode instant             # default out of the box
wa webhook set --mode batched --interval 30m
wa webhook set --auto-priority-ttl 24h    # or off/0 to disable auto-promote on send
wa webhook set --priority-idle-expiry 7d  # prune idle auto-priority rules; off/0 disables
wa webhook priority <chat>                # always instant for this chat (manual)
wa webhook priority <chat> --ttl 15m      # temporary priority (manual; auto-expires)
wa webhook ignore <chat>                  # never alert for this chat
wa webhook clear <chat>                   # remove per-chat rule
wa webhook list
wa webhook cleanup                        # prune expired + idle auto-priority rules now
```

| Setting | Default | Meaning |
|---|---|---|
| Global mode | **instant** | Every non-ignored chat delivers qualifying incoming messages immediately. |
| Batch interval | `30m` (used when mode=`batched`) | Qualifying messages for non-priority chats accumulate and flush as one `message.batch` payload. Empty batches are never sent. |
| Auto-priority TTL | `24h` | When you send in a chat (`wa send` or from your phone), that chat is temporarily promoted to instant delivery. TTL **refreshes on each subsequent send**. Set to `off` / `0` to disable. Does not override `ignore`, permanent manual priority, or a manual temp priority that already has a longer expiry. On promotion, any pending batched messages for that chat are flushed immediately. Rules are tagged `source=auto` vs `source=manual` in `wa webhook list`. |
| Priority idle expiry | `7d` | Background (hourly) and `wa webhook cleanup` remove **auto** temporary priority rules with no activity for this window. Permanent rules are never idle-pruned. Set to `off` / `0` to disable. |
| Priority chats | none | Always instant, even when the global mode is batched. Temporary priority takes a `--ttl` / duration (`15m`, `1h`, `7d`, …) and reverts automatically when it expires. |
| Ignored chats | none | Never trigger webhook alerts for **any** chat-scoped event (messages, edits, receipts, presence, …), instant or batched. |

Only **qualifying** `message.received` events participate in instant/batch/priority routing (not own-sent, reactions, or stickers). Other enabled event types still deliver instantly when opted in via env, except they are still dropped for ignored chats.

### Configuration (webhook targets)

Webhook **URLs and secrets** are environment variables read by the daemon. Put them in a **gitignored, mode-600 env file** — the daemon loads
`~/.config/whatsapp/push.env` (path: `PushEnvPath` in `internal/config/config.go`, override with `GROKBOT_ENV_FILE`) on **every start**,
so watchdog and ensure-daemon restarts pick it up. Variables already set in the process environment win over the file.
Values are never logged.

| Env var | Meaning |
|---|---|
| `GROKBOT_WEBHOOK_URL` | http(s) URL of the receiver. Unset (and no targets file) = push disabled, nothing is sent. |
| `GROKBOT_WEBHOOK_SECRET` | Signing secret for that URL. **Required**; a URL without a secret is skipped (no unsigned events). |
| `GROKBOT_PUSH_TARGETS_FILE` | Optional JSON file for more targets, each with its own secret (keep it gitignored): `{"targets":[{"name":"a","url":"https://…","secret":"…","events":["message.*"]}]}`. `events` per target is optional and overrides `GROKBOT_PUSH_EVENTS`. |
| `GROKBOT_PUSH_EVENTS` | Comma list of event types, `*` for all, or prefixes like `message.*` / `receipt.*`. **Default: `message.received`.** Wildcards do not re-enable noisy types; list exact names to opt in. |
| `GROKBOT_PUSH_CHATS` / `GROKBOT_PUSH_EXCLUDE_CHATS` | Allow / deny list of chats (full JID or just the phone digits, e.g. `15551230001`). Deny wins. Empty allow = all chats. |
| `GROKBOT_PUSH_SENDERS` / `GROKBOT_PUSH_EXCLUDE_SENDERS` | Same, for the sender. |
| `GROKBOT_PUSH_COALESCE_SECONDS` | Receipts for the same chat+sender+type within this window are merged into one event (default 2). |
| `GROKBOT_PUSH_PRESENCE_MIN_SECONDS` | Minimum gap between identical presence events (default 10). |
| `GROKBOT_PUSH_INCLUDE_STICKERS` | `1` / `true` / `yes` / `on` to allow sticker `message.received` alerts. **Default: off.** |

Events with no chat/sender (e.g. `connection.state`) are not subject to the chat/sender lists.

### Event types

One envelope for everything: `event` names the type; type-specific fields sit at the top level next to the common ones.

| `event` | When | Type-specific fields |
|---|---|---|
| `message.received` *(default)* | incoming message (stickers suppressed by default) | `message_id`, `text`, `from_me`=false, `media_type`?, `quoted_message_id`? |
| `message.batch` | flushed batch of qualifying `message.received` (when mode=`batched`) | `count`, `messages`[] (each a full message envelope) |
| `message.sent` | message sent by your account (phone, other device, or the `wa` CLI); **noisy — exact opt-in** | same as above, `from_me`=true |
| `message.edited` | a message was edited | `message_id` (target), `text` (new), `from_me` |
| `message.revoked` | deleted for everyone | `message_id` (target), `from_me` |
| `message.reaction` | reaction added/removed; **noisy — exact opt-in** | `message_id` (target), `emoji` (empty = removed), `from_me` |
| `receipt.delivered` / `receipt.read` / `receipt.played` | delivery / read / view-once played | `message_ids`[], `count`, `from_me` (coalesced) |
| `presence.typing` | composing / paused in a chat | `state`, `media` (rate-limited) |
| `presence.update` | online / offline | `online`, `last_seen`? (rate-limited) |
| `group.subject` | group renamed | `subject` |
| `group.participants` | members joined / left / promoted / demoted | `action`, `participants`[] (one event per action) |
| `group.updated` | topic, locked, announce-only, disappearing timer, deleted | `changes`{} |
| `group.joined` | your account was added to / joined a group | `reason`, `group_type`, `participant_count` |
| `call.offer` / `call.accepted` / `call.rejected` / `call.terminated` | calls | `call_id`, `media`?, `reason`? |
| `connection.state` | daemon state changed (connecting, connected, disconnected, logged_out, …) | `state`, `previous_state`, `error`? |
| `push.test` | synthetic, from `wa push-test` (always sent; ignores filters) | `message` |

Common fields (when applicable): `event`, `event_id`, `timestamp` (ISO-8601 UTC), `chat_jid`, `chat_name`, `sender_jid`, `sender_name`, `is_group`.
Message events use a stable `event_id` (`<event>:<message id>`) so the same message is never pushed twice (e.g. a CLI send plus its echo).
History sync is never pushed. Receipts and presence are only available if WhatsApp delivers them to the linked device.

```json
{
  "event": "message.received",
  "event_id": "message.received:3EB0EXAMPLE",
  "timestamp": "2026-01-01T12:00:00Z",
  "chat_jid": "120363000000000000@g.us",
  "chat_name": "Example Group",
  "sender_jid": "1234567890@s.whatsapp.net",
  "sender_name": "Example Sender",
  "is_group": true,
  "message_id": "3EB0EXAMPLE",
  "text": "hello",
  "from_me": false,
  "media_type": "image",
  "quoted_message_id": "3EB0QUOTED"
}
```

```json
{ "event": "connection.state", "event_id": "9f2c…", "timestamp": "2026-01-01T12:00:00Z", "state": "connected", "previous_state": "connecting" }
```

### Request and signature

`POST <url>` with the raw JSON body and these headers:

```
Content-Type: application/json
X-Hub-Signature-256: sha256=<hex HMAC-SHA256(secret, raw body)>   # GitHub-style; what Grok Bot routine webhooks verify
X-Signature:         sha256=<same value>                          # kept for compatibility
X-Event-Type:        message.received
X-Delivery-Id:       <event_id>                                    # use for idempotency / dedupe
```

Verify on the receiver: compute HMAC-SHA256 over the **raw bytes** with the shared secret and compare to the header in constant time.

### Using it with a Grok Bot routine webhook

1. Create a routine with a webhook trigger in Grok Bot and copy its webhook URL and signing secret.
2. Put them in the daemon's env file (mode 600, never in git):
   ```
   GROKBOT_WEBHOOK_URL=<webhook url from the routine>
   GROKBOT_WEBHOOK_SECRET=<signing secret from the routine>
   GROKBOT_PUSH_EVENTS=message.received      # default; * still suppresses own-sent/reactions/stickers
   ```
3. Restart the daemon (`wa daemon stop && wa daemon start`); the log says `webhook push enabled`.
4. Run `wa push-test`: it sends a synthetic `push.test` event to each target and prints the HTTP status per target (target names only, never URLs or secrets). It sends no WhatsApp message.
5. Optionally tune routing in SQLite: `wa webhook set --mode batched --interval 1h`, `wa webhook set --auto-priority-ttl 24h`, `wa webhook priority "Example Contact" --ttl 20m`, `wa webhook ignore "Example Group"`.
6. In the routine, branch on `event`, `chat_jid`, `sender_jid` or `text` from the payload (and `messages` for `message.batch`).

### Delivery behaviour

Events are noise-filtered and chat-routed, then queued per target and sent in order by one worker each, so a slow target never blocks another.
Network errors, timeouts and HTTP 5xx/408/429 are retried up to 5 attempts with exponential backoff (1s, 2s, 4s, 8s; cap 30s);
other 4xx are not retried. Failures are logged (never the URL or secret) and never crash or block the daemon; if a queue (256) is full,
new events for that target are dropped with a warning. With `*` enabled, receipts are coalesced and presence is rate-limited so the
webhook is not flooded. Instant delivery is event-driven (no polling). Optional batch mode uses a single interval timer and never POSTs an empty batch.

## Security notes

* `wa.db` holds full message history; `session.db` holds your device keys. Keep both private (see `.gitignore`).
* The control socket is owner-only (0700 dir). Don't expose it over a network.
* WhatsApp auth is the linked-device session. Webhook URLs and secrets are read from the environment / a gitignored 0600 env file only; this tool never writes or logs them.

## License

MIT for this repository's code (see `LICENSE`). Dependencies keep their own licenses (whatsmeow is MPL-2.0).
