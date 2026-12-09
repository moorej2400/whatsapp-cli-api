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
`scripts/ensure-daemon.sh` starts the watchdog if it is not running; call it from `~/.profile`/`~/.bashrc` or a cron/systemd unit.
`wa daemon stop` stops both. Any command that needs the daemon will auto-start it.

## Integrating from another agent (e.g. a Grok Bot)

The interface is just a CLI, so an agent with shell access can drive it:

1. **Call via Shell**, preferring `--json`: `wa read "Family chat" --limit 20 --json`, `wa search "invoice" --json`.
2. **Parse the output** (JSON) — message ids, sender, timestamp, text, media flags. Use `wa media <id>` to fetch attachments.
3. **Resolve first**: `wa send <chat> "text" --dry-run` confirms who the message would go to. Handle exit code 3 (ambiguous) by asking the human.
4. **Keep a human in the loop.** Draft the message, show it to the user (with a translation/preview if relevant), and only run `wa send` after explicit approval of the exact text and recipient.
5. **Verify before retrying a failed send.** A send can time out yet still be delivered. After any error, run `wa read <chat> --limit 5` and check whether your message is already there before retrying — otherwise you may send duplicates.
6. If sends keep failing with usync/"info query timed out" errors while `wa status` says connected, run `wa daemon restart` (then `wa daemon start` if it stays down) and verify with `wa read` before retrying.
7. For alerts, prefer the real-time webhook push below (no polling). Without it, poll `wa chats --unread --json` and compare against the last seen message id.

## Real-time webhook push (optional, opt-in)

Instead of polling `wa read`/`wa chats --unread`, the daemon can **push each new incoming message to a webhook the moment it
arrives**. It is disabled unless both env vars are set for the daemon process:

| Env var | Meaning |
|---|---|
| `GROKBOT_WEBHOOK_URL` | http(s) URL that receives the POST. Unset = push disabled (nothing is sent). |
| `GROKBOT_WEBHOOK_SECRET` | Shared secret used to HMAC-sign the body. Required; if the URL is set without it, push stays disabled (no unsigned events). |

Neither value is stored in this repo - set them in the daemon's environment (e.g. a gitignored `.env` that you `source` before `wa daemon start`; see `.env.example`).

**Trigger:** a live message event for a real message (text/media; edits, reactions, revokes and history sync are excluded) that was
stored successfully and was **not sent by your own account**. One POST per message; no timers or polling.

**Request:** `POST <GROKBOT_WEBHOOK_URL>`, body is raw JSON:

```
Content-Type: application/json
X-Signature: sha256=<hex(HMAC-SHA256(GROKBOT_WEBHOOK_SECRET, raw request body))>
X-Event-Type: message.received
X-Delivery-Id: <message id>      # use for idempotency / dedupe
```

```json
{
  "event": "message.received",
  "message_id": "3EB0EXAMPLE",
  "chat_jid": "120363000000000000@g.us",
  "chat_name": "Example Group",
  "sender_jid": "1234567890@s.whatsapp.net",
  "sender_name": "Example Sender",
  "is_group": true,
  "timestamp": "2026-01-01T12:00:00Z",
  "text": "hello",
  "media_type": "image",
  "quoted_message_id": "3EB0QUOTED"
}
```

`media_type` and `quoted_message_id` are omitted when not applicable. `timestamp` is ISO-8601 UTC.
**Verify** on the receiver: compute HMAC-SHA256 over the raw bytes with your secret and compare to `X-Signature` in constant time.

**Delivery:** events are queued and sent in order by one worker. Network errors, timeouts and HTTP 5xx/408/429 are retried up to 5 attempts with
exponential backoff (1s, 2s, 4s, 8s; capped at 30s). Other 4xx are not retried. Failures are logged (never the URL/secret) and
never crash or block the daemon; if the queue (256 events) is full, new events are dropped with a warning.

## Security notes

* `wa.db` holds full message history; `session.db` holds your device keys. Keep both private (see `.gitignore`).
* The control socket is owner-only (0700 dir). Don't expose it over a network.
* WhatsApp auth is the linked-device session. The optional webhook secret is read from the environment only and is never written to disk by this tool.

## License

MIT for this repository's code (see `LICENSE`). Dependencies keep their own licenses (whatsmeow is MPL-2.0).
