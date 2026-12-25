# PUBLIC REPOSITORY: privacy rules

**This repository is PUBLIC.** Treat every commit, PR, and artifact as world-readable forever.
No human or AI agent may commit private or personally identifying data here.

## Forbidden in commits, code, tests, fixtures, docs, commit messages, and PR text

Do **not** add any of the following to the git tree or to PR/commit text:

- Secrets, API tokens, passwords, auth headers, or credential files
- Webhook URLs, webhook secrets, signing keys, or deployment-specific signature header names/values
- Contents of `.env`, `push.env`, or any real environment file (`.env.example` placeholders only)
- Real phone numbers
- Real WhatsApp JIDs or LIDs (person, group, or device identifiers)
- Real contact names, group names, or display names
- Real message content (text, captions, reactions)
- Media (images, audio, video, documents) or paths that reveal private media
- Databases: `wa.db`, `session.db`, any `*.db` / SQLite file, WAL/SHM sidecars
- Logs (`daemon.log`, `*.log`) or log excerpts with real data
- Session / device keys, QR pairing images, linked-device auth material
- Machine-specific absolute paths (real home directories, hostnames, private install roots)
- Deployment-specific customizations (private webhook target config, custom signature headers, local-only routing)

## Required placeholders

Use only **obviously fake** examples:

- JIDs / phones: `15551234567@s.whatsapp.net`, `15551230001`, `120363000000000000@g.us`
- Webhooks: `https://example.com/webhook`
- Secrets in docs/examples: `YOUR_WEBHOOK_SIGNING_SECRET`, `test-secret`
- Paths in docs/config defaults: `/home/YOUR_USER/...` (never a real username or host path)

## Before every commit and every PR

1. **Secret scan** the change (and prefer full history on suspicious diffs):
   - `gitleaks protect --staged`
   - and/or `gitleaks detect`
2. **Manual diff review** for personal data: phone numbers, JIDs/LIDs, names, message text, real URLs, real paths, env contents, DB/log/media files.
3. If anything private appears, **remove it before committing**. Do not rely on later history rewrites.

If private data is already in git history, **do not rewrite history** unless a repo owner explicitly directs a coordinated purge. Report the finding instead.

---

# Project conventions (for agents)

## Build

Requires Go (see `go.mod`) and a C compiler (`go-sqlite3` uses cgo):

```bash
mkdir -p bin && CGO_ENABLED=1 go build -o bin/wa ./cmd/wa
```

## Vet and test

Always run before merging:

```bash
go vet ./...
go test ./...
```

Tests must pass. Prefer temp DBs and the fake JIDs above; tests must not need network or a real WhatsApp session.

## Local runtime data (never commit)

Linked-device session, message DB, logs, media, sockets, and `push.env` live outside the repo (see `internal/config` and `.gitignore`). Keep them local and out of git.
