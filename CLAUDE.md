# Claude / agent notes

This is a **PUBLIC** repository. Follow the privacy and project rules in [`AGENTS.md`](./AGENTS.md) before any commit or PR.

Never commit secrets, real phone numbers, WhatsApp JIDs/LIDs, contact/group names, message content, media, databases, logs, session keys, or machine-specific paths. Use only obvious placeholders (e.g. `15551234567@s.whatsapp.net`, `https://example.com/webhook`).

Before committing: `gitleaks protect --staged` (or `gitleaks detect`) plus a manual diff review. Run `go vet ./...` and `go test ./...`; tests must pass before merge.
