---
name: agy-sync
description: Manage and troubleshoot agy-sync — event-driven, SQLite-WAL-safe, zero-staging multi-device sync and 3-2-1 cold backup for Google Antigravity conversations over SSH/Tailscale.
---

# AGY Sync Skill

Use this skill when the user asks to check, configure, trigger, debug, or manage multi-device Google Antigravity conversation sync via `agy-sync`.

## Hard Security & Compliance Rules

- **NEVER sync authentication credentials**: Never copy, sync, or upload `~/.gemini/oauth_creds.json`, Google login tokens, browser cookies, or API keys across devices. Each Antigravity client must authenticate independently with its own OAuth session.
- **Keep private topology out of git**: All personal hostnames, IPs, SSH targets, NAS paths, and seed UUIDs belong strictly in `~/.gemini/agy-sync/config.json` (never hardcoded in scripts).
- **Never overwrite active in-RAM conversations**: Respect `pending/` deferral when a conversation DB or FD is open in `language_server`.

## Quick Operations

### 1. Check live status, health audit & queues
```bash
python3 ~/.gemini/agy-sync/agy_sync.py --status
python3 ~/.gemini/agy-sync/agy_sync.py --doctor
tail -n 30 ~/.gemini/agy-sync/sync.log
```

### 2. Initialize or update configuration
Interactive wizard or non-interactive flags:
```bash
python3 ~/.gemini/agy-sync/agy_sync.py --init
# Or non-interactive:
python3 ~/.gemini/agy-sync/agy_sync.py --init \
  --machine Workstation \
  --peer-name Laptop \
  --peer-ssh user@100.x.y.z \
  --hub-ssh hubuser@100.a.b.c \
  --yes
```
Configuration lives at `~/.gemini/agy-sync/config.json`.

### 3. Run immediate sync or cold backup
```bash
# Single bidirectional delta sync cycle
python3 ~/.gemini/agy-sync/agy_sync.py --once --verbose

# Force immediate cold backup (ignoring 24h interval)
python3 ~/.gemini/agy-sync/agy_sync.py --backup-now --verbose
```

### 4. Inspect or flush deferred `pending/` conversations
When a conversation is actively open in Antigravity on the receiving machine, `agy-sync` safely stages incoming updates in `~/.gemini/agy-sync/pending/` until that conversation becomes idle or Antigravity closes:
```bash
ls -la ~/.gemini/agy-sync/pending/meta/
python3 ~/.gemini/agy-sync/agy_sync.py --import-inbox --verbose
```

### 5. Manage the background daemon

**macOS (LaunchAgent):**
```bash
# Check daemon process & RSS memory
pgrep -fl agy_sync.py
ps -o pid,rss,%cpu,command -p "$(pgrep -f 'agy_sync.py --daemon')"

# Restart LaunchAgent (replace label if customized)
launchctl kickstart -k "gui/$(id -u)/com.agy-sync.daemon"
```

**Linux (systemd user service):**
```bash
systemctl --user status agy-sync.service
systemctl --user restart agy-sync.service
```
