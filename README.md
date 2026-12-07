# agy-sync

**English** | [简体中文](README.zh-CN.md)

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Python 3.9+](https://img.shields.io/badge/Python-3.9%2B-green.svg)](https://www.python.org/)
[![Platform: macOS & Linux](https://img.shields.io/badge/Platform-macOS%20%7C%20Linux-lightgrey.svg)]()
[![Zero Dependencies](https://img.shields.io/badge/Dependencies-Stdlib%20Only-brightgreen.svg)]()

**Event-driven, SQLite-WAL-safe, zero-staging multi-device sync & 3-2-1 backup for [Google Antigravity](https://antigravity.google/) (AGY).**

Synchronize Google Antigravity conversations, chat history, titles, brain artifacts, and global `GEMINI.md` rules across multiple machines (macOS & Linux — e.g., MacBook, Mac Studio, Linux workstation) in sub-second latency over your own SSH / Tailscale network — without cloud vendor lock-in, duplicate disk mirrors, SQLite WAL corruption, or unread notification popups. Ships as both a standalone daemon and an official-format Antigravity Plugin.

---

## Why `agy-sync`?

Google Antigravity stores conversation state locally under `~/.gemini/antigravity/` (`conversation_summaries.db`, per-conversation SQLite WAL databases `conversations/*.db`, prototext annotations `annotations/*.pbtxt`, and `brain/` artifacts) without built-in cloud conversation sync.

Naive file-sync tools (iCloud Drive, Dropbox, Syncthing, or plain `rsync` over live `~/.gemini/antigravity/`) break Antigravity in four ways:
1. **SQLite WAL corruption**: Syncing raw `.db` files without `-wal`/`-shm` consistency produces malformed databases.
2. **Unread popup spam**: Updating `.db` mtimes without advancing `last_user_view_time` in `annotations/*.pbtxt` triggers false unread badges/popups.
3. **In-RAM clobbering**: Overwriting an actively open conversation while `language_server` holds it open in RAM/FDs causes lost turns.
4. **Sidebar timestamp scrambling**: Clobbering file `mtime` with `time.time()` reshuffles conversation history order.

`agy-sync` solves all four using native SQLite Online Backup snapshots, `kqueue` event triggers, SSH `ControlMaster` multiplexing, and `language_server`-aware deferral.

---

## Architecture

```mermaid
flowchart LR
    subgraph A["Device A (e.g. Workstation)"]
        LS_A["Antigravity language_server"]
        D_A["agy-sync Daemon (kqueue / poll)"]
        LS_A -->|"WAL / FS event"| D_A
    end

    subgraph H["Optional 24x7 Relay Hub (Always-On Linux / NAS)"]
        HUB["~/.gemini/agy-hub\n(manifest + delta store)"]
    end

    subgraph B["Device B (e.g. Laptop)"]
        D_B["agy-sync Daemon"]
        LS_B["Antigravity language_server"]
        D_B -->|"pending/ if open\nelse pbtxt -> atomic .db"| LS_B
    end

    subgraph C["Cold Backup Targets (Optional 3-2-1)"]
        EXT["Local External Drive / Home NAS"]
    end

    D_A <-->|"Direct SSH Delta Push + poke\n(<1s via ControlMaster)"| D_B
    D_A <-->|"Offline catch-up pull/push"| HUB
    HUB <-->|"Wake-from-sleep / 45s poll"| D_B
    D_A -->|"24h snapshot"| EXT
    D_B -->|"24h snapshot when mounted"| EXT
```

### Key Engineering Highlights

- **Zero 2× Disk Overhead**: No persistent `stage/` or `peer_stage/` mirror folders. Changed conversations are snapshotted via `sqlite3.Connection.backup()` (`PRAGMA journal_mode=DELETE`) inside transient `/tmp` directories and cleaned up immediately.
- **Sub-Second Live Push**: Uses macOS `select.kqueue()` (with `2s` debounce and `12s` ceiling) plus SSH `ControlMaster` connection reuse (`ControlPersist=600`) to push only changed conversations directly to reachable peers' `inbox/` and wake them via `poke.trigger`.
- **Optional 24×7 Relay Hub**: Supports an always-on Linux/SSH node (with LAN-first / Tailscale fallback targets) so you can shut down or close the lid on one machine and still catch up automatically on the other (`hub: null` disables Hub for pure P2P).
- **Popup-Free Live Sidebar Refresh**: Always updates `annotations/<cid>.pbtxt` (`last_user_view_time >= last_modified_time`) *before* atomically replacing `conversations/<cid>.db` and notifies the running `ConversationService/UpdateConversation` endpoint when live.
- **Active-Conversation & Cached-FD Protection (`pending/`)**: Protects both actively running turns (`ConversationService/ListConversations`) and open SQLite file descriptors (`lsof` / `/proc/<pid>/fd`) held in `language_server` RAM so unlinked-inode write hazards never occur. New/uncached conversations appear live in 1–2 seconds without restart; cached old tabs stage safely in `pending/` and support three strategies (`pending_strategy`):
  - `"notify"` *(default — ideal for side-by-side desks)*: sends a lightweight OS notification; run `/sync-apply` in Antigravity or `--apply-pending` to reload cleanly with one click.
  - `"idle_auto_refresh"` *(ideal for Home + Office 24×7 setups)*: when hardware keyboard/mouse idle time exceeds `idle_refresh_sec` (default `300s`) and zero tasks are running, silently reloads Antigravity in the background so your machine is 100% up-to-date before you sit down.
  - `"manual"`: stages silently until you restart Antigravity or run `/sync-apply`.
- **Automatic Conflict Backups**: Before replacing any existing local `.db` whose size differs, automatically archives the displaced copy into `~/.gemini/agy-sync/conflict-backups/` (7-day retention) so divergent edits are never silently lost.
- **Safety & Anti-ReDoS Guards**:
  - Linear $O(N)$ `extract_pbtxt_title_span()` parser prevents backslash/quote doubling and catastrophic regex backtracking.
  - `safe_read_small_text()` caps metadata reads at `256 KB`.
  - Self-RSS memory guard recycles the daemon cleanly if memory ever exceeds `max_self_rss_mb` (default `200 MB`; idle RSS is typically `~25 MB`).
  - **Loop Guard circuit breaker**: If an identical `(cid, steps, mtime)` is ever re-imported ≥ 3 times within 10 minutes, automatically cools down that exact version for 1 hour to prevent runaway bandwidth/disk loops.
  - Zero external Python dependencies (pure Python 3.9+ standard library).

---

## Quick Start

### Prerequisites

- **Python 3.9+** (works out of the box with macOS `/usr/bin/python3`)
- **`rsync` & OpenSSH** with passwordless key-based SSH between your machines (e.g., over Tailscale or LAN)
- Optional: An always-on Linux SSH host for offline relay

### 1. Clone & Install

```bash
git clone https://github.com/Fywzero/agy-sync.git
cd agy-sync

# Install daemon + optional Antigravity Plugin (~/.gemini/config/plugins/agy-sync)
./install.sh --with-plugin
```

`install.sh` automatically:
- Copies `agy_sync.py` to `~/.gemini/agy-sync/agy_sync.py`
- Creates a starter `~/.gemini/agy-sync/config.json` (if one doesn't exist yet)
- Installs and starts a macOS `LaunchAgent` (`~/Library/LaunchAgents/com.agy-sync.daemon.plist`) or Linux `systemd --user` unit (`agy-sync.service`)

### 2. Configure Each Machine

Run the interactive wizard or pass flags directly:

```bash
python3 ~/.gemini/agy-sync/agy_sync.py --init
```

Or non-interactively:

```bash
python3 ~/.gemini/agy-sync/agy_sync.py --init \
  --machine Workstation \
  --peer-name Laptop \
  --peer-ssh alice@100.64.0.2 \
  --hub-ssh hubuser@192.168.1.50 \
  --hub-ssh hubuser@100.64.0.10 \
  --yes
```

Then restart the service and verify:

```bash
# macOS
launchctl kickstart -k "gui/$(id -u)/com.agy-sync.daemon"
python3 ~/.gemini/agy-sync/agy_sync.py --status

# Linux
systemctl --user restart agy-sync.service
python3 ~/.gemini/agy-sync/agy_sync.py --status
```

---

## Configuration Reference (`~/.gemini/agy-sync/config.json`)

See [`config.example.json`](config.example.json) for a full commented template.

| Key | Type | Description |
| --- | --- | --- |
| `machine_name` | `string` | Short identifier for this host (e.g. `"Workstation"`, `"Laptop"`). |
| `known_machines` | `string[]` | Machine tags recognized when normalizing `[Origin]` title prefixes. |
| `title_prefix_enabled` | `bool` | Prefix conversations originating on *other* machines with `[Origin] `. Default `true`. |
| `peers` | `object[]` | List of `{"name": "...", "ssh_targets": ["user@lan", "user@tailscale"]}`. Supports 0, 1, or N peers. |
| `hub` | `object \| null` | Optional `{"ssh_targets": [...], "remote_dir": "~/.gemini/agy-hub"}`. Set `null` for pure P2P. |
| `sync` | `object` | Timing & behavior knobs (`debounce_sec`, `hub_poll_interval_sec`, `max_self_rss_mb`, `sync_gemini_md`, `sync_config_projects`, `remote_python`, `use_local_rpc`). |
| `cold_backup` | `object` | Daily snapshot configuration: `enabled`, `interval_sec`, static `target_dir`, `local_mount_rules`, and `network_mount_rules`. |
| `seed_origins` | `object` | Optional map of `conversation_id -> machine_name` overrides. |

---

## CLI Reference

```text
python3 ~/.gemini/agy-sync/agy_sync.py [OPTIONS]

  --config PATH       Path to custom config.json (default: ~/.gemini/agy-sync/config.json)
  --init              Run setup wizard (supports --yes, --machine, --peer-name, --peer-ssh, --hub-ssh, --backup-dir)
  --daemon            Run continuous kqueue (macOS) / polling (Linux) background daemon
  --once              Run a single bidirectional sync cycle immediately
  --import-inbox      Drain only local inbox/ and pending/ queues
  --force             Force re-push all local conversations to Hub & reachable peers
  --include-running   Include conversations currently in CASCADE_RUN_STATUS_RUNNING
  --backup-now        Trigger an immediate cold backup if a target volume/share is mounted
  --status            Print live topology, Language Server status, peer reachability, and queues
  --doctor            Run automated health, Hub convergence, Loop Guard, and 10m log anomaly audit
  --apply-pending     Gracefully reload Antigravity to flush staged pending/ cached-tab updates
  --verbose           Print detailed operational logs
  --version           Show version and exit
```

### Uninstall Daemon

```bash
./install.sh --uninstall
```

*(Preserves `~/.gemini/antigravity/` and your `config.json`.)*

---

## Antigravity Plugin, Slash Commands & Pre-Send Guard Hook

If installed with `--with-plugin` (or copied into `~/.gemini/config/plugins/agy-sync/`), Antigravity loads the `AGY Sync` plugin (`plugin.json`, `hooks.json`, and 3 skills):

- **`/sync`** — Click once to trigger an immediate bidirectional delta sync and display live `--doctor` convergence status.
- **`/sync-apply`** — Click once to smoothly reload Antigravity and flush any `pending/` cached-tab updates without touching the terminal.
- **`/agy-sync`** — Full management skill (setup, `--status`, `--backup-now`, troubleshooting).
- **`PreInvocation` Fork-Guard Hook (`hooks.json`)**: Automatically checks `pending/` right before a message runs (zero tokens):
  - If **another** conversation is waiting in `pending/`, shows a non-blocking inline Markdown banner in the chat UI.
  - If the **current** conversation itself has newer updates in `pending/`, pauses before model execution to prevent a fork and honors `sync.on_pending_send` (`"ask"` first-time choice, `"auto"` auto-refresh, or `"manual"` confirm every time).

---

## Security & Antigravity ToS Compliance

`agy-sync` is designed strictly as a personal local-workspace synchronization & backup utility:

1. **No credential or auth syncing**: Strictly ignores `~/.gemini/oauth_creds.json`, Google cookies, tokens, `installation_id`, and API keys. Sign in independently on each device through Antigravity's official Google OAuth flow.
2. **Official local APIs only (with pure-filesystem mode)**: Only calls documented local `product.v1.ConversationService` endpoints (`ListConversations`, `UpdateConversation`), and can be switched to 100% filesystem-only mode by setting `"use_local_rpc": false` in `config.json`.
3. **No cloud, quota, or binary tampering**: Zero interaction with Google cloud endpoints, rate limits, quotas, or Antigravity application binaries.
4. **Single-user backup & sync only**: Built solely for syncing a single user's own local conversation history across their own private machines over SSH/Tailscale — never for account sharing or credential pooling.
5. **Clean git & zero telemetry**: Python standard library only, zero third-party telemetry, and `.gitignore` excludes `config.json`, `local_state.json`, `origins.json`, logs, and queues.

---

## Known Engineering Boundaries

1. Conversations actively open in the receiving machine's `language_server` are intentionally deferred to `pending/` and applied automatically once the tab/session goes idle or Antigravity restarts.
2. Conversation deletion (`rm`) is **not** propagated automatically — deletions are never mirrored destructively across machines.
3. Ephemeral scratch/subagent chunk files (`scratch/`, `transcript_full.jsonl`, `.system_generated/steps/`) are excluded via `BRAIN_EXCLUDES` to keep delta transfers fast and compact.

---

## License

[MIT License](LICENSE)
