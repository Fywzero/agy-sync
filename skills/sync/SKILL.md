---
name: sync
description: Instant one-click multi-device sync for Google Antigravity via agy-sync (runs bidirectional delta sync and checks live convergence & pending queue).
---

# `/sync` — Instant Multi-Device Sync

When the user invokes `/sync`:

1. Run a single bidirectional sync cycle and live health check immediately:
   ```bash
   python3 ~/.gemini/agy-sync/agy_sync.py --once --verbose && python3 ~/.gemini/agy-sync/agy_sync.py --doctor
   ```
2. Summarize the result concisely in the user's language:
   - Number of conversations synced (pushed/imported) and Hub convergence (`local` vs `hub`).
   - Current `pending` queue count.
   - If `pending > 0`, remind the user that cached open tabs are staged safely and they can invoke **`/sync-apply`** to smoothly reload Antigravity and apply them with one click.
