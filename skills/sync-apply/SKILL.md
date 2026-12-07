---
name: sync-apply
description: One-click graceful Antigravity reload to flush staged pending/ conversation updates into active memory via agy-sync --apply-pending.
---

# `/sync-apply` — Apply Pending Cached-Tab Updates

When the user invokes `/sync-apply`:

1. Trigger the detached graceful reload helper:
   ```bash
   python3 ~/.gemini/agy-sync/agy_sync.py --apply-pending
   ```
2. Reply immediately in one short sentence confirming whether `pending/` updates were scheduled for graceful reload (~2 seconds) or if `pending/` was already empty.
3. Do NOT run any further commands after `--apply-pending` schedules a reload, so this turn transitions cleanly to `IDLE` and the detached worker can reload Antigravity smoothly.
