#!/usr/bin/env python3
"""Antigravity PreInvocation lifecycle hook for agy-sync.

Runs before the model is invoked on a user message (invocationNum <= 1):
1. If the CURRENT conversation has staged updates in ~/.gemini/agy-sync/pending/:
   - Honors sync.on_pending_send preference ("ask" | "auto" | "manual") in config.json.
   - Blocks stale-branch writes before model execution to prevent conversation forks.
   - Allows one-word preference replies ("自动"/"auto", "每次确认"/"manual"), /sync* slash
     commands, or a deliberate second re-send within 120s to bypass.
2. If OTHER conversations (not the current one) are waiting in pending/:
   - Does NOT block; renders a zero-token inline Markdown notice via metadata.user_markdown.
3. Always fails open ({}) on any unexpected error so Antigravity is never blocked.
"""

import json
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

SYNC_DIR = Path.home() / ".gemini" / "agy-sync"
PENDING_META_DIR = SYNC_DIR / "pending" / "meta"
CONFIG_FILE = SYNC_DIR / "config.json"
BYPASS_FILE = SYNC_DIR / "hook_bypass.json"
AGY_SYNC_SCRIPT = SYNC_DIR / "agy_sync.py"
BYPASS_TTL_SEC = 120.0


def _load_json(path: Path, default: Any) -> Any:
    if not path.exists():
        return default
    try:
        return json.loads(path.read_text(encoding="utf-8", errors="ignore"))
    except Exception:
        return default


def _save_json(path: Path, data: Any) -> None:
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.parent / (".staging_hook_%d_%s.tmp" % (os.getpid(), path.name))
        tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        os.replace(str(tmp), str(path))
    except Exception:
        pass


def _update_on_pending_send(mode: str) -> None:
    cfg = _load_json(CONFIG_FILE, None)
    if not isinstance(cfg, dict):
        return
    sync_cfg = cfg.get("sync")
    if not isinstance(sync_cfg, dict):
        sync_cfg = {}
        cfg["sync"] = sync_cfg
    sync_cfg["on_pending_send"] = mode
    _save_json(CONFIG_FILE, cfg)


def _trigger_detached_apply() -> bool:
    if not AGY_SYNC_SCRIPT.exists():
        return False
    try:
        subprocess.run(
            [sys.executable, str(AGY_SYNC_SCRIPT), "--apply-pending"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=3,
        )
        return True
    except Exception:
        return False


def _pending_sig(meta: Dict[str, Any]) -> str:
    return "%s:%s" % (meta.get("steps", 0), int(float(meta.get("mtime", 0.0))))


def _terminate_with_msg(msg: str) -> Dict[str, Any]:
    return {
        "injectSteps": [{"errorMessage": {"userMessage": msg}}],
        "terminationBehavior": "terminate",
    }


def _inline_notice(markdown: str) -> Dict[str, Any]:
    return {
        "injectSteps": [
            {
                "systemMessage": {
                    "systemMessage": "",
                    "metadata": {"user_markdown": markdown},
                }
            }
        ]
    }


def evaluate_hook(payload: Dict[str, Any], now: Optional[float] = None) -> Dict[str, Any]:
    ts_now = time.time() if now is None else now

    # Only run on the first invocation of a user turn (skip mid-turn tool loops)
    inv_num = payload.get("invocationNum")
    if isinstance(inv_num, int) and inv_num > 1:
        return {}

    last_input = str(payload.get("lastUserInput") or "").strip()
    if last_input.startswith(("/sync", "/agy-sync")):
        return {}

    if not PENDING_META_DIR.exists():
        return {}

    pending_items: Dict[str, Dict[str, Any]] = {}
    for mf in sorted(PENDING_META_DIR.glob("*.json")):
        m = _load_json(mf, None)
        if isinstance(m, dict):
            cid = str(m.get("cid") or mf.stem)
            pending_items[cid] = m

    if not pending_items:
        return {}

    cur_cid = str(payload.get("conversationId") or "").strip()
    cfg = _load_json(CONFIG_FILE, {})
    sync_cfg = cfg.get("sync") if isinstance(cfg, dict) and isinstance(cfg.get("sync"), dict) else {}
    mode = str(sync_cfg.get("on_pending_send") or "ask").strip().lower()
    if mode not in ("ask", "auto", "manual"):
        mode = "ask"

    # Case 1: Current conversation itself has staged updates in pending/ (fork prevention!)
    if cur_cid and cur_cid in pending_items:
        p_meta = pending_items[cur_cid]
        p_sig = _pending_sig(p_meta)
        p_steps = int(p_meta.get("steps") or 0)
        p_origin = str(p_meta.get("origin") or "其他设备")
        low_input = last_input.lower()

        # Handle quick preference selection replies
        if low_input in ("自动", "自动更新", "默认自动", "auto"):
            _update_on_pending_send("auto")
            _trigger_detached_apply()
            return _terminate_with_msg(
                "✅ [agy-sync] 已记住偏好：以后遇到当前对话有待同步更新时自动刷新。正在为你平滑刷新应用更新（约 2 秒后自动恢复界面）..."
            )
        if low_input in ("每次确认", "手动", "手动确认", "manual"):
            _update_on_pending_send("manual")
            return _terminate_with_msg(
                "✅ [agy-sync] 已记住偏好：以后遇到当前对话有待同步更新时每次先拦停确认。\n"
                "• 输入 `/sync-apply`：立即平滑刷新应用最新记录\n"
                "• 再次发送原消息：忽略对端更新，按本机继续"
            )

        # Check explicit second-send bypass within 120s
        bypass = _load_json(BYPASS_FILE, {})
        if not isinstance(bypass, dict):
            bypass = {}
        b_entry = bypass.get(cur_cid)
        if (
            isinstance(b_entry, dict)
            and b_entry.get("sig") == p_sig
            and (ts_now - float(b_entry.get("ts") or 0.0)) <= BYPASS_TTL_SEC
            and b_entry.get("text") == last_input
        ):
            bypass.pop(cur_cid, None)
            _save_json(BYPASS_FILE, bypass)
            return {}

        if mode == "auto":
            _trigger_detached_apply()
            return _terminate_with_msg(
                "🔄 [agy-sync] 检测到当前对话有来自 %s 的最新记录（%d 步），已暂停发送并自动触发平滑刷新（约 2 秒后自动恢复界面，刷新完即可继续聊）。"
                % (p_origin, p_steps)
            )

        bypass[cur_cid] = {"sig": p_sig, "ts": ts_now, "text": last_input}
        _save_json(BYPASS_FILE, bypass)

        if mode == "manual":
            return _terminate_with_msg(
                "⚠️ [agy-sync 防分叉拦截] 当前对话有来自 %s 的最新记录（%d 步）正在等待刷新，已暂停本次发送：\n"
                "• 输入 `/sync-apply`：一键平滑刷新后再继续（推荐）\n"
                "• 回复「自动」：立即刷新，并改为以后默认自动更新\n"
                "• 再次发送原消息：忽略对端更新，强行按本机版本继续"
                % (p_origin, p_steps)
            )

        # Default first-time prompt ("ask")
        return _terminate_with_msg(
            "⚠️ [agy-sync 首次同步确认] 当前对话有来自 %s 的最新记录（%d 步）正在等待刷新，已暂停本次发送防止对话分叉。请选择你以后的默认方式：\n"
            "1. 回复「自动」：立即刷新，且以后遇到默认自动更新\n"
            "2. 回复「每次确认」：以后每次都先拦停等你确认\n"
            "3. 直接输入 `/sync-apply`：本次立即平滑刷新\n"
            "4. 再次发送原消息：忽略对端更新，强行按本机版本继续"
            % (p_origin, p_steps)
        )

    # Case 2: Other conversation(s) are waiting in pending/ -> non-blocking zero-token inline banner
    titles: List[str] = []
    for cid, m in list(pending_items.items())[:3]:
        t = str(m.get("title") or cid[:8]).strip()
        titles.append("《%s》" % t[:28])
    extra = " 等" if len(pending_items) > 3 else ""
    banner = (
        "> 🔄 **agy-sync 提示**：收到 %d 条来自其他设备的对话更新等待刷新（%s%s），方便时输入 `/sync-apply` 即可一键应用。"
        % (len(pending_items), "、".join(titles), extra)
    )
    return _inline_notice(banner)


def main() -> int:
    try:
        raw = sys.stdin.read()
        payload = json.loads(raw) if raw.strip() else {}
        if not isinstance(payload, dict):
            payload = {}
        out = evaluate_hook(payload)
    except Exception:
        out = {}
    sys.stdout.write(json.dumps(out, ensure_ascii=False) + "\n")
    sys.stdout.flush()
    return 0


if __name__ == "__main__":
    sys.exit(main())
