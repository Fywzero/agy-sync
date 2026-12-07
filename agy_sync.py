#!/usr/bin/env python3
"""agy-sync: Event-driven, zero-staging, SQLite-WAL-safe multi-device sync for Google Antigravity.

Features:
- Zero-staging delta sync: No persistent 2x local mirror directories. Uses transient
  temp SQLite online backups (`sqlite3.Connection.backup`) per changed conversation.
- Direct Peer SSH + optional 24x7 Hub relay: Sub-second `kqueue` (macOS) / polling (Linux)
  triggers with SSH ControlMaster multiplexing and automatic Hub catch-up after sleep/offline.
- Popup-free live sidebar refresh: Writes `annotations/<cid>.pbtxt` with
  `last_user_view_time >= last_modified_time` BEFORE atomically placing `conversations/<cid>.db`.
- Active-tab safety: Never overwrites conversations currently loaded in `language_server`
  RAM/FDs; defers updates to `pending/` until the conversation is idle or Antigravity closes.
- Safety guards: Linear O(N) prototext parser (anti-ReDoS/backtracking), 256 KB metadata cap,
  configurable self RSS memory guard, and Python 3.9+ stdlib-only compatibility.
- 3-2-1 cold backup hook: Configurable daily snapshots to local external drives or mounted NAS.
"""

import argparse
import fcntl
import json
import os
import re
import resource
import select
import shlex
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

VERSION = "2.1.0"

HOME = Path.home()
GEMINI_DIR = HOME / ".gemini"
LOCAL_AGY = GEMINI_DIR / "antigravity"
LOCAL_CFG_PROJECTS = GEMINI_DIR / "config" / "projects"

SYNC_DIR = GEMINI_DIR / "agy-sync"
INBOX_DIR = SYNC_DIR / "inbox"
PENDING_DIR = SYNC_DIR / "pending"
CONFLICT_BACKUP_DIR = SYNC_DIR / "conflict-backups"
DAEMON_LOCK_PATH = SYNC_DIR / "daemon.lock"
SYNC_LOCK_PATH = SYNC_DIR / "sync.lock"
POKE_FILE = SYNC_DIR / "poke.trigger"
ORIGINS_FILE = SYNC_DIR / "origins.json"
STATE_FILE = SYNC_DIR / "local_state.json"
DEFAULT_CONFIG_FILE = SYNC_DIR / "config.json"

BRAIN_EXCLUDES = [
    ".DS_Store",
    "*.icloud",
    ".tmp_*",
    ".staging_*",
    "knowledge.lock",
    ".git/",
    ".git/**",
    "**/.git/",
    "**/.git/**",
    "scratch/",
    "scratch/**",
    "**/scratch/",
    "**/scratch/**",
    ".system_generated/steps/",
    ".system_generated/steps/**",
    "**/.system_generated/steps/",
    "**/.system_generated/steps/**",
    ".system_generated/tasks/",
    ".system_generated/tasks/**",
    "**/.system_generated/tasks/",
    "**/.system_generated/tasks/**",
    ".system_generated/messages/",
    ".system_generated/messages/**",
    "**/.system_generated/messages/",
    "**/.system_generated/messages/**",
    ".system_generated/subagents/",
    ".system_generated/subagents/**",
    "**/.system_generated/subagents/",
    "**/.system_generated/subagents/**",
    ".system_generated/logs/chunks/",
    ".system_generated/logs/chunks/**",
    "**/.system_generated/logs/chunks/",
    "**/.system_generated/logs/chunks/**",
    ".system_generated/logs/transcript_full.jsonl",
    "**/transcript_full.jsonl",
]

AUX_EXCLUDES = [".DS_Store", "*.icloud", ".tmp_*", ".staging_*", "knowledge.lock"]

ISO_RE = re.compile(
    r"^(\d{4}-\d{2}-\d{2})[T ](\d{2}:\d{2}:\d{2})(?:\.(\d+))?(Z|[+-]\d{2}:?\d{2})?$"
)
PBTXT_VIEW_TIME_RE = re.compile(
    r"last_user_view_time\s*:\s*\{\s*seconds\s*:\s*(\d+)(?:\s+nanos\s*:\s*\d+)?\s*\}"
)
UUID_RE = re.compile(
    r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
)

MAX_META_FILE_BYTES = 256 * 1024
MAX_TITLE_CHARS = 512
DEFAULT_MAX_SELF_RSS_MB = 200
DEFAULT_DEBOUNCE_SEC = 2.0
DEFAULT_MAX_DEBOUNCE_WAIT_SEC = 12.0
DEFAULT_HUB_POLL_INTERVAL_SEC = 45.0
DEFAULT_COLD_BACKUP_INTERVAL_SEC = 86400.0
DEFAULT_SLEEP_JUMP_THRESHOLD_SEC = 12.0
DEFAULT_IDLE_REFRESH_SEC = 300.0
CONFLICT_BACKUP_RETENTION_SEC = 7 * 86400.0
LOOP_GUARD_WINDOW_SEC = 600.0
LOOP_GUARD_MAX_HITS = 3
LOOP_GUARD_COOLDOWN_SEC = 3600.0

_STOP_REQUESTED = False


class ConfigNotFoundError(Exception):
    """Raised when config.json is missing or unreadable."""


# ---------------- Logging & Safe File I/O ----------------


def _handle_sigterm(signum: int, frame: Any) -> None:
    global _STOP_REQUESTED
    _STOP_REQUESTED = True


def log(msg: str, verbose_only: bool = False, verbose: bool = False) -> None:
    if verbose_only and not verbose:
        return
    ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print("[%s] %s" % (ts, msg), flush=True)


def safe_read_small_text(path: Path, max_bytes: int = MAX_META_FILE_BYTES) -> str:
    """Safely read small metadata/pbtxt files; truncate oversized files to prevent OOM."""
    if not path.exists():
        return ""
    try:
        sz = path.stat().st_size
        if sz > max_bytes:
            log(
                "WARNING: Metadata file %s is oversized (%d bytes); truncating read"
                % (path.name, sz),
                verbose=True,
            )
            with open(str(path), "rb") as f:
                return f.read(4096).decode("utf-8", errors="ignore")
        return path.read_text(encoding="utf-8", errors="ignore")
    except Exception:
        return ""


def atomic_write_text(target: Path, text: str) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.parent / (".staging_%d_%s.tmp" % (os.getpid(), target.name))
    tmp.write_text(text, encoding="utf-8")
    os.replace(str(tmp), str(target))


def atomic_write_json(target: Path, data: Any) -> None:
    payload = json.dumps(data, sort_keys=True, ensure_ascii=False, indent=2)
    atomic_write_text(target, payload + "\n")


def load_json(path: Path, default: Any) -> Any:
    if not path.exists():
        return default
    try:
        raw = safe_read_small_text(path, max_bytes=4 * 1024 * 1024)
        return json.loads(raw) if raw else default
    except Exception:
        return default


def check_memory_guard(max_self_rss_mb: int = DEFAULT_MAX_SELF_RSS_MB) -> bool:
    """Return True if process peak RSS exceeds safety ceiling."""
    try:
        rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        # macOS reports ru_maxrss in bytes; Linux reports in KiB
        rss_bytes = rss if sys.platform == "darwin" else rss * 1024
        limit_bytes = max(32, int(max_self_rss_mb)) * 1024 * 1024
        if rss_bytes > limit_bytes:
            log(
                "Memory guard triggered (ru_maxrss=%d MB > %d MB); recycling daemon"
                % (rss_bytes // (1024 * 1024), max_self_rss_mb),
                verbose=True,
            )
            return True
    except Exception:
        pass
    return False


def _meta_version_sig(meta: Dict[str, Any]) -> str:
    return "%d:%d" % (int(meta.get("steps", 0)), int(float(meta.get("mtime", 0.0))))


def is_loop_guard_blocked(
    state: Optional[Dict[str, Any]],
    cid: str,
    meta: Dict[str, Any],
    now: Optional[float] = None,
) -> bool:
    """Return True if this exact conversation version tripped the repeated-import circuit breaker."""
    if not isinstance(state, dict):
        return False
    lg = state.get("loop_guard")
    if not isinstance(lg, dict):
        return False
    entry = lg.get(cid)
    if not isinstance(entry, dict):
        return False
    ts_now = time.time() if now is None else now
    if entry.get("sig") == _meta_version_sig(meta) and float(entry.get("blocked_until", 0.0)) > ts_now:
        return True
    return False


def record_import_attempt(
    state: Optional[Dict[str, Any]],
    cid: str,
    meta: Dict[str, Any],
    now: Optional[float] = None,
) -> bool:
    """Track repeated imports of identical (cid, steps, mtime); trip 1h cooldown after >=3 hits in 10m."""
    if not isinstance(state, dict):
        return False
    ts_now = time.time() if now is None else now
    lg = state.setdefault("loop_guard", {})
    sig = _meta_version_sig(meta)
    entry = lg.get(cid)
    if not isinstance(entry, dict) or entry.get("sig") != sig:
        entry = {"sig": sig, "hits": [], "blocked_until": 0.0}
    hits = [float(t) for t in (entry.get("hits") or []) if (ts_now - float(t)) <= LOOP_GUARD_WINDOW_SEC]
    hits.append(ts_now)
    entry["hits"] = hits
    tripped = False
    if len(hits) >= LOOP_GUARD_MAX_HITS:
        entry["blocked_until"] = round(ts_now + LOOP_GUARD_COOLDOWN_SEC, 3)
        tripped = True
        log(
            "ERROR: LOOP_GUARD_TRIPPED for %s (sig=%s, %d imports in 10m); cooling down for 1h"
            % (cid[:8], sig, len(hits)),
            verbose=True,
        )
    lg[cid] = entry
    # Prune stale entries older than 24h to keep local_state.json compact
    for k in list(lg.keys()):
        e = lg.get(k)
        if not isinstance(e, dict):
            lg.pop(k, None)
            continue
        last_hit = max([float(t) for t in (e.get("hits") or [])] + [0.0])
        if float(e.get("blocked_until", 0.0)) < ts_now and (ts_now - last_hit) > 86400.0:
            lg.pop(k, None)
    return tripped


# ---------------- Prototext Title Parsing (O(N), ReDoS-Free) ----------------


def escape_pbtxt_str(s: str) -> str:
    s = (s or "")[:MAX_TITLE_CHARS]
    return (
        s.replace("\\", "\\\\")
        .replace('"', '\\"')
        .replace("\n", " ")
        .replace("\r", " ")
    )


def extract_pbtxt_title_span(text: str) -> Optional[Tuple[int, int, str]]:
    """Linear O(N) parser for `title:"..."` in prototext. Returns (start, end, unescaped_title)."""
    if not text:
        return None
    m = re.search(r"\btitle\s*:\s*\"", text)
    if not m:
        return None
    start = m.start()
    i = m.end()
    n = len(text)
    chars: List[str] = []
    while i < n:
        ch = text[i]
        if ch == "\\":
            if i + 1 < n:
                nxt = text[i + 1]
                if nxt == "n":
                    chars.append("\n")
                elif nxt == "t":
                    chars.append("\t")
                else:
                    chars.append(nxt)
                i += 2
                continue
            i += 1
            continue
        if ch == '"':
            return (start, i + 1, "".join(chars))
        chars.append(ch)
        i += 1
    return None


def extract_pbtxt_title(text: str) -> str:
    res = extract_pbtxt_title_span(text)
    return res[2] if res else ""


def build_updated_pbtxt(
    existing_text: str,
    target_title: str,
    min_view_epoch: int,
) -> str:
    """Update title and advance last_user_view_time in annotations pbtxt while preserving other fields."""
    text = (existing_text or "")[:MAX_META_FILE_BYTES]
    if target_title:
        escaped = escape_pbtxt_str(target_title)
        span = extract_pbtxt_title_span(text)
        if span is not None:
            text = text[: span[0]] + ('title:"%s"' % escaped) + text[span[1] :]
        else:
            text = ('title:"%s"  ' % escaped) + text

    if min_view_epoch > 0:
        vm = PBTXT_VIEW_TIME_RE.search(text)
        if vm:
            cur_sec = int(vm.group(1))
            if cur_sec < min_view_epoch:
                replacement = "last_user_view_time:{seconds:%d  nanos:0}" % min_view_epoch
                text = text[: vm.start()] + replacement + text[vm.end() :]
        else:
            sep = "  " if text and not text.endswith((" ", "\n")) else ""
            text = (
                text.rstrip("\n")
                + sep
                + ("last_user_view_time:{seconds:%d  nanos:0}\n" % min_view_epoch)
            )

    if not text.endswith("\n"):
        text += "\n"
    return text


# ---------------- Configuration Loading & Init ----------------


def load_config(config_path: Path) -> Dict[str, Any]:
    """Load and validate user configuration from JSON file."""
    if not config_path.exists():
        raise ConfigNotFoundError(
            "Configuration file not found at %s. Run 'python3 %s --init' or copy config.example.json."
            % (config_path, Path(__file__).name)
        )
    try:
        raw_text = safe_read_small_text(config_path, max_bytes=1024 * 1024)
        raw = json.loads(raw_text)
    except Exception as exc:
        raise ConfigNotFoundError("Failed to parse config at %s: %s" % (config_path, exc))

    if not isinstance(raw, dict):
        raise ConfigNotFoundError("Config at %s must be a JSON object." % config_path)

    machine_name = str(raw.get("machine_name") or "").strip()
    if not machine_name:
        raise ConfigNotFoundError("Config 'machine_name' must be a non-empty string.")

    raw_peers = raw.get("peers") or []
    peers: List[Dict[str, Any]] = []
    if isinstance(raw_peers, list):
        for entry in raw_peers:
            if not isinstance(entry, dict):
                continue
            pname = str(entry.get("name") or "").strip()
            targets = [str(t).strip() for t in (entry.get("ssh_targets") or []) if str(t).strip()]
            if pname and targets:
                peers.append({"name": pname, "ssh_targets": targets})

    known_set: Set[str] = {machine_name}
    for p in peers:
        known_set.add(p["name"])
    for km in raw.get("known_machines") or []:
        kms = str(km).strip()
        if kms:
            known_set.add(kms)

    raw_hub = raw.get("hub")
    hub_cfg: Optional[Dict[str, Any]] = None
    if isinstance(raw_hub, dict):
        h_targets = [str(t).strip() for t in (raw_hub.get("ssh_targets") or []) if str(t).strip()]
        if h_targets:
            hub_cfg = {
                "ssh_targets": h_targets,
                "remote_dir": str(raw_hub.get("remote_dir") or "~/.gemini/agy-hub").strip(),
            }

    raw_sync = raw.get("sync") if isinstance(raw.get("sync"), dict) else {}
    sync_cfg = {
        "debounce_sec": float(raw_sync.get("debounce_sec", DEFAULT_DEBOUNCE_SEC)),
        "max_debounce_wait_sec": float(
            raw_sync.get("max_debounce_wait_sec", DEFAULT_MAX_DEBOUNCE_WAIT_SEC)
        ),
        "hub_poll_interval_sec": float(
            raw_sync.get("hub_poll_interval_sec", DEFAULT_HUB_POLL_INTERVAL_SEC)
        ),
        "sleep_jump_threshold_sec": float(
            raw_sync.get("sleep_jump_threshold_sec", DEFAULT_SLEEP_JUMP_THRESHOLD_SEC)
        ),
        "max_self_rss_mb": int(raw_sync.get("max_self_rss_mb", DEFAULT_MAX_SELF_RSS_MB)),
        "sync_gemini_md": bool(raw_sync.get("sync_gemini_md", True)),
        "sync_config_projects": bool(raw_sync.get("sync_config_projects", True)),
        "remote_python": str(raw_sync.get("remote_python") or "python3").strip(),
        "use_local_rpc": bool(raw_sync.get("use_local_rpc", True)),
        "pending_strategy": str(raw_sync.get("pending_strategy") or "notify").strip(),
        "on_pending_send": str(raw_sync.get("on_pending_send") or "ask").strip(),
        "idle_refresh_sec": float(raw_sync.get("idle_refresh_sec", DEFAULT_IDLE_REFRESH_SEC)),
        "conflict_backup_enabled": bool(raw_sync.get("conflict_backup_enabled", True)),
    }

    raw_cb = raw.get("cold_backup") if isinstance(raw.get("cold_backup"), dict) else {}
    cold_backup_cfg = {
        "enabled": bool(raw_cb.get("enabled", True)),
        "interval_sec": float(raw_cb.get("interval_sec", DEFAULT_COLD_BACKUP_INTERVAL_SEC)),
        "target_dir": str(raw_cb.get("target_dir") or "").strip(),
        "local_mount_rules": raw_cb.get("local_mount_rules")
        if isinstance(raw_cb.get("local_mount_rules"), list)
        else [],
        "network_mount_rules": raw_cb.get("network_mount_rules")
        if isinstance(raw_cb.get("network_mount_rules"), list)
        else [],
    }

    raw_seeds = raw.get("seed_origins") if isinstance(raw.get("seed_origins"), dict) else {}
    seed_origins: Dict[str, str] = {}
    for k, v in raw_seeds.items():
        ks = str(k).strip()
        vs = str(v).strip()
        if ks and vs:
            seed_origins[ks] = vs
            known_set.add(vs)

    return {
        "machine_name": machine_name,
        "known_machines": sorted(known_set),
        "title_prefix_enabled": bool(raw.get("title_prefix_enabled", True)),
        "peers": peers,
        "hub": hub_cfg,
        "sync": sync_cfg,
        "cold_backup": cold_backup_cfg,
        "seed_origins": seed_origins,
    }


def _prompt_with_default(label: str, default: str = "") -> str:
    suffix = (" [%s]" % default) if default else ""
    val = input("%s%s: " % (label, suffix)).strip()
    return val if val else default


def run_init_wizard(args: argparse.Namespace, config_path: Path) -> int:
    """Create ~/.gemini/agy-sync/config.json interactively or via CLI flags."""
    non_interactive = bool(args.yes or args.machine)
    if non_interactive:
        machine_name = (args.machine or "").strip() or "Workstation"
        peer_name = (args.peer_name or "").strip()
        peer_ssh = [s.strip() for s in (args.peer_ssh or []) if s.strip()]
        hub_ssh = [s.strip() for s in (args.hub_ssh or []) if s.strip()]
        hub_dir = (args.hub_dir or "~/.gemini/agy-hub").strip()
        backup_dir = (args.backup_dir or "").strip()
    else:
        print("=== agy-sync Configuration Setup ===")
        default_name = socket.gethostname().split(".")[0] or "Workstation"
        machine_name = _prompt_with_default("1. This machine's short name", default_name)
        peer_name = _prompt_with_default("2. Peer machine name (leave blank for none)", "")
        peer_ssh = []
        if peer_name:
            raw_pssh = _prompt_with_default(
                "   Peer SSH target(s), comma-separated (e.g. user@100.x.y.z)", ""
            )
            peer_ssh = [s.strip() for s in raw_pssh.split(",") if s.strip()]
        raw_hssh = _prompt_with_default(
            "3. Optional 24x7 Relay Hub SSH target(s), comma-separated (blank to disable)", ""
        )
        hub_ssh = [s.strip() for s in raw_hssh.split(",") if s.strip()]
        hub_dir = "~/.gemini/agy-hub"
        if hub_ssh:
            hub_dir = _prompt_with_default("   Remote Hub directory", hub_dir)
        backup_dir = _prompt_with_default(
            "4. Optional cold backup directory path (blank to skip)", ""
        )

    known_machines = [machine_name]
    peers: List[Dict[str, Any]] = []
    if peer_name and peer_ssh:
        peers.append({"name": peer_name, "ssh_targets": peer_ssh})
        if peer_name not in known_machines:
            known_machines.append(peer_name)

    hub_obj: Optional[Dict[str, Any]] = None
    if hub_ssh:
        hub_obj = {"ssh_targets": hub_ssh, "remote_dir": hub_dir}

    cfg_data: Dict[str, Any] = {
        "machine_name": machine_name,
        "known_machines": known_machines,
        "title_prefix_enabled": True,
        "peers": peers,
        "hub": hub_obj,
        "sync": {
            "debounce_sec": DEFAULT_DEBOUNCE_SEC,
            "max_debounce_wait_sec": DEFAULT_MAX_DEBOUNCE_WAIT_SEC,
            "hub_poll_interval_sec": DEFAULT_HUB_POLL_INTERVAL_SEC,
            "sleep_jump_threshold_sec": DEFAULT_SLEEP_JUMP_THRESHOLD_SEC,
            "max_self_rss_mb": DEFAULT_MAX_SELF_RSS_MB,
            "sync_gemini_md": True,
            "sync_config_projects": True,
            "remote_python": "python3",
            "use_local_rpc": True,
            "pending_strategy": "notify",
            "on_pending_send": "ask",
            "idle_refresh_sec": int(DEFAULT_IDLE_REFRESH_SEC),
            "conflict_backup_enabled": True,
        },
        "cold_backup": {
            "enabled": bool(backup_dir),
            "interval_sec": int(DEFAULT_COLD_BACKUP_INTERVAL_SEC),
            "target_dir": backup_dir,
            "local_mount_rules": [],
            "network_mount_rules": [],
        },
        "seed_origins": {},
    }

    atomic_write_json(config_path, cfg_data)
    print("Wrote configuration to %s" % config_path)
    return 0


# ---------------- Timestamps, Origins & Title Prefixes ----------------


def parse_iso_timestamp(value: Optional[str]) -> float:
    if not value:
        return 0.0
    m = ISO_RE.match(value.strip())
    if not m:
        return 0.0
    date_part, time_part, frac_part, tz_part = m.groups()
    micro = int((frac_part or "0").ljust(6, "0")[:6])
    dt = datetime.strptime("%s %s" % (date_part, time_part), "%Y-%m-%d %H:%M:%S").replace(
        microsecond=micro
    )
    if not tz_part or tz_part == "Z":
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        tz_clean = tz_part.replace(":", "")
        sign = 1 if tz_clean[0] == "+" else -1
        hours = int(tz_clean[1:3])
        mins = int(tz_clean[3:5])
        dt = dt.replace(tzinfo=timezone(sign * timedelta(hours=hours, minutes=mins)))
    return dt.timestamp()


def build_prefix_re(known_machines: Set[str]) -> re.Pattern:
    escaped = sorted((re.escape(m) for m in known_machines if m), key=len, reverse=True)
    if not escaped:
        return re.compile(r"(?!x)x")
    return re.compile(r"^(?:\[(?:%s)\]\s*)+" % "|".join(escaped))


def load_origins(cfg: Dict[str, Any], known_machines: Set[str]) -> Dict[str, str]:
    origins: Dict[str, str] = {}
    data = load_json(ORIGINS_FILE, {})
    if isinstance(data, dict):
        for k, v in data.items():
            vs = str(v).strip()
            if vs in known_machines:
                origins[str(k)] = vs
    for cid, mach in (cfg.get("seed_origins") or {}).items():
        if mach in known_machines:
            origins.setdefault(str(cid), mach)
    return origins


def merge_origins_dict(
    base: Dict[str, str],
    incoming: Any,
    known_machines: Set[str],
) -> bool:
    changed = False
    if isinstance(incoming, dict):
        for k, v in incoming.items():
            ks = str(k)
            vs = str(v).strip()
            if vs in known_machines and ks not in base:
                base[ks] = vs
                changed = True
    return changed


def save_origins(origins: Dict[str, str]) -> None:
    atomic_write_json(ORIGINS_FILE, origins)


def format_title_for_machine(
    raw_title: str,
    origin: str,
    this_machine: str,
    prefix_re: re.Pattern,
    title_prefix_enabled: bool = True,
) -> str:
    clean = prefix_re.sub("", (raw_title or "").strip())[:MAX_TITLE_CHARS]
    if not clean:
        return ""
    if not title_prefix_enabled or not origin or origin == this_machine:
        return clean
    return ("[%s] %s" % (origin, clean))[:MAX_TITLE_CHARS]


def _extract_known_prefix(raw_title: str, known_machines: List[str]) -> Optional[str]:
    for m in sorted(known_machines, key=len, reverse=True):
        if raw_title.startswith("[%s] " % m):
            return m
    return None


# ---------------- SSH & Rsync Helpers ----------------


def ssh_base_args(connect_timeout: int = 3) -> List[str]:
    ctl_dir = Path("/tmp/agy-sync-ssh-%d" % os.getuid())
    ctl_dir.mkdir(parents=True, exist_ok=True)
    try:
        ctl_dir.chmod(0o700)
    except Exception:
        pass
    return [
        "ssh",
        "-o", "BatchMode=yes",
        "-o", "ConnectTimeout=%d" % connect_timeout,
        "-o", "ServerAliveInterval=15",
        "-o", "ServerAliveCountMax=2",
        "-o", "StrictHostKeyChecking=accept-new",
        "-o", "ControlMaster=auto",
        "-o", "ControlPath=%s/%%C" % str(ctl_dir),
        "-o", "ControlPersist=600",
    ]


def ssh_shell_opt_str(connect_timeout: int = 4) -> str:
    return " ".join(shlex.quote(a) for a in ssh_base_args(connect_timeout))


def check_ssh_host(target: str, timeout: int = 2) -> bool:
    cmd = ssh_base_args(timeout) + [target, "true"]
    try:
        res = subprocess.run(
            cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=timeout + 4
        )
        return res.returncode == 0
    except Exception:
        return False


def pick_reachable_ssh(candidates: List[str], timeout: int = 2) -> Optional[str]:
    for target in candidates:
        if check_ssh_host(target, timeout=timeout):
            return target
    return None


def run_rsync(
    src: str,
    dst: str,
    ssh_opt: Optional[str] = None,
    excludes: Optional[List[str]] = None,
    update: bool = True,
    delete: bool = False,
    timeout: int = 45,
) -> bool:
    cmd = ["rsync", "-az"]
    if update:
        cmd.append("--update")
    if delete:
        cmd.append("--delete")
    if ssh_opt:
        cmd.extend(["-e", ssh_opt])
    for pat in excludes or []:
        cmd.extend(["--exclude", pat])
    cmd.extend([src, dst])
    try:
        res = subprocess.run(
            cmd,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            timeout=timeout,
        )
        return res.returncode == 0
    except Exception:
        return False


# ---------------- Local Language Server Introspection ----------------


def _discover_local_ls_daemon() -> List[Dict[str, Any]]:
    """Return alive local language_server entries from daemon/hub_*.json, newest first."""
    daemon_dir = LOCAL_AGY / "daemon"
    if not daemon_dir.exists():
        return []
    try:
        hubs = sorted(daemon_dir.glob("hub_*.json"), key=lambda p: p.stat().st_mtime, reverse=True)
    except OSError:
        return []
    alive: List[Dict[str, Any]] = []
    for hub_file in hubs:
        info = load_json(hub_file, None)
        if not isinstance(info, dict):
            continue
        pid = info.get("pid")
        port = info.get("httpPort")
        token = info.get("csrfToken")
        if not pid or not port or not token:
            continue
        try:
            os.kill(int(pid), 0)
            alive.append(
                {
                    "pid": int(pid),
                    "httpPort": int(port),
                    "address": "127.0.0.1:%d" % int(port),
                    "csrfToken": str(token),
                }
            )
        except OSError:
            continue
    return alive


def get_running_ls_info(use_local_rpc: bool = True) -> Optional[Dict[str, Any]]:
    """Return {'pid', 'address', 'csrfToken'} if local Antigravity language_server RPC is enabled & alive."""
    if not use_local_rpc:
        return None

    alive_daemons = _discover_local_ls_daemon()

    env_addr = os.environ.get("ANTIGRAVITY_LS_ADDRESS", "").strip()
    env_token = os.environ.get("ANTIGRAVITY_CSRF_TOKEN", "").strip()
    if env_addr and env_token:
        matched_pid: Optional[int] = None
        env_port_str = env_addr.rsplit(":", 1)[-1] if ":" in env_addr else ""
        for entry in alive_daemons:
            if env_port_str and str(entry["httpPort"]) == env_port_str:
                matched_pid = entry["pid"]
                break
        if matched_pid is None and alive_daemons:
            matched_pid = alive_daemons[0]["pid"]
        return {"pid": matched_pid, "address": env_addr, "csrfToken": env_token}

    if alive_daemons:
        top = alive_daemons[0]
        return {"pid": top["pid"], "address": top["address"], "csrfToken": top["csrfToken"]}
    return None


def ls_rpc_post(
    ls_info: Dict[str, Any], path: str, payload: Dict[str, Any], timeout: float = 2.5
) -> Optional[Dict[str, Any]]:
    url = "http://%s%s" % (ls_info["address"], path)
    body = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=body,
        headers={
            "Content-Type": "application/json",
            "Connect-Protocol-Version": "1",
            "x-antigravity-csrf-token": ls_info["csrfToken"],
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except Exception:
        return None


def get_busy_local_conversations(ls_info: Optional[Dict[str, Any]]) -> Set[str]:
    """Identify conversations open in language_server FDs, recently written, or actively running.

    Protecting open language_server FDs prevents replacing a SQLite inode underneath a running
    language_server that remains pinned to the unlinked old inode in RAM. Deferred updates are
    safely staged in pending/ and applied via --apply-pending or idle_auto_refresh.
    """
    busy: Set[str] = set()
    convs_dir = LOCAL_AGY / "conversations"

    # 1. Recently modified DB/WAL within last 30s (or non-empty WAL written within 60s)
    now = time.time()
    if convs_dir.exists():
        for db_file in convs_dir.glob("*.db"):
            cid = db_file.stem
            if not UUID_RE.match(cid):
                continue
            mtime = get_effective_mtime(db_file)
            if (now - mtime) < 30.0:
                busy.add(cid)
                continue
            wal = Path(str(db_file) + "-wal")
            try:
                if wal.exists():
                    wst = wal.stat()
                    if wst.st_size > 0 and (now - wst.st_mtime) < 60.0:
                        busy.add(cid)
            except OSError:
                pass

    if not ls_info:
        return busy

    # 2. Protect open file descriptors held by local language_server (macOS lsof / Linux /proc/<pid>/fd)
    if ls_info.get("pid"):
        prefix = str(convs_dir) + "/"
        pid_str = str(ls_info["pid"])
        proc_fd_dir = Path("/proc/%s/fd" % pid_str)
        if proc_fd_dir.exists():
            try:
                for fd_entry in proc_fd_dir.iterdir():
                    try:
                        target = os.readlink(str(fd_entry))
                    except OSError:
                        continue
                    if target.startswith(prefix):
                        fname = target[len(prefix) :]
                        for suffix in (".db-wal", ".db-shm", ".db"):
                            if fname.endswith(suffix):
                                cid = fname[: -len(suffix)]
                                if UUID_RE.match(cid):
                                    busy.add(cid)
                                break
            except OSError:
                pass
        else:
            lsof_bin = shutil.which("lsof") or (
                "/usr/sbin/lsof" if os.path.exists("/usr/sbin/lsof") else None
            )
            if lsof_bin:
                try:
                    out = subprocess.check_output(
                        [lsof_bin, "-Fn", "-p", pid_str],
                        text=True,
                        stderr=subprocess.DEVNULL,
                    )
                    for line in out.splitlines():
                        if line.startswith("n" + prefix):
                            fname = line[1 + len(prefix) :]
                            for suffix in (".db-wal", ".db-shm", ".db"):
                                if fname.endswith(suffix):
                                    cid = fname[: -len(suffix)]
                                    if UUID_RE.match(cid):
                                        busy.add(cid)
                                    break
                except Exception:
                    pass

    # 3. Check actively running conversations via official ConversationService/ListConversations
    resp = ls_rpc_post(
        ls_info,
        "/product.v1.ConversationService/ListConversations",
        {"pageSize": 100, "includeArchived": False},
        timeout=2.0,
    )
    if isinstance(resp, dict):
        for conv in resp.get("conversations") or []:
            if not isinstance(conv, dict):
                continue
            cid = str(conv.get("id") or "")
            run_state = str((conv.get("state") or {}).get("runState") or "")
            if UUID_RE.match(cid) and run_state in ("RUN_STATE_RUNNING", "RUN_STATE_CANCELLING"):
                busy.add(cid)

    return busy


def get_running_conversation_ids(ls_info: Optional[Dict[str, Any]]) -> Set[str]:
    """Return ONLY conversations currently in RUN_STATE_RUNNING or RUN_STATE_CANCELLING."""
    running: Set[str] = set()
    if not ls_info:
        return running
    resp = ls_rpc_post(
        ls_info,
        "/product.v1.ConversationService/ListConversations",
        {"pageSize": 100, "includeArchived": False},
        timeout=2.0,
    )
    if isinstance(resp, dict):
        for conv in resp.get("conversations") or []:
            if not isinstance(conv, dict):
                continue
            cid = str(conv.get("id") or "")
            run_state = str((conv.get("state") or {}).get("runState") or "")
            if UUID_RE.match(cid) and run_state in ("RUN_STATE_RUNNING", "RUN_STATE_CANCELLING"):
                running.add(cid)
    return running


def get_system_idle_seconds() -> Optional[float]:
    """Return hardware keyboard/mouse idle seconds on macOS (IOHIDSystem) or Linux (xprintidle)."""
    if sys.platform == "darwin":
        try:
            out = subprocess.check_output(
                ["/usr/sbin/ioreg", "-c", "IOHIDSystem"],
                text=True,
                stderr=subprocess.DEVNULL,
                timeout=3,
            )
            m = re.search(r'"HIDIdleTime"\s*=\s*(\d+)', out)
            if m:
                return int(m.group(1)) / 1_000_000_000.0
        except Exception:
            return None
    else:
        xidle = shutil.which("xprintidle")
        if xidle:
            try:
                out = subprocess.check_output([xidle], text=True, stderr=subprocess.DEVNULL, timeout=3).strip()
                if out.isdigit():
                    return int(out) / 1000.0
            except Exception:
                return None
    return None


def send_desktop_notification(title: str, message: str) -> None:
    """Send a lightweight, non-blocking OS desktop notification."""
    if sys.platform == "darwin":
        safe_title = title.replace("\\", "\\\\").replace('"', '\\"')
        safe_msg = message.replace("\\", "\\\\").replace('"', '\\"')
        try:
            subprocess.run(
                ["/usr/bin/osascript", "-e", 'display notification "%s" with title "%s"' % (safe_msg, safe_title)],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=3,
            )
        except Exception:
            pass
    else:
        ns = shutil.which("notify-send")
        if ns:
            try:
                subprocess.run([ns, title, message], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=3)
            except Exception:
                pass


def backup_before_overwrite(dst_db: Path, cid: str) -> Optional[Path]:
    """Archive displaced local DB into conflict-backups/ and prune backups older than 7 days."""
    if not dst_db.exists():
        return None
    try:
        if dst_db.stat().st_size <= 0:
            return None
        CONFLICT_BACKUP_DIR.mkdir(parents=True, exist_ok=True)
        stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        backup_path = CONFLICT_BACKUP_DIR / ("%s_%s.db" % (cid, stamp))
        shutil.copy2(str(dst_db), str(backup_path))
        cutoff = time.time() - CONFLICT_BACKUP_RETENTION_SEC
        for old in CONFLICT_BACKUP_DIR.glob("*.db"):
            try:
                if old.stat().st_mtime < cutoff:
                    old.unlink()
            except OSError:
                pass
        return backup_path
    except Exception:
        return None


def notify_ls_title_update(ls_info: Optional[Dict[str, Any]], cid: str, title: str) -> None:
    if not ls_info or not title:
        return
    ls_rpc_post(
        ls_info,
        "/product.v1.ConversationService/UpdateConversation",
        {"conversationId": cid, "annotations": {"title": title}},
        timeout=2.0,
    )


# ---------------- SQLite Safe Snapshot & Catalog Inspection ----------------


def get_effective_mtime(db_path: Path) -> float:
    if not db_path.exists():
        return 0.0
    try:
        m = db_path.stat().st_mtime
    except OSError:
        return 0.0
    wal = Path(str(db_path) + "-wal")
    if wal.exists():
        try:
            st = wal.stat()
            if st.st_size > 0:
                m = max(m, st.st_mtime)
        except OSError:
            pass
    return m


def sqlite_backup_snapshot(src_db: Path, dst_db: Path, mtime: Optional[float] = None) -> None:
    """Create a clean, standalone, WAL-free SQLite snapshot via online backup API."""
    dst_db.parent.mkdir(parents=True, exist_ok=True)
    tmp_db = dst_db.parent / (".staging_%d_%s.tmp" % (os.getpid(), dst_db.name))
    if tmp_db.exists():
        tmp_db.unlink()
    src_conn = sqlite3.connect(str(src_db), timeout=10.0)
    dst_conn = sqlite3.connect(str(tmp_db), timeout=10.0)
    try:
        src_conn.backup(dst_conn, pages=200, sleep=0.005)
    finally:
        dst_conn.close()
        src_conn.close()
    # Convert snapshot to DELETE journal mode so no -wal/-shm sidecars are needed when placed
    clean_conn = sqlite3.connect(str(tmp_db), timeout=5.0)
    try:
        clean_conn.execute("PRAGMA journal_mode=DELETE;")
        clean_conn.commit()
    except Exception:
        pass
    finally:
        clean_conn.close()
    if mtime is not None:
        os.utime(str(tmp_db), (mtime, mtime))
    os.replace(str(tmp_db), str(dst_db))


def read_local_catalog(
    this_machine: str,
    origins: Dict[str, str],
    known_machines: List[str],
    prefix_re: re.Pattern,
    imported_watermarks: Optional[Dict[str, List[Any]]] = None,
) -> Tuple[Dict[str, Dict[str, Any]], bool]:
    """Read local conversation_summaries.db directly (WAL-safe, 0 disk writes)."""
    summaries_db = LOCAL_AGY / "conversation_summaries.db"
    convs_dir = LOCAL_AGY / "conversations"
    ann_dir = LOCAL_AGY / "annotations"
    catalog: Dict[str, Dict[str, Any]] = {}
    origins_changed = False
    imp_wm = imported_watermarks or {}

    if summaries_db.exists():
        conn = sqlite3.connect(str(summaries_db), timeout=5.0)
        try:
            rows = conn.execute(
                "SELECT conversation_id, title, step_count, last_modified_time, status, source, workspace_uris "
                "FROM conversation_summaries"
            ).fetchall()
        finally:
            conn.close()

        for cid, title, steps, lmt_str, status, source, ws_uris in rows:
            if not cid or not UUID_RE.match(str(cid)):
                continue
            if source == "CORTEX_TRAJECTORY_SOURCE_CLI":
                continue
            db_file = convs_dir / ("%s.db" % cid)
            pb_file = convs_dir / ("%s.pb" % cid)
            if not db_file.exists() and not pb_file.exists():
                continue

            raw_title = str(title or "")
            if not raw_title:
                ann_file = ann_dir / ("%s.pbtxt" % cid)
                if ann_file.exists():
                    raw_title = extract_pbtxt_title(safe_read_small_text(ann_file))

            if cid not in origins:
                detected_origin = _extract_known_prefix(raw_title, known_machines)
                origins[cid] = detected_origin if detected_origin else this_machine
                origins_changed = True

            lmt_epoch = parse_iso_timestamp(lmt_str)
            try:
                file_mtime = get_effective_mtime(db_file) if db_file.exists() else pb_file.stat().st_mtime
            except OSError:
                file_mtime = 0.0
            eff_epoch = lmt_epoch if lmt_epoch > 0 else file_mtime
            eff_steps = int(steps or 0)

            # Respect already-imported DB watermark when running LS hasn't flushed step_count/mtime yet
            wm = imp_wm.get(cid)
            if isinstance(wm, list) and len(wm) >= 2 and int(wm[0]) >= eff_steps:
                eff_steps = max(eff_steps, int(wm[0]))
                eff_epoch = max(eff_epoch, float(wm[1]))

            catalog[cid] = {
                "cid": cid,
                "steps": eff_steps,
                "mtime": round(eff_epoch, 3),
                "last_modified_time": str(lmt_str or ""),
                "status": str(status or ""),
                "source": str(source or ""),
                "workspace_uris": str(ws_uris or ""),
                "title": prefix_re.sub("", raw_title).strip()[:MAX_TITLE_CHARS],
                "origin": origins[cid],
                "has_db": db_file.exists(),
                "has_pb": pb_file.exists() and not db_file.exists(),
            }

    # Include already-imported conversations present on disk that a running language_server
    # has not yet indexed into conversation_summaries.db (prevents repeated Hub re-pulls).
    for cid, wm in imp_wm.items():
        if cid in catalog or not UUID_RE.match(str(cid)):
            continue
        if not (isinstance(wm, list) and len(wm) >= 2):
            continue
        db_file = convs_dir / ("%s.db" % cid)
        pb_file = convs_dir / ("%s.pb" % cid)
        if not db_file.exists() and not pb_file.exists():
            continue
        ann_file = ann_dir / ("%s.pbtxt" % cid)
        raw_title = extract_pbtxt_title(safe_read_small_text(ann_file)) if ann_file.exists() else ""
        if cid not in origins:
            detected_origin = _extract_known_prefix(raw_title, known_machines)
            origins[cid] = detected_origin if detected_origin else this_machine
            origins_changed = True
        catalog[cid] = {
            "cid": cid,
            "steps": int(wm[0]),
            "mtime": round(float(wm[1]), 3),
            "last_modified_time": "",
            "status": "CASCADE_RUN_STATUS_IDLE",
            "source": "",
            "workspace_uris": "",
            "title": prefix_re.sub("", raw_title).strip()[:MAX_TITLE_CHARS],
            "origin": origins[cid],
            "has_db": db_file.exists(),
            "has_pb": pb_file.exists() and not db_file.exists(),
        }

    return catalog, origins_changed


def is_remote_newer(remote_meta: Dict[str, Any], local_meta: Optional[Dict[str, Any]]) -> bool:
    if local_meta is None:
        return True
    r_steps = int(remote_meta.get("steps", 0))
    l_steps = int(local_meta.get("steps", 0))
    if r_steps != l_steps:
        return r_steps > l_steps
    r_mtime = float(remote_meta.get("mtime", 0.0))
    l_mtime = float(local_meta.get("mtime", 0.0))
    return r_mtime > (l_mtime + 2.0)


# ---------------- Import Bundle Into Local Antigravity ----------------


def _offline_upsert_summary_row(cid: str, display_title: str, meta: Dict[str, Any]) -> None:
    summaries_db = LOCAL_AGY / "conversation_summaries.db"
    if not summaries_db.exists():
        return
    lmt = str(meta.get("last_modified_time") or datetime.now(timezone.utc).isoformat())
    steps = int(meta.get("steps") or 0)
    conn = sqlite3.connect(str(summaries_db), timeout=5.0)
    try:
        cur = conn.execute(
            "SELECT step_count FROM conversation_summaries WHERE conversation_id = ?",
            (cid,),
        ).fetchone()
        if cur is not None:
            conn.execute(
                "UPDATE conversation_summaries SET title = ?, step_count = ?, last_modified_time = ?, "
                "status = 'CASCADE_RUN_STATUS_IDLE', not_fully_idle = 0 WHERE conversation_id = ?",
                (display_title, steps, lmt, cid),
            )
            conn.commit()
    except Exception:
        pass
    finally:
        conn.close()


def import_conversation_bundle(
    bundle_root: Path,
    cid: str,
    meta: Dict[str, Any],
    this_machine: str,
    origins: Dict[str, str],
    busy_cids: Set[str],
    ls_info: Optional[Dict[str, Any]],
    known_machines: Set[str],
    prefix_re: re.Pattern,
    title_prefix_enabled: bool = True,
    allow_defer_to_pending: bool = True,
    verbose: bool = False,
) -> str:
    """Import a single conversation from bundle_root into LOCAL_AGY.

    Returns 'imported', 'deferred', or 'skipped'.
    """
    src_db = bundle_root / "conversations" / ("%s.db" % cid)
    src_pb = bundle_root / "conversations" / ("%s.pb" % cid)
    if not src_db.exists() and not src_pb.exists():
        return "skipped"

    raw_origin = str(meta.get("origin") or "").strip()
    origin = raw_origin if raw_origin in known_machines else (
        origins.get(cid) or this_machine
    )
    if origin in known_machines and cid not in origins:
        origins[cid] = origin

    # Protect active/loaded conversations in local language_server RAM
    if cid in busy_cids:
        if allow_defer_to_pending:
            PENDING_DIR.mkdir(parents=True, exist_ok=True)
            (PENDING_DIR / "conversations").mkdir(parents=True, exist_ok=True)
            (PENDING_DIR / "annotations").mkdir(parents=True, exist_ok=True)
            (PENDING_DIR / "chapter_titles").mkdir(parents=True, exist_ok=True)
            (PENDING_DIR / "meta").mkdir(parents=True, exist_ok=True)
            if src_db.exists():
                shutil.copy2(str(src_db), str(PENDING_DIR / "conversations" / src_db.name))
            if src_pb.exists():
                shutil.copy2(str(src_pb), str(PENDING_DIR / "conversations" / src_pb.name))
            src_ann = bundle_root / "annotations" / ("%s.pbtxt" % cid)
            if src_ann.exists():
                shutil.copy2(str(src_ann), str(PENDING_DIR / "annotations" / src_ann.name))
            src_chap = bundle_root / "chapter_titles" / ("%s.pb" % cid)
            if src_chap.exists():
                shutil.copy2(str(src_chap), str(PENDING_DIR / "chapter_titles" / src_chap.name))
            src_brain = bundle_root / "brain" / cid
            if src_brain.exists():
                run_rsync(
                    "%s/" % str(src_brain),
                    "%s/" % str(PENDING_DIR / "brain" / cid),
                    excludes=BRAIN_EXCLUDES,
                    update=True,
                )
            atomic_write_json(PENDING_DIR / "meta" / ("%s.json" % cid), meta)
            log(
                "Deferred active conversation %s (%d steps) to pending/"
                % (cid[:8], int(meta.get("steps", 0))),
                True,
                verbose,
            )
            return "deferred"
        return "skipped"

    LOCAL_AGY.mkdir(parents=True, exist_ok=True)
    local_convs = LOCAL_AGY / "conversations"
    local_ann = LOCAL_AGY / "annotations"
    local_chap = LOCAL_AGY / "chapter_titles"
    local_convs.mkdir(parents=True, exist_ok=True)
    local_ann.mkdir(parents=True, exist_ok=True)
    local_chap.mkdir(parents=True, exist_ok=True)

    # 1. Prepare popup-free annotations/<cid>.pbtxt FIRST (before placing .db!)
    raw_title = str(meta.get("title") or "")
    src_ann_file = bundle_root / "annotations" / ("%s.pbtxt" % cid)
    dst_ann_file = local_ann / ("%s.pbtxt" % cid)
    base_pbtxt = ""
    if dst_ann_file.exists() and dst_ann_file.stat().st_size <= MAX_META_FILE_BYTES:
        base_pbtxt = safe_read_small_text(dst_ann_file)
    elif src_ann_file.exists() and src_ann_file.stat().st_size <= MAX_META_FILE_BYTES:
        base_pbtxt = safe_read_small_text(src_ann_file)

    if not raw_title and base_pbtxt:
        extracted = extract_pbtxt_title(base_pbtxt)
        if extracted:
            raw_title = prefix_re.sub("", extracted).strip()

    display_title = format_title_for_machine(
        raw_title,
        origins.get(cid, origin),
        this_machine,
        prefix_re,
        title_prefix_enabled=title_prefix_enabled,
    )
    remote_mtime = float(meta.get("mtime") or time.time())
    view_sec = int(max(time.time(), remote_mtime)) + 5
    new_pbtxt = build_updated_pbtxt(base_pbtxt, display_title, view_sec)
    atomic_write_text(dst_ann_file, new_pbtxt)

    # 2. Copy chapter_titles/<cid>.pb if newer
    src_chap_file = bundle_root / "chapter_titles" / ("%s.pb" % cid)
    dst_chap_file = local_chap / ("%s.pb" % cid)
    if src_chap_file.exists():
        if not dst_chap_file.exists() or src_chap_file.stat().st_mtime > dst_chap_file.stat().st_mtime:
            tmp_c = local_chap / (".staging_%d_%s.tmp" % (os.getpid(), cid))
            shutil.copy2(str(src_chap_file), str(tmp_c))
            os.replace(str(tmp_c), str(dst_chap_file))

    # 3. Copy brain/<cid>/ if present in bundle
    src_brain_cid = bundle_root / "brain" / cid
    if src_brain_cid.exists():
        run_rsync(
            "%s/" % str(src_brain_cid),
            "%s/" % str(LOCAL_AGY / "brain" / cid),
            excludes=BRAIN_EXCLUDES,
            update=True,
        )

    # 4. Atomically place conversations/<cid>.db preserving true conversation timestamp
    lmt_epoch = parse_iso_timestamp(str(meta.get("last_modified_time") or ""))
    base_mtime = lmt_epoch if lmt_epoch > 0 else remote_mtime
    if src_db.exists():
        dst_db = local_convs / ("%s.db" % cid)
        target_mtime = base_mtime
        if dst_db.exists():
            # Preserve displaced local DB in conflict-backups/ if it differs in size (divergence guard)
            try:
                if dst_db.stat().st_size != src_db.stat().st_size:
                    backup_before_overwrite(dst_db, cid)
            except OSError:
                pass
            cur_st_mtime = dst_db.stat().st_mtime
            if target_mtime <= cur_st_mtime:
                target_mtime = cur_st_mtime + 1.0
        tmp_db = local_convs / (".staging_%d_%s.tmp" % (os.getpid(), cid))
        shutil.copy2(str(src_db), str(tmp_db))
        os.utime(str(tmp_db), (target_mtime, target_mtime))
        # Safe to clean stale sidecars because cid is verified NOT in busy_cids
        for sidecar in (Path(str(dst_db) + "-wal"), Path(str(dst_db) + "-shm")):
            if sidecar.exists():
                try:
                    sidecar.unlink()
                except OSError:
                    pass
        os.replace(str(tmp_db), str(dst_db))
    elif src_pb.exists():
        dst_pb = local_convs / ("%s.pb" % cid)
        target_mtime = base_mtime
        if dst_pb.exists() and target_mtime <= dst_pb.stat().st_mtime:
            target_mtime = dst_pb.stat().st_mtime + 1.0
        tmp_pb = local_convs / (".staging_%d_%s.tmp" % (os.getpid(), cid))
        shutil.copy2(str(src_pb), str(tmp_pb))
        os.utime(str(tmp_pb), (target_mtime, target_mtime))
        os.replace(str(tmp_pb), str(dst_pb))

    # 5. Live sidebar notification or offline summary upsert
    if ls_info is None:
        _offline_upsert_summary_row(cid, display_title, meta)
    else:
        if display_title:
            time.sleep(0.15)
            notify_ls_title_update(ls_info, cid, display_title)

    return "imported"


def _remove_bundle_cid_files(bundle_dir: Path, cid: str) -> None:
    for rel in (
        Path("meta") / ("%s.json" % cid),
        Path("conversations") / ("%s.db" % cid),
        Path("conversations") / ("%s.pb" % cid),
        Path("annotations") / ("%s.pbtxt" % cid),
        Path("chapter_titles") / ("%s.pb" % cid),
    ):
        p = bundle_dir / rel
        if p.exists():
            try:
                p.unlink()
            except OSError:
                pass
    bdir = bundle_dir / "brain" / cid
    if bdir.exists():
        shutil.rmtree(str(bdir), ignore_errors=True)


def drain_bundle_dir(
    bundle_dir: Path,
    label: str,
    local_catalog: Dict[str, Dict[str, Any]],
    this_machine: str,
    origins: Dict[str, str],
    busy_cids: Set[str],
    ls_info: Optional[Dict[str, Any]],
    imported_watermarks: Dict[str, List[Any]],
    known_machines: Set[str],
    prefix_re: re.Pattern,
    title_prefix_enabled: bool,
    cleanup_consumed: bool,
    allow_defer: bool,
    state: Optional[Dict[str, Any]] = None,
    verbose: bool = False,
) -> int:
    """Process any conversations sitting in inbox/ or pending/."""
    meta_dir = bundle_dir / "meta"
    if not meta_dir.exists():
        return 0

    imported_count = 0
    for meta_file in sorted(meta_dir.glob("*.json")):
        meta = load_json(meta_file, None)
        if not isinstance(meta, dict):
            if cleanup_consumed:
                try:
                    meta_file.unlink()
                except OSError:
                    pass
            continue
        cid = str(meta.get("cid") or meta_file.stem)
        if not UUID_RE.match(cid):
            continue

        loc_meta = local_catalog.get(cid)
        if not is_remote_newer(meta, loc_meta):
            if cleanup_consumed:
                _remove_bundle_cid_files(bundle_dir, cid)
            continue
        if is_loop_guard_blocked(state, cid, meta):
            continue

        res = import_conversation_bundle(
            bundle_dir,
            cid,
            meta,
            this_machine,
            origins,
            busy_cids,
            ls_info,
            known_machines=known_machines,
            prefix_re=prefix_re,
            title_prefix_enabled=title_prefix_enabled,
            allow_defer_to_pending=allow_defer,
            verbose=verbose,
        )
        if res == "imported":
            imported_count += 1
            local_catalog[cid] = meta
            wm_val = [int(meta.get("steps", 0)), float(meta.get("mtime", 0.0))]
            imported_watermarks[cid] = wm_val
            # Advance peer watermarks to prevent echoing an imported conversation right back
            if isinstance(state, dict):
                peers_wm = state.setdefault("peers", {})
                if isinstance(peers_wm, dict):
                    for pw_dict in peers_wm.values():
                        if isinstance(pw_dict, dict):
                            cur_pw = pw_dict.get(cid)
                            cur_meta = {"steps": cur_pw[0], "mtime": cur_pw[1]} if isinstance(cur_pw, list) and len(cur_pw) >= 2 else None
                            if is_remote_newer(meta, cur_meta):
                                pw_dict[cid] = list(wm_val)
            record_import_attempt(state, cid, meta)
            if cleanup_consumed:
                _remove_bundle_cid_files(bundle_dir, cid)
        elif res == "deferred" and cleanup_consumed and bundle_dir != PENDING_DIR:
            _remove_bundle_cid_files(bundle_dir, cid)

    if imported_count > 0:
        log("Imported %d conversation(s) from %s" % (imported_count, label), verbose=verbose)
    return imported_count


# ---------------- Hub Pull & Multi-Peer Push ----------------


def fetch_hub_manifest(hub_host: str, hub_remote_dir: str) -> Tuple[Dict[str, Any], Dict[str, str]]:
    q_dir = shlex.quote(hub_remote_dir)
    if hub_remote_dir.startswith("~/"):
        # Preserve remote ~ expansion cleanly
        q_dir = '"$HOME"/%s' % shlex.quote(hub_remote_dir[2:])
    elif hub_remote_dir == "~":
        q_dir = '"$HOME"'
    remote_cmd = (
        "cat %s/manifest.json 2>/dev/null; printf '\\n---ORIGINS---\\n'; "
        "cat %s/origins.json 2>/dev/null || true"
    ) % (q_dir, q_dir)
    cmd = ssh_base_args(3) + [hub_host, remote_cmd]
    try:
        res = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, timeout=8)
        if res.returncode != 0:
            return {}, {}
        parts = res.stdout.split("\n---ORIGINS---\n", 1)
        manifest = json.loads(parts[0].strip()) if parts[0].strip() else {}
        origins = json.loads(parts[1].strip()) if len(parts) > 1 and parts[1].strip() else {}
        return (
            manifest if isinstance(manifest, dict) else {},
            origins if isinstance(origins, dict) else {},
        )
    except Exception:
        return {}, {}


def pull_deltas_from_hub(
    hub_host: str,
    hub_remote_dir: str,
    hub_manifest: Dict[str, Any],
    local_catalog: Dict[str, Dict[str, Any]],
    this_machine: str,
    origins: Dict[str, str],
    busy_cids: Set[str],
    ls_info: Optional[Dict[str, Any]],
    imported_watermarks: Dict[str, List[Any]],
    known_machines: Set[str],
    prefix_re: re.Pattern,
    title_prefix_enabled: bool,
    sync_gemini_md: bool = True,
    sync_config_projects: bool = True,
    state: Optional[Dict[str, Any]] = None,
    verbose: bool = False,
) -> int:
    hub_convs = hub_manifest.get("conversations") or {}
    if not isinstance(hub_convs, dict):
        return 0

    needed: List[Tuple[str, Dict[str, Any]]] = []
    for cid, r_meta in hub_convs.items():
        if not UUID_RE.match(str(cid)) or not isinstance(r_meta, dict):
            continue
        if not is_remote_newer(r_meta, local_catalog.get(cid)):
            continue
        if is_loop_guard_blocked(state, cid, r_meta):
            continue
        pend_meta_file = PENDING_DIR / "meta" / ("%s.json" % cid)
        if pend_meta_file.exists():
            pend_meta = load_json(pend_meta_file, None)
            if isinstance(pend_meta, dict) and not is_remote_newer(r_meta, pend_meta):
                continue
        needed.append((cid, r_meta))

    ssh_opt = ssh_shell_opt_str(4)

    if sync_gemini_md or sync_config_projects:
        with tempfile.TemporaryDirectory(prefix="agy_hub_aux_") as aux_td:
            aux_p = Path(aux_td)
            if sync_gemini_md:
                if run_rsync(
                    "%s:%s/GEMINI.md" % (hub_host, hub_remote_dir),
                    "%s/" % str(aux_p),
                    ssh_opt=ssh_opt,
                    timeout=10,
                ):
                    src_gm = aux_p / "GEMINI.md"
                    dst_gm = GEMINI_DIR / "GEMINI.md"
                    if src_gm.exists() and (
                        not dst_gm.exists() or src_gm.stat().st_mtime > dst_gm.stat().st_mtime + 1.0
                    ):
                        shutil.copy2(str(src_gm), str(dst_gm))
            if sync_config_projects:
                run_rsync(
                    "%s:%s/config/projects/" % (hub_host, hub_remote_dir),
                    "%s/" % str(LOCAL_CFG_PROJECTS),
                    ssh_opt=ssh_opt,
                    excludes=AUX_EXCLUDES,
                    update=True,
                    timeout=15,
                )

    if not needed:
        return 0

    imported = 0
    with tempfile.TemporaryDirectory(prefix="agy_hub_pull_") as td:
        bundle = Path(td)
        (bundle / "conversations").mkdir(parents=True, exist_ok=True)
        (bundle / "annotations").mkdir(parents=True, exist_ok=True)
        (bundle / "chapter_titles").mkdir(parents=True, exist_ok=True)
        (bundle / "brain").mkdir(parents=True, exist_ok=True)

        for cid, r_meta in needed:
            ext = "db" if r_meta.get("has_db", True) else "pb"
            ok = run_rsync(
                "%s:%s/conversations/%s.%s" % (hub_host, hub_remote_dir, cid, ext),
                "%s/" % str(bundle / "conversations"),
                ssh_opt=ssh_opt,
                update=False,
                timeout=30,
            )
            if not ok:
                continue
            run_rsync(
                "%s:%s/annotations/%s.pbtxt" % (hub_host, hub_remote_dir, cid),
                "%s/" % str(bundle / "annotations"),
                ssh_opt=ssh_opt,
                update=False,
                timeout=10,
            )
            run_rsync(
                "%s:%s/chapter_titles/%s.pb" % (hub_host, hub_remote_dir, cid),
                "%s/" % str(bundle / "chapter_titles"),
                ssh_opt=ssh_opt,
                update=False,
                timeout=10,
            )
            run_rsync(
                "%s:%s/brain/%s/" % (hub_host, hub_remote_dir, cid),
                "%s/" % str(bundle / "brain" / cid),
                ssh_opt=ssh_opt,
                excludes=BRAIN_EXCLUDES,
                update=True,
                timeout=30,
            )
            res = import_conversation_bundle(
                bundle,
                cid,
                r_meta,
                this_machine,
                origins,
                busy_cids,
                ls_info,
                known_machines=known_machines,
                prefix_re=prefix_re,
                title_prefix_enabled=title_prefix_enabled,
                allow_defer_to_pending=True,
                verbose=verbose,
            )
            if res == "imported":
                imported += 1
                local_catalog[cid] = r_meta
                wm_val = [int(r_meta.get("steps", 0)), float(r_meta.get("mtime", 0.0))]
                imported_watermarks[cid] = wm_val
                if isinstance(state, dict):
                    peers_wm = state.setdefault("peers", {})
                    if isinstance(peers_wm, dict):
                        for pw_dict in peers_wm.values():
                            if isinstance(pw_dict, dict):
                                cur_pw = pw_dict.get(cid)
                                cur_meta = {"steps": cur_pw[0], "mtime": cur_pw[1]} if isinstance(cur_pw, list) and len(cur_pw) >= 2 else None
                                if is_remote_newer(r_meta, cur_meta):
                                    pw_dict[cid] = list(wm_val)
                record_import_attempt(state, cid, r_meta)

    if imported > 0:
        log("Imported %d conversation(s) from Hub (%s)" % (imported, hub_host), verbose=verbose)
    return imported


def _ensure_remote_hub_dirs(hub_host: str, hub_remote_dir: str) -> None:
    if hub_remote_dir.startswith("~/"):
        base = '"$HOME"/%s' % shlex.quote(hub_remote_dir[2:])
    elif hub_remote_dir == "~":
        base = '"$HOME"'
    else:
        base = shlex.quote(hub_remote_dir)
    cmd = ssh_base_args(4) + [
        hub_host,
        "mkdir -p %s/conversations %s/annotations %s/chapter_titles %s/brain %s/config/projects"
        % (base, base, base, base, base),
    ]
    subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=8)


def push_deltas(
    local_catalog: Dict[str, Dict[str, Any]],
    origins: Dict[str, str],
    state: Dict[str, Any],
    cfg: Dict[str, Any],
    hub_host: Optional[str],
    hub_remote_dir: str,
    hub_manifest: Dict[str, Any],
    reachable_peers: List[Tuple[str, str]],
    include_running: bool = False,
    force_all: bool = False,
    verbose: bool = False,
) -> Tuple[int, int]:
    """Export only changed conversations to transient temp dir and push to Hub + reachable Peers."""
    if not hub_host and not reachable_peers:
        log("Neither Hub nor any Peer reachable; skipping push", True, verbose)
        return 0, 0

    sync_cfg = cfg["sync"]
    sync_gemini_md = sync_cfg["sync_gemini_md"]
    sync_config_projects = sync_cfg["sync_config_projects"]
    remote_python = sync_cfg["remote_python"]

    hub_convs = (hub_manifest.get("conversations") or {}) if isinstance(hub_manifest, dict) else {}
    all_peers_wm: Dict[str, Dict[str, List[Any]]] = state.setdefault("peers", {})
    legacy_single_peer_wm = state.get("peer") if isinstance(state.get("peer"), dict) else None
    configured_peer_count = len(cfg.get("peers") or [])

    to_hub: List[str] = []
    to_peer_map: Dict[str, List[str]] = {}

    for peer_name, _ in reachable_peers:
        pw_dict = all_peers_wm.setdefault(peer_name, {})
        # Backward-compatible migration from legacy single-peer watermark schema
        if not pw_dict and configured_peer_count == 1 and legacy_single_peer_wm:
            pw_dict.update(legacy_single_peer_wm)
        to_peer_map[peer_name] = []

    for cid, meta in local_catalog.items():
        if not include_running and meta.get("status") == "CASCADE_RUN_STATUS_RUNNING":
            continue

        if hub_host:
            h_meta = hub_convs.get(cid)
            if force_all or not isinstance(h_meta, dict) or is_remote_newer(meta, h_meta):
                to_hub.append(cid)

        for peer_name, _ in reachable_peers:
            pw_dict = all_peers_wm[peer_name]
            pw = pw_dict.get(cid)
            if (
                pw is None
                and isinstance(hub_convs.get(cid), dict)
                and not is_remote_newer(meta, hub_convs.get(cid))
            ):
                pw_dict[cid] = [meta["steps"], meta["mtime"]]
                pw = pw_dict[cid]
            pw_meta = {"steps": pw[0], "mtime": pw[1]} if isinstance(pw, list) and len(pw) >= 2 else None
            if force_all or is_remote_newer(meta, pw_meta):
                to_peer_map[peer_name].append(cid)

    union_set: Set[str] = set(to_hub)
    for cids in to_peer_map.values():
        union_set.update(cids)
    union_cids = sorted(union_set)

    ssh_opt = ssh_shell_opt_str(5)

    # Sync lightweight global configs (GEMINI.md & config/projects)
    if hub_host:
        _ensure_remote_hub_dirs(hub_host, hub_remote_dir)
        if sync_gemini_md and (GEMINI_DIR / "GEMINI.md").exists():
            run_rsync(
                str(GEMINI_DIR / "GEMINI.md"),
                "%s:%s/GEMINI.md" % (hub_host, hub_remote_dir),
                ssh_opt=ssh_opt,
                update=True,
                timeout=10,
            )
        if sync_config_projects and LOCAL_CFG_PROJECTS.exists():
            run_rsync(
                "%s/" % str(LOCAL_CFG_PROJECTS),
                "%s:%s/config/projects/" % (hub_host, hub_remote_dir),
                ssh_opt=ssh_opt,
                excludes=AUX_EXCLUDES,
                update=True,
                timeout=15,
            )

    for _, peer_host in reachable_peers:
        if sync_gemini_md and (GEMINI_DIR / "GEMINI.md").exists():
            run_rsync(
                str(GEMINI_DIR / "GEMINI.md"),
                "%s:~/.gemini/GEMINI.md" % peer_host,
                ssh_opt=ssh_opt,
                update=True,
                timeout=10,
            )
        if sync_config_projects and LOCAL_CFG_PROJECTS.exists():
            run_rsync(
                "%s/" % str(LOCAL_CFG_PROJECTS),
                "%s:~/.gemini/config/projects/" % peer_host,
                ssh_opt=ssh_opt,
                excludes=AUX_EXCLUDES,
                update=True,
                timeout=15,
            )

    if not union_cids:
        return 0, 0

    pushed_hub = 0
    pushed_peer = 0

    with tempfile.TemporaryDirectory(prefix="agy_push_") as td:
        bundle = Path(td)
        (bundle / "conversations").mkdir(parents=True, exist_ok=True)
        (bundle / "annotations").mkdir(parents=True, exist_ok=True)
        (bundle / "chapter_titles").mkdir(parents=True, exist_ok=True)
        (bundle / "meta").mkdir(parents=True, exist_ok=True)

        snap_ok: Set[str] = set()
        for cid in union_cids:
            meta = local_catalog[cid]
            src_db = LOCAL_AGY / "conversations" / ("%s.db" % cid)
            src_pb = LOCAL_AGY / "conversations" / ("%s.pb" % cid)
            try:
                if src_db.exists():
                    sqlite_backup_snapshot(
                        src_db,
                        bundle / "conversations" / ("%s.db" % cid),
                        mtime=float(meta["mtime"]),
                    )
                elif src_pb.exists():
                    shutil.copy2(str(src_pb), str(bundle / "conversations" / ("%s.pb" % cid)))
                else:
                    continue
            except Exception as exc:
                log("Snapshot failed for %s: %s" % (cid[:8], exc), True, verbose)
                continue

            ann_file = LOCAL_AGY / "annotations" / ("%s.pbtxt" % cid)
            if ann_file.exists():
                shutil.copy2(str(ann_file), str(bundle / "annotations" / ann_file.name))
            chap_file = LOCAL_AGY / "chapter_titles" / ("%s.pb" % cid)
            if chap_file.exists():
                shutil.copy2(str(chap_file), str(bundle / "chapter_titles" / chap_file.name))

            atomic_write_json(bundle / "meta" / ("%s.json" % cid), meta)
            snap_ok.add(cid)

        # 1. Push to optional 24x7 Hub
        if hub_host and to_hub:
            hub_ready = [c for c in to_hub if c in snap_ok]
            if hub_ready:
                ok_conv = run_rsync(
                    "%s/" % str(bundle / "conversations"),
                    "%s:%s/conversations/" % (hub_host, hub_remote_dir),
                    ssh_opt=ssh_opt,
                    update=True,
                    timeout=60,
                )
                run_rsync(
                    "%s/" % str(bundle / "annotations"),
                    "%s:%s/annotations/" % (hub_host, hub_remote_dir),
                    ssh_opt=ssh_opt,
                    update=True,
                    timeout=15,
                )
                run_rsync(
                    "%s/" % str(bundle / "chapter_titles"),
                    "%s:%s/chapter_titles/" % (hub_host, hub_remote_dir),
                    ssh_opt=ssh_opt,
                    update=True,
                    timeout=15,
                )
                for cid in hub_ready:
                    bdir = LOCAL_AGY / "brain" / cid
                    if bdir.exists():
                        run_rsync(
                            "%s/" % str(bdir),
                            "%s:%s/brain/%s/" % (hub_host, hub_remote_dir, cid),
                            ssh_opt=ssh_opt,
                            excludes=BRAIN_EXCLUDES,
                            update=True,
                            timeout=45,
                        )
                if ok_conv:
                    latest_hm, latest_ho = fetch_hub_manifest(hub_host, hub_remote_dir)
                    latest_convs = (
                        latest_hm.get("conversations")
                        if isinstance(latest_hm.get("conversations"), dict)
                        else {}
                    )
                    merged_convs = dict(hub_convs)
                    for k_cid, k_meta in (latest_convs or {}).items():
                        if isinstance(k_meta, dict) and is_remote_newer(k_meta, merged_convs.get(k_cid)):
                            merged_convs[k_cid] = k_meta
                    for cid in hub_ready:
                        loc_m = local_catalog[cid]
                        if is_remote_newer(loc_m, merged_convs.get(cid)) or force_all:
                            merged_convs[cid] = loc_m
                    known_set = set(cfg.get("known_machines") or [])
                    merge_origins_dict(origins, latest_ho, known_set)
                    new_manifest = {"conversations": merged_convs, "updated_at": round(time.time(), 3)}
                    man_file = bundle / "manifest.json"
                    orig_file = bundle / "origins.json"
                    atomic_write_json(man_file, new_manifest)
                    atomic_write_json(orig_file, origins)
                    run_rsync(
                        str(man_file),
                        "%s:%s/manifest.json" % (hub_host, hub_remote_dir),
                        ssh_opt=ssh_opt,
                        update=False,
                        timeout=10,
                    )
                    run_rsync(
                        str(orig_file),
                        "%s:%s/origins.json" % (hub_host, hub_remote_dir),
                        ssh_opt=ssh_opt,
                        update=False,
                        timeout=10,
                    )
                    pushed_hub = len(hub_ready)
                    log("Pushed %d conversation delta(s) to Hub (%s)" % (pushed_hub, hub_host), verbose=verbose)

        # 2. Direct push to each reachable Peer inbox + wake peer daemon immediately
        q_py = shlex.quote(remote_python)
        for peer_name, peer_host in reachable_peers:
            peer_cids = [c for c in to_peer_map.get(peer_name, []) if c in snap_ok]
            if not peer_cids:
                continue
            peer_bundle = bundle / ("peer_inbox_%s" % re.sub(r"[^A-Za-z0-9_-]", "_", peer_name))
            for sub in ("conversations", "annotations", "chapter_titles", "meta"):
                (peer_bundle / sub).mkdir(parents=True, exist_ok=True)
            for cid in peer_cids:
                for rel in (
                    Path("conversations") / ("%s.db" % cid),
                    Path("conversations") / ("%s.pb" % cid),
                    Path("annotations") / ("%s.pbtxt" % cid),
                    Path("chapter_titles") / ("%s.pb" % cid),
                    Path("meta") / ("%s.json" % cid),
                ):
                    s = bundle / rel
                    if s.exists():
                        shutil.copy2(str(s), str(peer_bundle / rel))
                bdir = LOCAL_AGY / "brain" / cid
                if bdir.exists():
                    run_rsync(
                        "%s/" % str(bdir),
                        "%s:~/.gemini/antigravity/brain/%s/" % (peer_host, cid),
                        ssh_opt=ssh_opt,
                        excludes=BRAIN_EXCLUDES,
                        update=True,
                        timeout=45,
                    )

            orig_file = peer_bundle / "origins.json"
            atomic_write_json(orig_file, origins)
            ok_inbox = run_rsync(
                "%s/" % str(peer_bundle),
                "%s:~/.gemini/agy-sync/inbox/" % peer_host,
                ssh_opt=ssh_opt,
                update=False,
                timeout=60,
            )
            if ok_inbox:
                poke_cmd = ssh_base_args(4) + [
                    peer_host,
                    (
                        "mkdir -p ~/.gemini/agy-sync && date +%%s > ~/.gemini/agy-sync/poke.trigger "
                        "&& nohup %s ~/.gemini/agy-sync/agy_sync.py --import-inbox "
                        ">> ~/.gemini/agy-sync/sync.log 2>&1 </dev/null &"
                    ) % q_py,
                ]
                try:
                    subprocess.run(poke_cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=6)
                except Exception:
                    pass
                pw_dict = all_peers_wm[peer_name]
                for cid in peer_cids:
                    m = local_catalog[cid]
                    pw_dict[cid] = [m["steps"], m["mtime"]]
                pushed_peer += len(peer_cids)
                log(
                    "Pushed %d conversation delta(s) directly to Peer %s (%s)"
                    % (len(peer_cids), peer_name, peer_host),
                    verbose=verbose,
                )

    return pushed_hub, pushed_peer


# ---------------- Ensure Local Prefix Consistency ----------------


def reconcile_local_prefixes(
    local_catalog: Dict[str, Dict[str, Any]],
    this_machine: str,
    origins: Dict[str, str],
    ls_info: Optional[Dict[str, Any]],
    prefix_re: re.Pattern,
    title_prefix_enabled: bool,
    verbose: bool = False,
) -> int:
    """Ensure annotations/<cid>.pbtxt titles match device origin prefix rules without touching mtimes."""
    ann_dir = LOCAL_AGY / "annotations"
    ann_dir.mkdir(parents=True, exist_ok=True)
    fixed = 0
    for cid, meta in local_catalog.items():
        raw_title = meta.get("title") or ""
        if not raw_title:
            continue
        origin = origins.get(cid, this_machine)
        desired = format_title_for_machine(
            raw_title,
            origin,
            this_machine,
            prefix_re,
            title_prefix_enabled=title_prefix_enabled,
        )
        ann_file = ann_dir / ("%s.pbtxt" % cid)
        cur_text = safe_read_small_text(ann_file)
        cur_title = extract_pbtxt_title(cur_text)
        if cur_title != desired and (
            (title_prefix_enabled and origin != this_machine) or prefix_re.match(cur_title)
        ):
            new_pbtxt = build_updated_pbtxt(cur_text, desired, 0)
            atomic_write_text(ann_file, new_pbtxt)
            notify_ls_title_update(ls_info, cid, desired)
            fixed += 1
    if fixed > 0:
        log("Normalized device prefix on %d conversation(s)" % fixed, True, verbose)
    return fixed


# ---------------- Configurable Cold Backup ----------------


def detect_cold_backup_target(cfg: Dict[str, Any]) -> Optional[Path]:
    """Resolve cold backup directory from config rules (target_dir, local mounts, network mounts)."""
    cb = cfg.get("cold_backup") or {}
    if not cb.get("enabled", True):
        return None

    target_dir = str(cb.get("target_dir") or "").strip()
    if target_dir:
        custom = Path(target_dir).expanduser()
        if custom.parent.exists() and os.access(str(custom.parent), os.W_OK):
            return custom

    local_rules = cb.get("local_mount_rules") or []
    network_rules = cb.get("network_mount_rules") or []
    if not local_rules and not network_rules:
        return None

    mount_bin = shutil.which("mount") or ("/sbin/mount" if os.path.exists("/sbin/mount") else "mount")
    try:
        mounts = subprocess.check_output([mount_bin], text=True, stderr=subprocess.DEVNULL)
    except Exception:
        return None

    for rule in local_rules:
        if not isinstance(rule, dict):
            continue
        mp_str = str(rule.get("mount_point") or "").rstrip("/")
        if not mp_str:
            continue
        excl = [str(x).lower() for x in (rule.get("exclude_fs_types") or [])]
        subpath = str(rule.get("subpath") or "antigravity-backup").lstrip("/")
        for line in mounts.splitlines():
            low = line.lower()
            if (" on %s " % mp_str) in line and not any(fs in low for fs in excl):
                mp = Path(mp_str)
                if mp.exists() and os.access(str(mp), os.W_OK):
                    return mp / subpath

    for rule in network_rules:
        if not isinstance(rule, dict):
            continue
        markers = [str(m).lower() for m in (rule.get("mount_markers") or []) if str(m).strip()]
        prefix = str(rule.get("mount_prefix") or "/Volumes/")
        subpath = str(rule.get("subpath") or "antigravity-backup").lstrip("/")
        if not markers:
            continue
        for line in mounts.splitlines():
            low = line.lower()
            if (" on %s" % prefix) in line and any(m in low for m in markers):
                mnt_point = line.split(" on ", 1)[1].split(" (", 1)[0].strip()
                mp = Path(mnt_point)
                if mp.exists() and os.access(str(mp), os.W_OK):
                    return mp / subpath

    return None


def maybe_run_cold_backup(
    cfg: Dict[str, Any],
    state: Dict[str, Any],
    force: bool = False,
    verbose: bool = False,
) -> bool:
    cb = cfg.get("cold_backup") or {}
    if not cb.get("enabled", True) and not force:
        return False

    interval = float(cb.get("interval_sec", DEFAULT_COLD_BACKUP_INTERVAL_SEC))
    now = time.time()
    last_bk = float(state.get("last_cold_backup") or 0.0)
    if not force and (now - last_bk) < interval:
        return False

    target = detect_cold_backup_target(cfg)
    if target is None:
        log("No cold backup target mounted/configured; skipping cold backup", True, verbose)
        return False

    try:
        target.mkdir(parents=True, exist_ok=True)
        (target / "conversations").mkdir(parents=True, exist_ok=True)
        summaries_db = LOCAL_AGY / "conversation_summaries.db"
        if summaries_db.exists():
            sqlite_backup_snapshot(summaries_db, target / "conversation_summaries.db")
        convs_dir = LOCAL_AGY / "conversations"
        if convs_dir.exists():
            for db_file in convs_dir.glob("*.db"):
                dst = target / "conversations" / db_file.name
                mtime = get_effective_mtime(db_file)
                if not dst.exists() or mtime > dst.stat().st_mtime + 2.0:
                    sqlite_backup_snapshot(db_file, dst, mtime=mtime)
        for sub in ("annotations", "chapter_titles", "knowledge"):
            sdir = LOCAL_AGY / sub
            if sdir.exists():
                run_rsync(
                    "%s/" % str(sdir),
                    "%s/" % str(target / sub),
                    excludes=AUX_EXCLUDES,
                    update=True,
                )
        if (LOCAL_AGY / "brain").exists():
            run_rsync(
                "%s/" % str(LOCAL_AGY / "brain"),
                "%s/" % str(target / "brain"),
                excludes=BRAIN_EXCLUDES,
                update=True,
            )
        if (GEMINI_DIR / "GEMINI.md").exists():
            shutil.copy2(str(GEMINI_DIR / "GEMINI.md"), str(target / "GEMINI.md"))
        state["last_cold_backup"] = round(now, 3)
        state["last_cold_backup_path"] = str(target)
        log("Completed cold backup to %s" % target, verbose=verbose)
        return True
    except Exception as exc:
        log("Cold backup skipped due to error: %s" % exc, True, verbose)
        return False


# ---------------- Unified Sync Cycle ----------------


def _resolve_hub(cfg: Dict[str, Any]) -> Tuple[Optional[str], str]:
    hub_cfg = cfg.get("hub")
    if not isinstance(hub_cfg, dict):
        return None, ""
    candidates = hub_cfg.get("ssh_targets") or []
    remote_dir = str(hub_cfg.get("remote_dir") or "~/.gemini/agy-hub")
    return pick_reachable_ssh(candidates, timeout=2), remote_dir


def _resolve_reachable_peers(cfg: Dict[str, Any]) -> List[Tuple[str, str]]:
    reachable: List[Tuple[str, str]] = []
    for p in cfg.get("peers") or []:
        target = pick_reachable_ssh(p.get("ssh_targets") or [], timeout=2)
        if target:
            reachable.append((p["name"], target))
    return reachable


def run_sync_cycle(
    cfg: Dict[str, Any],
    inbox_only: bool = False,
    include_running: bool = False,
    force_push: bool = False,
    force_backup: bool = False,
    verbose: bool = False,
) -> int:
    SYNC_DIR.mkdir(parents=True, exist_ok=True)
    INBOX_DIR.mkdir(parents=True, exist_ok=True)
    PENDING_DIR.mkdir(parents=True, exist_ok=True)

    lock_fd = os.open(str(SYNC_LOCK_PATH), os.O_CREAT | os.O_RDWR, 0o600)
    deadline = time.time() + 15.0
    acquired = False
    while time.time() < deadline:
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            acquired = True
            break
        except BlockingIOError:
            time.sleep(0.2)
    if not acquired:
        os.close(lock_fd)
        log("Sync lock busy; skipping overlapping cycle", True, verbose)
        return 0

    try:
        this_machine = cfg["machine_name"]
        known_list = list(cfg["known_machines"])
        known_set = set(known_list)
        prefix_re = build_prefix_re(known_set)
        title_prefix_enabled = bool(cfg.get("title_prefix_enabled", True))
        sync_cfg = cfg["sync"]

        origins = load_origins(cfg, known_set)
        state = load_json(STATE_FILE, {})
        if not isinstance(state, dict):
            state = {}

        inbox_origins = INBOX_DIR / "origins.json"
        if inbox_origins.exists():
            merge_origins_dict(origins, load_json(inbox_origins, {}), known_set)
            try:
                inbox_origins.unlink()
            except OSError:
                pass

        ls_info = get_running_ls_info(use_local_rpc=sync_cfg["use_local_rpc"])
        busy_cids = get_busy_local_conversations(ls_info)
        imported_wm: Dict[str, List[Any]] = state.setdefault("imported", {})
        local_catalog, _ = read_local_catalog(
            this_machine, origins, known_list, prefix_re, imported_wm
        )

        # 1. Drain any pending conversations that are no longer busy
        drain_bundle_dir(
            PENDING_DIR,
            "pending",
            local_catalog,
            this_machine,
            origins,
            busy_cids,
            ls_info,
            imported_wm,
            known_machines=known_set,
            prefix_re=prefix_re,
            title_prefix_enabled=title_prefix_enabled,
            cleanup_consumed=True,
            allow_defer=False,
            state=state,
            verbose=verbose,
        )

        # 2. Drain direct peer push inbox immediately
        drain_bundle_dir(
            INBOX_DIR,
            "peer-inbox",
            local_catalog,
            this_machine,
            origins,
            busy_cids,
            ls_info,
            imported_wm,
            known_machines=known_set,
            prefix_re=prefix_re,
            title_prefix_enabled=title_prefix_enabled,
            cleanup_consumed=True,
            allow_defer=True,
            state=state,
            verbose=verbose,
        )

        if inbox_only:
            save_origins(origins)
            atomic_write_json(STATE_FILE, state)
            return 0

        # 3. Pull any missing/newer deltas from optional Hub
        hub_host, hub_remote_dir = _resolve_hub(cfg)
        hub_manifest: Dict[str, Any] = {}
        if hub_host:
            hub_manifest, hub_origins = fetch_hub_manifest(hub_host, hub_remote_dir)
            merge_origins_dict(origins, hub_origins, known_set)
            pull_deltas_from_hub(
                hub_host,
                hub_remote_dir,
                hub_manifest,
                local_catalog,
                this_machine,
                origins,
                busy_cids,
                ls_info,
                imported_wm,
                known_machines=known_set,
                prefix_re=prefix_re,
                title_prefix_enabled=title_prefix_enabled,
                sync_gemini_md=sync_cfg["sync_gemini_md"],
                sync_config_projects=sync_cfg["sync_config_projects"],
                state=state,
                verbose=verbose,
            )

        # 4. Normalize local prefix annotations cleanly
        reconcile_local_prefixes(
            local_catalog,
            this_machine,
            origins,
            ls_info,
            prefix_re=prefix_re,
            title_prefix_enabled=title_prefix_enabled,
            verbose=verbose,
        )

        # 5. Push local deltas to Hub & reachable Peers
        reachable_peers = _resolve_reachable_peers(cfg)
        push_deltas(
            local_catalog,
            origins,
            state,
            cfg,
            hub_host,
            hub_remote_dir,
            hub_manifest,
            reachable_peers,
            include_running=include_running,
            force_all=force_push,
            verbose=verbose,
        )

        # 6. Opportunistic daily cold backup
        maybe_run_cold_backup(cfg, state, force=force_backup, verbose=verbose)

        save_origins(origins)
        state["last_sync_at"] = round(time.time(), 3)
        atomic_write_json(STATE_FILE, state)
        return 0
    finally:
        fcntl.flock(lock_fd, fcntl.LOCK_UN)
        os.close(lock_fd)


# ---------------- Event-Driven Daemon (kqueue on macOS/BSD, polling on Linux) ----------------


def _local_db_fingerprint() -> Tuple[int, int, int, int, int]:
    """Ultra-cheap (<20us) stat fingerprint of summaries DB, WAL, GEMINI.md, and conversations dir."""
    s_db = LOCAL_AGY / "conversation_summaries.db"
    s_wal = LOCAL_AGY / "conversation_summaries.db-wal"
    gm = GEMINI_DIR / "GEMINI.md"
    cdir = LOCAL_AGY / "conversations"
    m1 = m2 = sz = m3 = m4 = 0
    try:
        m1 = s_db.stat().st_mtime_ns
    except OSError:
        pass
    try:
        st = s_wal.stat()
        m2 = st.st_mtime_ns
        sz = st.st_size
    except OSError:
        pass
    try:
        m3 = gm.stat().st_mtime_ns
    except OSError:
        pass
    try:
        m4 = cdir.stat().st_mtime_ns
    except OSError:
        pass
    return (m1, m2, sz, m3, m4)


def run_daemon(cfg: Dict[str, Any], verbose: bool = False) -> int:
    signal.signal(signal.SIGTERM, _handle_sigterm)
    signal.signal(signal.SIGINT, _handle_sigterm)

    SYNC_DIR.mkdir(parents=True, exist_ok=True)
    INBOX_DIR.mkdir(parents=True, exist_ok=True)
    PENDING_DIR.mkdir(parents=True, exist_ok=True)
    LOCAL_AGY.mkdir(parents=True, exist_ok=True)
    (LOCAL_AGY / "conversations").mkdir(parents=True, exist_ok=True)
    if not POKE_FILE.exists():
        POKE_FILE.write_text("0\n", encoding="utf-8")

    daemon_fd = os.open(str(DAEMON_LOCK_PATH), os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(daemon_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        log("agy-sync daemon is already running; exiting", verbose=True)
        os.close(daemon_fd)
        return 0

    sync_cfg = cfg["sync"]
    debounce_sec = sync_cfg["debounce_sec"]
    max_debounce_sec = sync_cfg["max_debounce_wait_sec"]
    hub_poll_sec = sync_cfg["hub_poll_interval_sec"]
    sleep_jump_sec = sync_cfg["sleep_jump_threshold_sec"]
    max_rss_mb = sync_cfg["max_self_rss_mb"]

    peer_desc = ",".join("%s(%s)" % (p["name"], p["ssh_targets"][0]) for p in cfg["peers"]) or "none"
    hub_desc = (
        ",".join(cfg["hub"]["ssh_targets"]) if isinstance(cfg.get("hub"), dict) else "disabled"
    )
    use_kqueue = hasattr(select, "kqueue")
    log(
        "agy-sync v%s daemon started on %s (mode=%s, peers=%s, hub=%s)"
        % (VERSION, cfg["machine_name"], "kqueue" if use_kqueue else "poll", peer_desc, hub_desc),
        verbose=True,
    )

    try:
        run_sync_cycle(cfg, verbose=verbose)
    except Exception as exc:
        log("Initial sync error: %s" % exc, verbose=True)

    kq = select.kqueue() if use_kqueue else None
    watched_fds: Dict[int, str] = {}

    def register_watch(path: Path, tag: str) -> None:
        if kq is None or not path.exists():
            return
        try:
            fd = os.open(str(path), os.O_RDONLY)
            ev = select.kevent(
                fd,
                filter=select.KQ_FILTER_VNODE,
                flags=select.KQ_EV_ADD | select.KQ_EV_ENABLE | select.KQ_EV_CLEAR,
                fflags=(
                    select.KQ_NOTE_WRITE
                    | select.KQ_NOTE_EXTEND
                    | select.KQ_NOTE_RENAME
                    | select.KQ_NOTE_DELETE
                    | select.KQ_NOTE_ATTRIB
                ),
            )
            kq.control([ev], 0, 0)
            watched_fds[fd] = tag
        except OSError:
            pass

    if kq is not None:
        register_watch(POKE_FILE, "poke")
        register_watch(LOCAL_AGY / "conversations", "convs_dir")
        register_watch(GEMINI_DIR / "GEMINI.md", "gemini_md")
        register_watch(LOCAL_CFG_PROJECTS, "projects_dir")

    last_fp = _local_db_fingerprint()
    last_poke_mtime = POKE_FILE.stat().st_mtime_ns if POKE_FILE.exists() else 0
    dirty_since: Optional[float] = None
    last_change_at: Optional[float] = None
    last_hub_poll = time.time()
    last_wall = time.time()
    last_pending_notify = 0.0
    last_auto_refresh = 0.0
    was_ls_running = get_running_ls_info(use_local_rpc=sync_cfg["use_local_rpc"]) is not None

    try:
        while not _STOP_REQUESTED:
            if kq is not None:
                events = kq.control(None, 8, 2.0)
            else:
                events = []
                time.sleep(2.0)
            now = time.time()

            wall_delta = now - last_wall
            last_wall = now
            woke_from_sleep = wall_delta > sleep_jump_sec

            poke_triggered = False
            for ev in events:
                tag = watched_fds.get(ev.ident, "")
                if tag == "poke":
                    poke_triggered = True
                    if ev.fflags & (select.KQ_NOTE_DELETE | select.KQ_NOTE_RENAME):
                        try:
                            os.close(ev.ident)
                        except OSError:
                            pass
                        watched_fds.pop(ev.ident, None)
                        if not POKE_FILE.exists():
                            POKE_FILE.write_text("0\n", encoding="utf-8")
                        register_watch(POKE_FILE, "poke")
                else:
                    if dirty_since is None:
                        dirty_since = now
                    last_change_at = now

            try:
                pm = POKE_FILE.stat().st_mtime_ns
                if pm != last_poke_mtime:
                    last_poke_mtime = pm
                    poke_triggered = True
            except OSError:
                pass

            if poke_triggered:
                try:
                    run_sync_cycle(cfg, inbox_only=True, verbose=verbose)
                except Exception as exc:
                    log("Inbox import error: %s" % exc, verbose=True)

            fp = _local_db_fingerprint()
            if fp != last_fp:
                last_fp = fp
                if dirty_since is None:
                    dirty_since = now
                last_change_at = now

            is_ls_running = get_running_ls_info(use_local_rpc=sync_cfg["use_local_rpc"]) is not None
            app_just_closed = was_ls_running and not is_ls_running
            was_ls_running = is_ls_running

            should_sync = False
            if woke_from_sleep:
                time.sleep(1.5)
                log("Wake from sleep detected; pulling latest Hub/Peer deltas", True, verbose)
                should_sync = True
            elif app_just_closed:
                log("Antigravity closed; flushing pending & syncing deltas", True, verbose)
                should_sync = True
            elif dirty_since is not None and last_change_at is not None:
                quiet_for = now - last_change_at
                total_wait = now - dirty_since
                if quiet_for >= debounce_sec or total_wait >= max_debounce_sec:
                    should_sync = True
            elif (now - last_hub_poll) >= hub_poll_sec:
                should_sync = True

            if should_sync:
                dirty_since = None
                last_change_at = None
                last_hub_poll = time.time()
                try:
                    run_sync_cycle(cfg, verbose=verbose)
                except Exception as exc:
                    log("Sync cycle error: %s" % exc, verbose=True)
                last_fp = _local_db_fingerprint()

                # Handle any pending cached-tab updates according to configured pending_strategy
                pending_cnt = (
                    len(list((PENDING_DIR / "meta").glob("*.json")))
                    if (PENDING_DIR / "meta").exists()
                    else 0
                )
                if pending_cnt > 0:
                    strategy = sync_cfg.get("pending_strategy", "notify")
                    idle_thresh = float(sync_cfg.get("idle_refresh_sec", DEFAULT_IDLE_REFRESH_SEC))
                    ls_now = get_running_ls_info(use_local_rpc=sync_cfg["use_local_rpc"])
                    running_ids = get_running_conversation_ids(ls_now)
                    now_p = time.time()
                    did_refresh = False
                    if (
                        strategy == "idle_auto_refresh"
                        and not running_ids
                        and (now_p - last_auto_refresh) >= 600.0
                    ):
                        idle_sec = get_system_idle_seconds()
                        if idle_sec is not None and idle_sec >= idle_thresh:
                            log(
                                "Idle auto-refresh triggered (idle=%.0fs >= %.0fs, pending=%d, running=0)"
                                % (idle_sec, idle_thresh, pending_cnt),
                                verbose=True,
                            )
                            last_auto_refresh = now_p
                            run_apply_pending_worker(cfg, wait_before_quit=0.0, force=False, verbose=verbose)
                            did_refresh = True
                    if (
                        not did_refresh
                        and strategy in ("notify", "idle_auto_refresh")
                        and (now_p - last_pending_notify) >= 300.0
                    ):
                        last_pending_notify = now_p
                        send_desktop_notification(
                            "agy-sync",
                            "%d updated conversation(s) ready — type /sync-apply in Antigravity or run agy_sync.py --apply-pending"
                            % pending_cnt,
                        )

            if check_memory_guard(max_rss_mb):
                break
    finally:
        for fd in list(watched_fds.keys()):
            try:
                os.close(fd)
            except OSError:
                pass
        if kq is not None:
            kq.close()
        fcntl.flock(daemon_fd, fcntl.LOCK_UN)
        os.close(daemon_fd)
        log("agy-sync v%s daemon stopped" % VERSION, verbose=True)
    return 0


# ---------------- Status Diagnostic ----------------


def print_status(cfg: Dict[str, Any], config_path: Path) -> int:
    this_machine = cfg["machine_name"]
    known_list = list(cfg["known_machines"])
    known_set = set(known_list)
    prefix_re = build_prefix_re(known_set)
    origins = load_origins(cfg, known_set)
    state = load_json(STATE_FILE, {})
    if not isinstance(state, dict):
        state = {}

    ls_info = get_running_ls_info(use_local_rpc=cfg["sync"]["use_local_rpc"])
    busy_cids = get_busy_local_conversations(ls_info)
    local_catalog, _ = read_local_catalog(
        this_machine, origins, known_list, prefix_re, state.get("imported")
    )

    hub_host, hub_remote_dir = _resolve_hub(cfg)
    hub_cnt = 0
    if hub_host:
        hm, _ = fetch_hub_manifest(hub_host, hub_remote_dir)
        hub_cnt = len(hm.get("conversations") or {})

    cold_target = detect_cold_backup_target(cfg)
    pending_cnt = (
        len(list((PENDING_DIR / "meta").glob("*.json"))) if (PENDING_DIR / "meta").exists() else 0
    )
    inbox_cnt = (
        len(list((INBOX_DIR / "meta").glob("*.json"))) if (INBOX_DIR / "meta").exists() else 0
    )

    print("=== agy-sync v%s Status ===" % VERSION)
    print("Config File      : %s" % config_path)
    print("Machine Role     : %s" % this_machine)
    if not cfg["sync"]["use_local_rpc"]:
        ls_status_str = "RPC DISABLED (filesystem-only mode, busy=%d)" % len(busy_cids)
    elif ls_info:
        ls_status_str = "RUNNING (pid=%s, addr=%s, busy=%d)" % (
            ls_info["pid"] if ls_info.get("pid") is not None else "env",
            ls_info["address"],
            len(busy_cids),
        )
    else:
        ls_status_str = "STOPPED"
    print("Language Server  : %s" % ls_status_str)
    print("Local Convos     : %d" % len(local_catalog))
    if not cfg["peers"]:
        print("Peers            : None configured")
    for p in cfg["peers"]:
        reachable = pick_reachable_ssh(p.get("ssh_targets") or [], timeout=2)
        if reachable:
            print("Peer %-12s: ONLINE (%s)" % (p["name"], reachable))
        else:
            print("Peer %-12s: OFFLINE (%s)" % (p["name"], ", ".join(p.get("ssh_targets") or [])))
    if cfg.get("hub"):
        print("Relay Hub        : %s (%d convos)" % (hub_host if hub_host else "UNREACHABLE", hub_cnt))
    else:
        print("Relay Hub        : Disabled (P2P mode)")
    print("Queues           : inbox=%d, pending=%d (strategy=%s)" % (inbox_cnt, pending_cnt, cfg["sync"]["pending_strategy"]))
    print("Cold Backup Dest : %s" % (str(cold_target) if cold_target else "Not mounted / disabled"))
    print(
        "Last Sync        : %s"
        % (
            datetime.fromtimestamp(state["last_sync_at"]).strftime("%Y-%m-%d %H:%M:%S")
            if state.get("last_sync_at")
            else "Never"
        )
    )
    return 0


def run_doctor(cfg: Dict[str, Any], config_path: Path) -> int:
    """Run automated health & soak audit (daemon RSS, convergence, Loop Guard, recent log loops)."""
    this_machine = cfg["machine_name"]
    known_list = list(cfg["known_machines"])
    known_set = set(known_list)
    prefix_re = build_prefix_re(known_set)
    origins = load_origins(cfg, known_set)
    state = load_json(STATE_FILE, {})
    if not isinstance(state, dict):
        state = {}

    issues = 0
    warnings = 0

    def report(level: str, title: str, detail: str) -> None:
        nonlocal issues, warnings
        if level == "FAIL":
            issues += 1
        elif level == "WARN":
            warnings += 1
        print("[%s] %-22s: %s" % (level, title, detail))

    print("=== agy-sync v%s Doctor (%s) ===" % (VERSION, this_machine))

    # 1. Daemon process & RSS
    daemon_pid: Optional[int] = None
    daemon_rss_mb: Optional[float] = None
    try:
        out = subprocess.check_output(["pgrep", "-f", "agy_sync.py --daemon"], text=True, stderr=subprocess.DEVNULL)
        pids = [int(x) for x in out.split() if x.isdigit() and int(x) != os.getpid()]
        if pids:
            daemon_pid = pids[0]
            ps_out = subprocess.check_output(
                ["ps", "-o", "rss=", "-p", str(daemon_pid)], text=True, stderr=subprocess.DEVNULL
            ).strip()
            if ps_out.isdigit():
                daemon_rss_mb = round(int(ps_out) / 1024.0, 1)
    except Exception:
        pass

    if daemon_pid is None:
        report("WARN", "Daemon Process", "Not currently running")
    elif daemon_rss_mb is not None and daemon_rss_mb > max(80.0, float(cfg["sync"]["max_self_rss_mb"]) * 0.6):
        report("WARN", "Daemon Process", "RUNNING (pid=%d, RSS=%.1f MB — elevated)" % (daemon_pid, daemon_rss_mb))
    else:
        report("PASS", "Daemon Process", "RUNNING (pid=%d, RSS=%s MB)" % (daemon_pid, daemon_rss_mb))

    # 2. Local vs Hub convergence
    local_catalog, _ = read_local_catalog(this_machine, origins, known_list, prefix_re, state.get("imported"))
    hub_host, hub_remote_dir = _resolve_hub(cfg)
    if cfg.get("hub"):
        if hub_host:
            hm, _ = fetch_hub_manifest(hub_host, hub_remote_dir)
            hub_cnt = len(hm.get("conversations") or {})
            diff = abs(len(local_catalog) - hub_cnt)
            if diff == 0:
                report("PASS", "Hub Convergence", "local=%d, hub=%d (%s)" % (len(local_catalog), hub_cnt, hub_host))
            else:
                report("WARN", "Hub Convergence", "local=%d, hub=%d (delta=%d)" % (len(local_catalog), hub_cnt, diff))
        else:
            report("WARN", "Hub Convergence", "Hub configured but currently UNREACHABLE")
    else:
        report("PASS", "Hub Convergence", "Disabled (P2P mode, local=%d)" % len(local_catalog))

    # 3. Queues
    pending_cnt = len(list((PENDING_DIR / "meta").glob("*.json"))) if (PENDING_DIR / "meta").exists() else 0
    inbox_cnt = len(list((INBOX_DIR / "meta").glob("*.json"))) if (INBOX_DIR / "meta").exists() else 0
    if inbox_cnt > 0 or pending_cnt > 5:
        report("WARN", "Sync Queues", "inbox=%d, pending=%d" % (inbox_cnt, pending_cnt))
    else:
        report("PASS", "Sync Queues", "inbox=%d, pending=%d" % (inbox_cnt, pending_cnt))

    # 4. Loop Guard state
    now = time.time()
    lg = state.get("loop_guard") if isinstance(state.get("loop_guard"), dict) else {}
    active_blocks = [
        cid[:8]
        for cid, entry in lg.items()
        if isinstance(entry, dict) and float(entry.get("blocked_until", 0.0)) > now
    ]
    if active_blocks:
        report("FAIL", "Loop Guard", "Tripped for %d conversation(s): %s" % (len(active_blocks), ", ".join(active_blocks)))
    else:
        report("PASS", "Loop Guard", "No active circuit breakers")

    # 5. Recent 10-minute log anomaly scan
    log_file = SYNC_DIR / "sync.log"
    recent_imports = 0
    recent_loop_trips = 0
    recent_errors = 0
    if log_file.exists():
        cutoff = datetime.now() - timedelta(minutes=10)
        try:
            lines = log_file.read_text(encoding="utf-8", errors="ignore").splitlines()[-200:]
            for line in lines:
                if len(line) >= 21 and line.startswith("[") and line[20] == "]":
                    try:
                        dt = datetime.strptime(line[1:20], "%Y-%m-%d %H:%M:%S")
                    except ValueError:
                        continue
                    if dt < cutoff:
                        continue
                    if "LOOP_GUARD_TRIPPED" in line:
                        recent_loop_trips += 1
                    elif "Imported " in line:
                        recent_imports += 1
                    elif "error:" in line.lower() or "ERROR:" in line:
                        recent_errors += 1
        except Exception:
            pass

    if recent_loop_trips > 0 or recent_imports >= 6:
        report(
            "FAIL",
            "10m Log Activity",
            "imports=%d, errors=%d, loop_trips=%d (possible sync loop!)"
            % (recent_imports, recent_errors, recent_loop_trips),
        )
    elif recent_errors > 0:
        report("WARN", "10m Log Activity", "imports=%d, errors=%d" % (recent_imports, recent_errors))
    else:
        report("PASS", "10m Log Activity", "imports=%d, errors=0, loop_trips=0" % recent_imports)

    # 6. Cold backup
    cold_target = detect_cold_backup_target(cfg)
    report("PASS", "Cold Backup", str(cold_target) if cold_target else "Not mounted / disabled")

    print("Summary: %d fail(s), %d warning(s)" % (issues, warnings))
    return 1 if issues > 0 else 0


# ---------------- Graceful Pending Apply & Reload ----------------


def run_apply_pending_worker(
    cfg: Dict[str, Any],
    wait_before_quit: float = 1.5,
    force: bool = False,
    verbose: bool = False,
) -> int:
    """Gracefully quit Antigravity, flush pending/ safely, and relaunch Antigravity in background."""
    if wait_before_quit > 0:
        time.sleep(wait_before_quit)

    pending_cnt = (
        len(list((PENDING_DIR / "meta").glob("*.json"))) if (PENDING_DIR / "meta").exists() else 0
    )
    if pending_cnt == 0 and not force:
        log("No pending conversations to apply.", verbose=True)
        return 0

    ls_info = get_running_ls_info(use_local_rpc=cfg["sync"]["use_local_rpc"])
    # Wait up to 12s for any just-triggered /sync-apply agent turn to become IDLE before quitting
    wait_idle_deadline = time.time() + 12.0
    running_ids = get_running_conversation_ids(ls_info)
    while running_ids and not force and time.time() < wait_idle_deadline:
        time.sleep(1.0)
        ls_info = get_running_ls_info(use_local_rpc=cfg["sync"]["use_local_rpc"])
        running_ids = get_running_conversation_ids(ls_info)

    if running_ids and not force:
        log(
            "Aborting graceful reload: %d conversation(s) still RUNNING (%s)"
            % (len(running_ids), ",".join(c[:8] for c in sorted(running_ids))),
            verbose=True,
        )
        return 1

    was_running = ls_info is not None
    if was_running and sys.platform == "darwin":
        log("Gracefully quitting Antigravity to apply %d pending conversation(s)..." % pending_cnt, verbose=True)
        try:
            subprocess.run(
                ["/usr/bin/osascript", "-e", 'tell application "Antigravity" to quit'],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=8,
            )
        except Exception:
            pass
        deadline = time.time() + 20.0
        while time.time() < deadline:
            ls_gone = get_running_ls_info(use_local_rpc=cfg["sync"]["use_local_rpc"]) is None
            app_gone = (
                subprocess.run(
                    ["/usr/bin/pgrep", "-x", "Antigravity"],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                ).returncode
                != 0
            )
            if ls_gone and app_gone:
                break
            time.sleep(0.5)
        time.sleep(1.0)

    # Flush pending/ & inbox/ now that language_server has released all open FDs
    run_sync_cycle(cfg, inbox_only=True, verbose=verbose)
    log("Flushed pending queue; syncing remaining deltas.", verbose=True)

    if was_running and sys.platform == "darwin":
        launched = False
        for attempt in range(2):
            try:
                subprocess.run(
                    ["/usr/bin/open", "-g", "-a", "Antigravity"],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    timeout=8,
                )
            except Exception as exc:
                log("WARNING: Failed to relaunch Antigravity (attempt %d): %s" % (attempt + 1, exc), verbose=True)
            verify_deadline = time.time() + 6.0
            while time.time() < verify_deadline:
                if (
                    subprocess.run(
                        ["/usr/bin/pgrep", "-x", "Antigravity"],
                        stdout=subprocess.DEVNULL,
                        stderr=subprocess.DEVNULL,
                    ).returncode
                    == 0
                ):
                    launched = True
                    break
                time.sleep(0.5)
            if launched:
                log("Relaunched Antigravity in background (verified running).", verbose=True)
                break
            time.sleep(1.0)
        if not launched:
            log("WARNING: Antigravity did not stay running after relaunch attempt.", verbose=True)
    return 0


def trigger_apply_pending(cfg: Dict[str, Any], config_path: Path, force: bool = False) -> int:
    """Spawn a detached helper so --apply-pending can be safely triggered from inside Antigravity (/sync-apply)."""
    pending_cnt = (
        len(list((PENDING_DIR / "meta").glob("*.json"))) if (PENDING_DIR / "meta").exists() else 0
    )
    if pending_cnt == 0 and not force:
        print("No pending conversations queued. Running immediate sync check...")
        return run_sync_cycle(cfg, inbox_only=False, verbose=True)

    cmd = [
        sys.executable,
        str(Path(__file__).resolve()),
        "--apply-pending-worker",
        "--config",
        str(config_path),
    ]
    if force:
        cmd.append("--force")
    log_path = SYNC_DIR / "sync.log"
    SYNC_DIR.mkdir(parents=True, exist_ok=True)
    with open(str(log_path), "a", encoding="utf-8") as lf:
        subprocess.Popen(
            cmd,
            stdin=subprocess.DEVNULL,
            stdout=lf,
            stderr=lf,
            start_new_session=True,
        )
    print(
        "Scheduled graceful Antigravity reload to apply %d pending conversation(s) in ~2 seconds."
        % pending_cnt
    )
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(
        description="agy-sync: Event-driven, SQLite-WAL-safe multi-device sync for Google Antigravity"
    )
    parser.add_argument("--config", type=str, default="", help="Path to config.json")
    parser.add_argument("--init", action="store_true", help="Create configuration file")
    parser.add_argument("--yes", action="store_true", help="Non-interactive init using defaults/flags")
    parser.add_argument("--machine", type=str, default="", help="Machine name for --init")
    parser.add_argument("--peer-name", type=str, default="", help="Peer machine name for --init")
    parser.add_argument(
        "--peer-ssh", action="append", default=[], help="Peer SSH target(s) for --init (repeatable)"
    )
    parser.add_argument(
        "--hub-ssh", action="append", default=[], help="Hub SSH target(s) for --init (repeatable)"
    )
    parser.add_argument("--hub-dir", type=str, default="", help="Remote hub directory for --init")
    parser.add_argument("--backup-dir", type=str, default="", help="Cold backup dir for --init")
    parser.add_argument("--daemon", action="store_true", help="Run continuous event-driven daemon")
    parser.add_argument("--once", action="store_true", help="Run a single bidirectional sync cycle")
    parser.add_argument(
        "--import-inbox", action="store_true", help="Only import incoming inbox/ and pending/ bundles"
    )
    parser.add_argument("--force", action="store_true", help="Force re-push all conversations")
    parser.add_argument(
        "--include-running", action="store_true", help="Also export currently RUNNING conversations"
    )
    parser.add_argument(
        "--backup-now", action="store_true", help="Run cold backup immediately if target is available"
    )
    parser.add_argument("--local-only", action="store_true", help="Alias for --import-inbox")
    parser.add_argument("--status", action="store_true", help="Show live sync topology and queue status")
    parser.add_argument("--doctor", action="store_true", help="Run health, convergence, and loop-detection audit")
    parser.add_argument(
        "--apply-pending",
        action="store_true",
        help="Gracefully reload Antigravity to flush pending/ cached-tab updates",
    )
    parser.add_argument(
        "--apply-pending-worker",
        action="store_true",
        help=argparse.SUPPRESS,
    )
    parser.add_argument("--verbose", action="store_true", help="Print detailed progress logs")
    parser.add_argument("--version", action="store_true", help="Show version and exit")
    args = parser.parse_args()

    if args.version:
        print("agy-sync %s" % VERSION)
        return 0

    config_path = Path(args.config).expanduser() if args.config else DEFAULT_CONFIG_FILE

    if args.init:
        return run_init_wizard(args, config_path)

    try:
        cfg = load_config(config_path)
    except ConfigNotFoundError as exc:
        print("ERROR: %s" % exc, file=sys.stderr)
        return 1

    if args.status:
        return print_status(cfg, config_path)
    if args.doctor:
        return run_doctor(cfg, config_path)
    if args.apply_pending:
        return trigger_apply_pending(cfg, config_path, force=args.force)
    if args.apply_pending_worker:
        return run_apply_pending_worker(cfg, wait_before_quit=1.5, force=args.force, verbose=args.verbose)
    if args.daemon:
        return run_daemon(cfg, verbose=args.verbose)
    if args.import_inbox or args.local_only:
        return run_sync_cycle(cfg, inbox_only=True, verbose=args.verbose)

    return run_sync_cycle(
        cfg,
        inbox_only=False,
        include_running=args.include_running,
        force_push=args.force,
        force_backup=args.backup_now,
        verbose=args.verbose,
    )


if __name__ == "__main__":
    sys.exit(main())
