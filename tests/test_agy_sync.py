import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

import sys

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

import agy_sync


class TestAgySyncSafetyAndCore(unittest.TestCase):
    def test_pbtxt_quote_and_backslash_idempotency_1000x(self):
        """Ensure 1,000 repeated updates never trigger backslash/quote exponential growth."""
        tricky_title = '[Laptop] Fix "let me check \\ path\\to\\file" — 测试标题\nline2'
        text = 'last_user_view_time:{seconds:100  nanos:0}\n'

        for i in range(1000):
            text = agy_sync.build_updated_pbtxt(text, tricky_title, 200 + i)
            parsed = agy_sync.extract_pbtxt_title(text)
            expected_clean = tricky_title.replace("\n", " ")
            self.assertEqual(parsed, expected_clean)
            self.assertLess(len(text), 1024)

        # Verify subsequent title-only update produces byte-identical output
        once = agy_sync.build_updated_pbtxt(text, tricky_title, 0)
        twice = agy_sync.build_updated_pbtxt(once, tricky_title, 0)
        self.assertEqual(once, twice)

    def test_safe_read_small_text_oversized_guard(self):
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "huge.pbtxt"
            p.write_bytes(b"a" * (agy_sync.MAX_META_FILE_BYTES + 1024))
            content = agy_sync.safe_read_small_text(p)
            self.assertEqual(len(content), 4096)

    def test_format_title_preserves_non_machine_brackets(self):
        known = {"Workstation", "Laptop"}
        prefix_re = agy_sync.build_prefix_re(known)

        # Should preserve [BUG] tag while adding [Laptop] origin on Workstation
        out1 = agy_sync.format_title_for_machine(
            "[Laptop] [BUG] Fix OAuth callback", "Laptop", "Workstation", prefix_re, True
        )
        self.assertEqual(out1, "[Laptop] [BUG] Fix OAuth callback")

        # Should strip [Laptop] on Laptop itself, keeping [BUG]
        out2 = agy_sync.format_title_for_machine(
            "[Laptop] [BUG] Fix OAuth callback", "Laptop", "Laptop", prefix_re, True
        )
        self.assertEqual(out2, "[BUG] Fix OAuth callback")

        # Should collapse accidental double prefixes
        out3 = agy_sync.format_title_for_machine(
            "[Workstation] [Laptop] Hello", "Workstation", "Laptop", prefix_re, True
        )
        self.assertEqual(out3, "[Workstation] Hello")

        # Prefix disabled mode removes known machine tags cleanly
        out4 = agy_sync.format_title_for_machine(
            "[Laptop] Hello", "Laptop", "Workstation", prefix_re, False
        )
        self.assertEqual(out4, "Hello")

    def test_is_remote_newer_logical_ordering(self):
        self.assertTrue(agy_sync.is_remote_newer({"steps": 1, "mtime": 100.0}, None))
        self.assertTrue(
            agy_sync.is_remote_newer({"steps": 10, "mtime": 100.0}, {"steps": 9, "mtime": 999.0})
        )
        self.assertFalse(
            agy_sync.is_remote_newer({"steps": 9, "mtime": 999.0}, {"steps": 10, "mtime": 100.0})
        )
        # Same step count requires > 2.0s difference
        self.assertFalse(
            agy_sync.is_remote_newer({"steps": 10, "mtime": 101.5}, {"steps": 10, "mtime": 100.0})
        )
        self.assertTrue(
            agy_sync.is_remote_newer({"steps": 10, "mtime": 103.0}, {"steps": 10, "mtime": 100.0})
        )

    def test_load_config_with_null_hub_and_rules(self):
        with tempfile.TemporaryDirectory() as td:
            cfg_path = Path(td) / "config.json"
            cfg_path.write_text(
                json.dumps(
                    {
                        "machine_name": "Workstation",
                        "peers": [{"name": "Laptop", "ssh_targets": ["alice@10.0.0.2"]}],
                        "hub": None,
                        "cold_backup": {"enabled": False},
                    }
                ),
                encoding="utf-8",
            )
            cfg = agy_sync.load_config(cfg_path)
            self.assertEqual(cfg["machine_name"], "Workstation")
            self.assertEqual(cfg["known_machines"], ["Laptop", "Workstation"])
            self.assertIsNone(cfg["hub"])
            self.assertFalse(cfg["cold_backup"]["enabled"])

            with self.assertRaises(agy_sync.ConfigNotFoundError):
                agy_sync.load_config(Path(td) / "missing.json")

    def test_sqlite_backup_snapshot_wal_to_delete(self):
        with tempfile.TemporaryDirectory() as td:
            src = Path(td) / "src.db"
            dst = Path(td) / "dst.db"

            conn = sqlite3.connect(str(src))
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT);")
            conn.execute("INSERT INTO items VALUES (1, 'hello');")
            conn.commit()
            # Keep an uncheckpointed write in WAL while backing up
            conn.execute("INSERT INTO items VALUES (2, 'from_wal');")
            conn.commit()

            agy_sync.sqlite_backup_snapshot(src, dst, mtime=1700000000.0)
            conn.close()

            self.assertTrue(dst.exists())
            self.assertFalse(Path(str(dst) + "-wal").exists())

            dst_conn = sqlite3.connect(str(dst))
            mode = dst_conn.execute("PRAGMA journal_mode;").fetchone()[0]
            rows = dst_conn.execute("SELECT id, val FROM items ORDER BY id;").fetchall()
            dst_conn.close()

            self.assertEqual(mode.lower(), "delete")
            self.assertEqual(rows, [(1, "hello"), (2, "from_wal")])
            self.assertAlmostEqual(dst.stat().st_mtime, 1700000000.0, delta=1.0)

    def test_no_undocumented_internal_rpcs_or_credential_sync(self):
        script_src = (REPO_ROOT / "agy_sync.py").read_text(encoding="utf-8")
        self.assertNotIn("exa.language_server_pb", script_src)
        self.assertNotIn("GetAllCascadeTrajectories", script_src)
        self.assertNotIn("oauth_creds", script_src)

        with tempfile.TemporaryDirectory() as td:
            cfg_default = Path(td) / "cfg_default.json"
            cfg_default.write_text(json.dumps({"machine_name": "HostA"}), encoding="utf-8")
            self.assertTrue(agy_sync.load_config(cfg_default)["sync"]["use_local_rpc"])

            cfg_no_rpc = Path(td) / "cfg_no_rpc.json"
            cfg_no_rpc.write_text(
                json.dumps({"machine_name": "HostA", "sync": {"use_local_rpc": False}}),
                encoding="utf-8",
            )
            self.assertFalse(agy_sync.load_config(cfg_no_rpc)["sync"]["use_local_rpc"])
            self.assertIsNone(agy_sync.get_running_ls_info(use_local_rpc=False))

    def test_defer_to_pending_preserves_brain_artifacts(self):
        cid = "11111111-2222-3333-4444-555555555555"
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            bundle = root / "bundle"
            pending = root / "pending"
            (bundle / "conversations").mkdir(parents=True)
            (bundle / "brain" / cid).mkdir(parents=True)
            (bundle / "conversations" / ("%s.db" % cid)).write_bytes(b"sqlite-dummy")
            (bundle / "brain" / cid / "plan.md").write_text("# Plan\n", encoding="utf-8")

            orig_pending = agy_sync.PENDING_DIR
            try:
                agy_sync.PENDING_DIR = pending
                res = agy_sync.import_conversation_bundle(
                    bundle_root=bundle,
                    cid=cid,
                    meta={"cid": cid, "steps": 5, "mtime": 1000.0, "origin": "Laptop"},
                    this_machine="Workstation",
                    origins={},
                    busy_cids={cid},
                    ls_info=None,
                    known_machines={"Workstation", "Laptop"},
                    prefix_re=agy_sync.build_prefix_re({"Workstation", "Laptop"}),
                    title_prefix_enabled=True,
                    allow_defer_to_pending=True,
                )
                self.assertEqual(res, "deferred")
                self.assertTrue((pending / "conversations" / ("%s.db" % cid)).exists())
                self.assertTrue((pending / "brain" / cid / "plan.md").exists())
            finally:
                agy_sync.PENDING_DIR = orig_pending

    def test_imported_watermark_prevents_equal_step_reimport_loop(self):
        cid = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            convs = root / "conversations"
            convs.mkdir(parents=True)
            (convs / ("%s.db" % cid)).write_bytes(b"dummy")
            summ_db = root / "conversation_summaries.db"
            conn = sqlite3.connect(str(summ_db))
            conn.execute(
                "CREATE TABLE conversation_summaries ("
                "conversation_id TEXT, title TEXT, step_count INTEGER, "
                "last_modified_time TEXT, status TEXT, source TEXT, workspace_uris TEXT)"
            )
            conn.execute(
                "INSERT INTO conversation_summaries VALUES (?, ?, ?, ?, ?, ?, ?)",
                (cid, "Test", 927, "2026-12-05T03:08:25Z", "CASCADE_RUN_STATUS_IDLE", "", ""),
            )
            conn.commit()
            conn.close()

            orig_local = agy_sync.LOCAL_AGY
            try:
                agy_sync.LOCAL_AGY = root
                wm = {cid: [927, 1796474948.823]}
                cat, _ = agy_sync.read_local_catalog(
                    "Laptop",
                    {cid: "Workstation"},
                    ["Laptop", "Workstation"],
                    agy_sync.build_prefix_re({"Laptop", "Workstation"}),
                    imported_watermarks=wm,
                )
                hub_meta = {"steps": 927, "mtime": 1796474948.823}
                self.assertFalse(agy_sync.is_remote_newer(hub_meta, cat[cid]))
            finally:
                agy_sync.LOCAL_AGY = orig_local

    def test_unindexed_imported_conversation_prevents_hub_repull_loop(self):
        cid = "bbbbbbbb-cccc-dddd-eeee-ffffffffffff"
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            (root / "conversations").mkdir(parents=True)
            (root / "annotations").mkdir(parents=True)
            (root / "conversations" / ("%s.db" % cid)).write_bytes(b"sqlite-dummy")
            (root / "annotations" / ("%s.pbtxt" % cid)).write_text(
                'title:"[Laptop] Cross-account test"\n', encoding="utf-8"
            )
            # Empty conversation_summaries.db (simulating live LS not yet indexing new .db)
            summ_db = root / "conversation_summaries.db"
            conn = sqlite3.connect(str(summ_db))
            conn.execute(
                "CREATE TABLE conversation_summaries ("
                "conversation_id TEXT, title TEXT, step_count INTEGER, "
                "last_modified_time TEXT, status TEXT, source TEXT, workspace_uris TEXT)"
            )
            conn.commit()
            conn.close()

            orig_local = agy_sync.LOCAL_AGY
            try:
                agy_sync.LOCAL_AGY = root
                wm = {cid: [49, 1796563032.787]}
                cat, _ = agy_sync.read_local_catalog(
                    "Workstation",
                    {},
                    ["Workstation", "Laptop"],
                    agy_sync.build_prefix_re({"Workstation", "Laptop"}),
                    imported_watermarks=wm,
                )
                self.assertIn(cid, cat)
                self.assertEqual(cat[cid]["steps"], 49)
                self.assertEqual(cat[cid]["origin"], "Laptop")
                self.assertFalse(agy_sync.is_remote_newer({"steps": 49, "mtime": 1796563032.787}, cat[cid]))
                self.assertTrue(agy_sync.is_remote_newer({"steps": 50, "mtime": 1796563050.0}, cat[cid]))
            finally:
                agy_sync.LOCAL_AGY = orig_local

    def test_loop_guard_trips_and_clears_on_newer_version(self):
        cid = "cccccccc-dddd-eeee-ffff-000000000001"
        state = {}
        v1 = {"steps": 100, "mtime": 1700000000.0}
        v2 = {"steps": 101, "mtime": 1700000010.0}

        # First 2 imports within 10m do not block
        self.assertFalse(agy_sync.record_import_attempt(state, cid, v1, now=1000.0))
        self.assertFalse(agy_sync.is_loop_guard_blocked(state, cid, v1, now=1010.0))
        self.assertFalse(agy_sync.record_import_attempt(state, cid, v1, now=1050.0))
        self.assertFalse(agy_sync.is_loop_guard_blocked(state, cid, v1, now=1060.0))

        # 3rd identical import within 10m trips circuit breaker for 1h
        self.assertTrue(agy_sync.record_import_attempt(state, cid, v1, now=1100.0))
        self.assertTrue(agy_sync.is_loop_guard_blocked(state, cid, v1, now=1200.0))

        # A genuinely newer version is NOT blocked by the stale version's cooldown
        self.assertFalse(agy_sync.is_loop_guard_blocked(state, cid, v2, now=1200.0))
        # Cooldown expires after 1 hour
        self.assertFalse(agy_sync.is_loop_guard_blocked(state, cid, v1, now=5000.0))

    def test_conflict_backup_and_pending_strategy_config(self):
        cid = "dddddddd-eeee-ffff-0000-111111111111"
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cfg_path = root / "config.json"
            cfg_path.write_text(
                json.dumps(
                    {
                        "machine_name": "Studio",
                        "sync": {"pending_strategy": "idle_auto_refresh", "idle_refresh_sec": 180},
                    }
                ),
                encoding="utf-8",
            )
            cfg = agy_sync.load_config(cfg_path)
            self.assertEqual(cfg["sync"]["pending_strategy"], "idle_auto_refresh")
            self.assertEqual(cfg["sync"]["idle_refresh_sec"], 180.0)
            self.assertTrue(cfg["sync"]["conflict_backup_enabled"])

            db_file = root / ("%s.db" % cid)
            db_file.write_bytes(b"old-local-branch-data")
            orig_cb_dir = agy_sync.CONFLICT_BACKUP_DIR
            try:
                agy_sync.CONFLICT_BACKUP_DIR = root / "conflict-backups"
                bk = agy_sync.backup_before_overwrite(db_file, cid)
                self.assertIsNotNone(bk)
                self.assertTrue(bk.exists())
                self.assertEqual(bk.read_bytes(), b"old-local-branch-data")
            finally:
                agy_sync.CONFLICT_BACKUP_DIR = orig_cb_dir

    def test_rsync_brain_excludes_top_level_system_generated_messages(self):
        """Regression test: macOS openrsync must NOT sync .system_generated/messages/ (prevents re-queued messages)."""
        with tempfile.TemporaryDirectory() as td:
            src = Path(td) / "src_brain"
            dst = Path(td) / "dst_brain"
            (src / ".system_generated" / "messages").mkdir(parents=True)
            (src / ".system_generated" / "steps").mkdir(parents=True)
            (src / ".system_generated" / "logs").mkdir(parents=True)
            (src / ".system_generated" / "messages" / "queued.json").write_text('{"id":"1"}', encoding="utf-8")
            (src / ".system_generated" / "messages" / "read.json").write_text('{}', encoding="utf-8")
            (src / ".system_generated" / "steps" / "step1.json").write_text('{}', encoding="utf-8")
            (src / ".system_generated" / "logs" / "transcript.jsonl").write_text('ok\n', encoding="utf-8")
            (src / ".system_generated" / "logs" / "transcript_full.jsonl").write_text('big\n', encoding="utf-8")
            (src / "plan.md").write_text("# Plan\n", encoding="utf-8")

            ok = agy_sync.run_rsync(
                "%s/" % str(src),
                "%s/" % str(dst),
                excludes=agy_sync.BRAIN_EXCLUDES,
                update=True,
            )
            self.assertTrue(ok)
            self.assertTrue((dst / "plan.md").exists())
            self.assertTrue((dst / ".system_generated" / "logs" / "transcript.jsonl").exists())
            self.assertFalse((dst / ".system_generated" / "messages").exists())
            self.assertFalse((dst / ".system_generated" / "steps").exists())
            self.assertFalse((dst / ".system_generated" / "logs" / "transcript_full.jsonl").exists())

    def test_pre_invocation_hook_fork_guard_and_inline_notice(self):
        scripts_dir = REPO_ROOT / "scripts"
        if str(scripts_dir) not in sys.path:
            sys.path.insert(0, str(scripts_dir))
        import pre_invocation_hook as hook

        cid_pending = "eeeeeeee-ffff-0000-1111-222222222222"
        cid_other = "ffffffff-0000-1111-2222-333333333333"

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            p_meta = root / "pending" / "meta"
            p_meta.mkdir(parents=True)
            cfg_file = root / "config.json"
            bypass_file = root / "hook_bypass.json"

            cfg_file.write_text(
                json.dumps({"machine_name": "Laptop", "sync": {"on_pending_send": "ask"}}),
                encoding="utf-8",
            )
            (p_meta / ("%s.json" % cid_pending)).write_text(
                json.dumps({"cid": cid_pending, "steps": 42, "mtime": 1700000000.0, "origin": "Studio", "title": "Test Topic"}),
                encoding="utf-8",
            )

            orig_pm, orig_cfg, orig_bp = hook.PENDING_META_DIR, hook.CONFIG_FILE, hook.BYPASS_FILE
            try:
                hook.PENDING_META_DIR = p_meta
                hook.CONFIG_FILE = cfg_file
                hook.BYPASS_FILE = bypass_file

                # 1. Another conversation -> non-blocking zero-token inline notice
                out_other = hook.evaluate_hook({"conversationId": cid_other, "invocationNum": 1, "lastUserInput": "hi"}, now=1000.0)
                self.assertNotIn("terminationBehavior", out_other)
                self.assertIn("Test Topic", out_other["injectSteps"][0]["systemMessage"]["metadata"]["user_markdown"])
                self.assertEqual(out_other["injectSteps"][0]["systemMessage"]["systemMessage"], "")

                # 2. Same conversation (first time, mode="ask") -> terminates before model runs
                out_same = hook.evaluate_hook({"conversationId": cid_pending, "invocationNum": 1, "lastUserInput": "continue"}, now=1000.0)
                self.assertEqual(out_same.get("terminationBehavior"), "terminate")
                self.assertIn("首次同步确认", out_same["injectSteps"][0]["errorMessage"]["userMessage"])

                # 3. Deliberate second re-send within 120s -> bypasses cleanly
                out_bypass = hook.evaluate_hook({"conversationId": cid_pending, "invocationNum": 1, "lastUserInput": "continue"}, now=1030.0)
                self.assertEqual(out_bypass, {})

                # 4. Preference reply "每次确认" saves manual mode
                out_manual = hook.evaluate_hook({"conversationId": cid_pending, "invocationNum": 1, "lastUserInput": "每次确认"}, now=1040.0)
                self.assertEqual(out_manual.get("terminationBehavior"), "terminate")
                self.assertEqual(json.loads(cfg_file.read_text(encoding="utf-8"))["sync"]["on_pending_send"], "manual")

                # 5. /sync-apply slash command always passes through unblocked
                out_slash = hook.evaluate_hook({"conversationId": cid_pending, "invocationNum": 1, "lastUserInput": "/sync-apply"}, now=1050.0)
                self.assertEqual(out_slash, {})
            finally:
                hook.PENDING_META_DIR = orig_pm
                hook.CONFIG_FILE = orig_cfg
                hook.BYPASS_FILE = orig_bp


if __name__ == "__main__":
    unittest.main()
