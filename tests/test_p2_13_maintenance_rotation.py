"""P2-13 每日索引检查轮转与公开链接反查索引对账回归测试。

覆盖：
- _daily_index_check 按持久化游标轮转用户、按 per-user 偏移轮转笔记，覆盖所有用户；
  summary 暴露 notes_total/users_total/users_checked/users_sampled/truncated；
- 游标跨调用保留，下一轮从上次用户继续，笔记偏移推进，最终全量覆盖后清空；
- _index_schema_diffs 不因首个用户或异常中断，按游标轮转检查后续用户与 public_index；
- _reconcile_publish_by_note_index 回填/修复/清理 stale 指针并写就绪标记；
- maintenance handler 对 S3ConfigError 记录 S3_CONFIG_ERROR 与 S3ConfigError 指标。
"""

from __future__ import annotations

import contextlib
import copy
import importlib.util
import io
import json
import sys
import types
import unittest
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]

if "botocore.exceptions" not in sys.modules:
    boto3_mod = types.ModuleType("boto3")
    boto3_mod.client = lambda *a, **k: None
    boto3_mod.resource = lambda *a, **k: None
    sys.modules["boto3"] = boto3_mod

    class _Key:
        def __init__(self, *a, **k):
            pass

        def eq(self, *a, **k):
            return self

        def begins_with(self, *a, **k):
            return self

    ddb_cond = types.ModuleType("boto3.dynamodb.conditions")
    ddb_cond.Key = _Key
    sys.modules["boto3.dynamodb"] = types.ModuleType("boto3.dynamodb")
    sys.modules["boto3.dynamodb.conditions"] = ddb_cond

    botocore = types.ModuleType("botocore")
    bc_config = types.ModuleType("botocore.config")

    class _Config:
        def __init__(self, *a, **k):
            pass

    bc_config.Config = _Config
    bc_exc = types.ModuleType("botocore.exceptions")

    class ClientError(Exception):
        def __init__(self, response=None, op=""):
            self.response = response or {}
            super().__init__(op)

    bc_exc.ClientError = ClientError
    sys.modules["botocore"] = botocore
    sys.modules["botocore.config"] = bc_config
    sys.modules["botocore.exceptions"] = bc_exc

sys.path.insert(0, str(ROOT / "layers" / "cloudjian-common" / "python"))
from cloudjian_common import common, const, ddb_domains as ddbx  # noqa: E402

sys.path.insert(0, str(ROOT / "src" / "cloudjian-maintenance"))
_SPEC = importlib.util.spec_from_file_location(
    "cj_p2_13_maintenance",
    ROOT / "src" / "cloudjian-maintenance" / "lambda_funtion.py",
)
MAINT = importlib.util.module_from_spec(_SPEC)
sys.modules["cj_p2_13_maintenance"] = MAINT
_SPEC.loader.exec_module(MAINT)

NOW = 1_700_000_000_000


class PatchCase(unittest.TestCase):
    def setUp(self):
        super().setUp()
        self._patches: list[tuple[Any, str, Any]] = []

    def patch(self, obj, name: str, value: Any):
        self._patches.append((obj, name, getattr(obj, name)))
        setattr(obj, name, value)
        return value

    def tearDown(self):
        for obj, name, original in reversed(self._patches):
            setattr(obj, name, original)
        super().tearDown()


class DailyIndexRotationTest(PatchCase):
    def setUp(self):
        super().setUp()
        self.rows_by_owner = {
            "u1": {f"n{i}": self._row(f"n{i}") for i in range(1, 5)},
            "u2": {f"m{i}": self._row(f"m{i}") for i in range(1, 4)},
            "u3": {f"k{i}": self._row(f"k{i}") for i in range(1, 3)},
        }
        self.store: dict[str, Any] = {}
        self.sampled_ids: list[tuple[str, str]] = []
        self.patch(MAINT, "_owner_prefixes", lambda: ["u1", "u2", "u3"])
        self.patch(MAINT, "_compact_public_index", lambda *a, **k: 0)
        self.patch(MAINT, "_compact_search", lambda *a, **k: 0)
        self.patch(MAINT, "_search_term_diffs", lambda owner, expected, gen=None: [])
        self.patch(MAINT, "_term_diffs", lambda expected, base_fn, prefix, label: [])
        self.patch(
            MAINT,
            "_index_schema_diffs",
            lambda cursor="", limit=None: ([], 0, 0, "", False),
        )
        self.patch(common, "now_ms", lambda: NOW)
        self.patch(common, "get_json", self._get_json)
        self.patch(common, "put_json", self._put_json)
        self.patch(common, "list_common_prefixes", lambda prefix: [f"users/{u}/" for u in self.rows_by_owner])
        self.patch(common, "active_index_generation", lambda owner: "0")
        self.patch(common, "read_refs", lambda owner, gen=None: {"refs": {}})
        self.patch(
            common,
            "read_index_rows",
            lambda owner, missing_ok=True, generation=None: copy.deepcopy(self.rows_by_owner.get(owner, {})),
        )
        self.patch(
            common,
            "get_note_map",
            lambda owner, note_id, generation=None: {"state": const.TARGET_ACTIVE},
        )
        self.patch(common, "get_note", self._get_note)
        self.patch(common, "tokenize", lambda text, unique=False: text.split())

    def _row(self, note_id: str):
        return {
            "note_id": note_id,
            "state": const.TARGET_ACTIVE,
            "version": 1,
            "updated_at": 100,
            "category_path": "",
            "title": f"title {note_id}",
        }

    def _get_note(self, owner, note_id, generation=None):
        row = self.rows_by_owner[owner][note_id]
        frontmatter = {
            "note_id": note_id,
            "version": row["version"],
            "updated_at": row["updated_at"],
            "category": row["category_path"],
            "title": row["title"],
            "tags": [],
        }
        return None, frontmatter, f"body {note_id}", "", '"e"'

    def _get_json(self, key, missing_ok=False):
        return copy.deepcopy(self.store.get(key)), None

    def _put_json(self, key, value, **kwargs):
        self.store[key] = copy.deepcopy(value)

    def _patch_budget(self, sample: int, per_user: int):
        self.patch(const, "DAILY_INDEX_SAMPLE_BUDGET", sample)
        self.patch(const, "DAILY_INDEX_PER_USER_SAMPLE", per_user)

    def test_budgeted_rotation_reports_coverage_and_persists_cursor(self):
        self._patch_budget(3, 2)
        first = MAINT._daily_index_check()
        self.assertEqual(first["sampled"], 3)
        self.assertEqual(first["notes_total"], 9)
        self.assertEqual(first["users_total"], 3)
        self.assertEqual(first["users_checked"], 3)
        self.assertEqual(first["users_sampled"], 2)
        self.assertTrue(first["truncated"])
        cursor = self.store[const.MAINTENANCE_INDEX_CURSOR]
        self.assertEqual(cursor["user_cursor"], "u3")
        self.assertEqual(cursor["note_offsets"], {"u1": "n2", "u2": "m1"})

        second = MAINT._daily_index_check()
        self.assertEqual(second["sampled"], 3)
        self.assertEqual(second["users_checked"], 3)
        self.assertEqual(second["users_sampled"], 2)
        self.assertTrue(second["truncated"])
        cursor2 = self.store[const.MAINTENANCE_INDEX_CURSOR]
        self.assertEqual(cursor2["user_cursor"], "u2")
        self.assertEqual(cursor2["note_offsets"], {"u1": "n3", "u2": "m1"})

    def test_full_budget_covers_every_note_and_clears_cursor(self):
        self._patch_budget(3, 2)
        MAINT._daily_index_check()
        self._patch_budget(100, 20)
        result = MAINT._daily_index_check()
        self.assertEqual(result["sampled"], 9)
        self.assertEqual(result["notes_total"], 9)
        self.assertEqual(result["users_total"], 3)
        self.assertEqual(result["users_checked"], 3)
        self.assertEqual(result["users_sampled"], 3)
        self.assertFalse(result["truncated"])
        cursor = self.store[const.MAINTENANCE_INDEX_CURSOR]
        self.assertEqual(cursor["user_cursor"], "")
        self.assertEqual(cursor["note_offsets"], {})

    def test_zero_budget_is_explicitly_truncated(self):
        self._patch_budget(0, 20)
        result = MAINT._daily_index_check()
        self.assertEqual(result["sampled"], 0)
        self.assertEqual(result["notes_total"], 9)
        self.assertTrue(result["truncated"])
        self.assertEqual(result["users_checked"], 3)
        self.assertEqual(result["users_sampled"], 0)


class SchemaRotationTest(PatchCase):
    def setUp(self):
        super().setUp()
        self.owners = ["u1", "u2", "u3", "u4"]
        self.columns_by_key = {
            "b/u1.parquet": list(common.SEARCH_INDEX_COLUMNS),
            "b/u2.parquet": ["term"],
            "b/u4.parquet": list(common.SEARCH_INDEX_COLUMNS),
            "s/u4.parquet": list(common.SEARCH_SEGMENT_COLUMNS) + ["bogus"],
            "pub/base/00.parquet": list(common.SEARCH_INDEX_COLUMNS),
        }
        self.patch(MAINT, "_owner_prefixes", lambda: list(self.owners))
        self.patch(common, "active_index_generation", self._generation)
        self.patch(common, "search_base_prefix", lambda owner, gen=None: f"b/{owner}")
        self.patch(common, "search_segments_prefix", lambda owner, gen=None: f"s/{owner}")
        self.patch(common, "public_index_active_generation", lambda: "0")
        self.patch(common, "public_index_base_prefix", lambda gen=None: "pub/base/")
        self.patch(common, "public_index_segments_prefix", lambda gen=None: "pub/segments/")
        self.patch(common, "list_all", self._list_all)
        self.patch(common, "parquet_columns", self._columns)

    def _generation(self, owner):
        if owner == "u3":
            raise RuntimeError("generation read failed")
        return "0"

    def _list_all(self, prefix):
        if prefix == "b/u1":
            return [{"key": "b/u1.parquet"}]
        if prefix == "b/u2":
            return [{"key": "b/u2.parquet"}]
        if prefix == "s/u2":
            return []
        if prefix == "b/u3":
            raise RuntimeError("list failed")
        if prefix == "b/u4":
            return [{"key": "b/u4.parquet"}]
        if prefix == "s/u4":
            return [{"key": "s/u4.parquet"}]
        if prefix == "pub/base/":
            return [{"key": "pub/base/00.parquet"}]
        return []

    def _columns(self, key, missing_ok=False):
        return self.columns_by_key.get(key)

    def test_continues_past_first_user_and_reports_all_diffs(self):
        diffs, checked, total, next_cursor, truncated = MAINT._index_schema_diffs("", 10)
        self.assertEqual(checked, 4)
        self.assertEqual(total, 4)
        self.assertEqual(next_cursor, "")
        self.assertFalse(truncated)
        joined = "\n".join(diffs)
        self.assertIn("users/u2/search/base", joined)
        self.assertIn("users/u3/search/schema (RuntimeError)", joined)
        self.assertIn("users/u4/search/segments", joined)
        self.assertNotIn("users/u1/search", joined)
        self.assertEqual(len(diffs), 3)

    def test_budget_and_cursor_rotate_through_users(self):
        diffs, checked, total, next_cursor, truncated = MAINT._index_schema_diffs("u2", 2)
        self.assertEqual(checked, 2)
        self.assertEqual(total, 4)
        self.assertTrue(truncated)
        self.assertEqual(next_cursor, "u4")
        self.assertEqual(len(diffs), 2)
        self.assertIn("users/u2/search/base", "\n".join(diffs))
        self.assertIn("users/u3/search/schema", "\n".join(diffs))

        diffs2, checked2, total2, next_cursor2, truncated2 = MAINT._index_schema_diffs("u4", 2)
        self.assertEqual(checked2, 2)
        self.assertEqual(next_cursor2, "u2")
        self.assertTrue(truncated2)
        self.assertIn("users/u4/search/segments", "\n".join(diffs2))

    def test_public_index_schema_diff_always_checked(self):
        self.columns_by_key["pub/base/00.parquet"] = ["term", "note_id"]
        diffs, *_rest = MAINT._index_schema_diffs("u1", 1)
        self.assertIn("public_index/base", "\n".join(diffs))


class PublishByNoteReconcileTest(PatchCase):
    def setUp(self):
        super().setUp()
        self.store: dict[str, Any] = {}
        self.deleted: list[str] = []
        self.patch(common, "now_ms", lambda: NOW)
        self.patch(common, "active_index_generation", lambda owner: const.DEFAULT_INDEX_GENERATION)
        self.patch(common, "list_all", self._list_all)
        self.patch(common, "get_json", self._get_json)
        self.patch(common, "put_json", self._put_json)
        self.patch(common, "delete", self._delete)

    def _list_all(self, prefix):
        if prefix == const.PUBLINKS:
            return [{"key": key} for key in sorted(self.store) if key.startswith(const.PUBLINKS)]
        if prefix == const.PUBLINK_BY_NOTE:
            return [
                {"key": key}
                for key in sorted(self.store)
                if key.startswith(const.PUBLINK_BY_NOTE) and key != const.PUBLINK_BY_NOTE_META
            ]
        return []

    def _get_json(self, key, missing_ok=False):
        return copy.deepcopy(self.store.get(key)), None

    def _put_json(self, key, value, **kwargs):
        self.store[key] = copy.deepcopy(value)

    def _delete(self, key):
        self.deleted.append(key)
        self.store.pop(key, None)

    def _link(self, token: str, note_id: str, owner: str, status: str = "active", expires_at: Any = None):
        return {
            "status": status,
            "expires_at": expires_at,
            "note_id": note_id,
            "owner_uuid": owner,
            "token": token,
        }

    def test_backfills_repairs_and_removes_stale_pointers(self):
        self.store[common.publish_key("tok1")] = self._link("tok1", "n1", "u1")
        self.store[common.publish_key("tok2")] = self._link("tok2", "n2", "u2", expires_at=NOW + 1000)
        self.store[common.publish_key("tok_expired")] = self._link(
            "tok_expired", "n3", "u1", expires_at=NOW - 1
        )
        self.store[common.publish_key("tok_revoked")] = self._link(
            "tok_revoked", "n4", "u1", status="revoked"
        )
        # n1 现有指向失效 token 的旧指针 → 应修复为 tok1
        self.store[common.publish_by_note_key("n1")] = {
            "note_id": "n1",
            "owner_uuid": "u1",
            "token": "tok_old",
        }
        # n2 已正确指向 tok2 → 跳过
        self.store[common.publish_by_note_key("n2")] = {
            "note_id": "n2",
            "owner_uuid": "u2",
            "token": "tok2",
        }
        # n6 指针指向同笔记另一个仍有效 token → 不覆盖
        self.store[common.publish_key("tok6a")] = self._link("tok6a", "n6", "u6")
        self.store[common.publish_key("tok6b")] = self._link("tok6b", "n6", "u6")
        self.store[common.publish_by_note_key("n6")] = {
            "note_id": "n6",
            "owner_uuid": "u6",
            "token": "tok6a",
        }
        # n5 指针指向已失效/不存在 token → 清理
        self.store[common.publish_by_note_key("n5")] = {
            "note_id": "n5",
            "owner_uuid": "u5",
            "token": "tok_dead",
        }
        # 忽略 _owners 与 _by_note 自身
        self.store[f"{const.PUBLINKS}_owners/u1.json"] = {"token": "ignored"}
        self.store[f"{const.PUBLINKS}readme.txt"] = "x"

        result = MAINT._reconcile_publish_by_note_index()
        self.assertEqual(result["active_links"], 3)
        self.assertEqual(result["indexed"], 1)  # n1 修复
        self.assertEqual(result["skipped"], 1)  # n6 指向另一个仍有效 token，不覆盖
        self.assertEqual(result["stale_removed"], 1)
        self.assertEqual(result["owners_indexed"], 3)
        self.assertEqual(result["marker_written"], 1)
        u1_owner = self.store[common.publish_owner_key("u1", const.DEFAULT_INDEX_GENERATION)]
        self.assertEqual(
            {entry["token"]: entry["status"] for entry in u1_owner["tokens"]},
            {"tok1": "active", "tok_expired": "active", "tok_revoked": "revoked"},
        )
        self.assertEqual(self.store[common.publish_by_note_key("n1")]["token"], "tok1")
        self.assertEqual(self.store[common.publish_by_note_key("n2")]["token"], "tok2")
        self.assertEqual(self.store[common.publish_by_note_key("n6")]["token"], "tok6a")
        self.assertNotIn(common.publish_by_note_key("n5"), self.store)
        self.assertNotIn(common.publish_by_note_key("n3"), self.store)
        self.assertNotIn(common.publish_by_note_key("n4"), self.store)
        self.assertIn(const.PUBLINK_BY_NOTE_META, self.store)
        self.assertEqual(self.store[const.PUBLINK_BY_NOTE_META]["active_links"], 3)
        self.assertIn(common.publish_by_note_key("n5"), self.deleted)
        second = MAINT._reconcile_publish_by_note_index()
        self.assertEqual(second["owners_indexed"], 0)
        self.assertEqual(second["owners_skipped"], 3)

    def test_marker_write_failure_is_soft_logged(self):
        self.store[common.publish_key("tok1")] = self._link("tok1", "n1", "u1")
        real_put = self._put_json

        def put_json(key, value, **kwargs):
            if key == const.PUBLINK_BY_NOTE_META:
                raise RuntimeError("marker failed")
            real_put(key, value, **kwargs)

        self.patch(common, "put_json", put_json)
        token = common.begin_log_capture()
        try:
            result = MAINT._reconcile_publish_by_note_index()
            soft = common.end_log_capture(token)
        finally:
            token = None
        self.assertEqual(result["marker_written"], 0)
        self.assertEqual(soft.get("publink_by_note_marker_failed"), "RuntimeError")

    def test_daily_reconcile_exposes_publink_index_counts(self):
        self.patch(common, "read_registry", lambda: [{"user_uuid": "u1"}])
        self.patch(ddbx, "scan_all_shares", lambda: [])
        self.patch(MAINT, "_queue_expired_trash_purges", lambda: {"users": 0, "notes": 0})
        self.patch(
            MAINT,
            "_reconcile_publish_by_note_index",
            lambda: {
                "active_links": 2,
                "indexed": 1,
                "skipped": 1,
                "stale_removed": 3,
                "marker_written": 1,
            },
        )
        self.patch(MAINT, "_backfill_ip_regions", lambda rows: {"ip_regions_backfilled": 0, "ip_region_users": 0, "ip_region_failed": 0})
        self.patch(MAINT, "_requeue_stuck_jobs", lambda: {"stuck_jobs": 0, "stuck_jobs_requeued": 0, "stuck_job_requeue_failed": 0})
        summary = MAINT._daily_reconcile()
        self.assertEqual(summary["publinks_active"], 2)
        self.assertEqual(summary["publinks_indexed"], 1)
        self.assertEqual(summary["publinks_stale_removed"], 3)
        self.assertEqual(summary["publinks_owners_indexed"], 0)
        self.assertTrue(summary["publinks_index_ready"])


class DailyReconcileRecoveryTest(PatchCase):
    def test_auth_pending_stats_flags_only_stale_rows(self):
        rows = [
            {"user_uuid": "active"},
            {"user_uuid": "fresh", "auth_pending": "password_change", "auth_pending_at": NOW - 60_000},
            {"user_uuid": "stale", "auth_pending": "user_update", "auth_pending_at": NOW - 11 * 60_000},
            {"user_uuid": "missing_at", "auth_pending": "user_update"},
        ]
        pending, stale = MAINT._auth_pending_stats(rows, NOW)
        self.assertEqual((pending, stale), (3, 2))

    def test_backfill_ip_regions_updates_only_unknown_public_locations(self):
        rows = [
            {
                "user_uuid": "u1",
                "updated_at": 123,
                "access_logs": [
                    {"ip": "8.8.8.8", "location": "未知地区", "accessed_at": 1},
                    {"ip": "1.1.1.1", "location": "日本 · 东京", "accessed_at": 2},
                ],
            }
        ]
        calls = []
        self.patch(common, "region_of_ip", lambda ip: "美国 · 加利福尼亚" if ip == "8.8.8.8" else "未知地区")
        self.patch(
            common,
            "update_registry_fields",
            lambda owner, sets, **kw: calls.append((owner, sets, kw)) or True,
        )
        result = MAINT._backfill_ip_regions(rows)
        self.assertEqual(result["ip_regions_backfilled"], 1)
        self.assertEqual(result["ip_region_users"], 1)
        owner, sets, kwargs = calls[0]
        self.assertEqual(owner, "u1")
        self.assertEqual(sets["access_logs"][0]["location"], "美国 · 加利福尼亚")
        self.assertEqual(sets["access_logs"][1]["location"], "日本 · 东京")
        self.assertEqual(kwargs["expected_updated_at"], 123)

    def test_requeue_stuck_jobs_invokes_continue_and_skips_expired(self):
        jobs = [
            {"job_id": "J1", "owner_uuid": "u1", "expires_at": NOW + 1000},
            {"job_id": "J2", "owner_uuid": "u2", "expires_at": NOW - 1},
        ]
        calls = []
        self.patch(common, "now_ms", lambda: NOW)
        self.patch(MAINT, "_scan_stuck_jobs", lambda cutoff: jobs)
        self.patch(common, "invoke_job_worker", lambda job_id, reason, owner=None: calls.append((job_id, reason, owner)))
        result = MAINT._requeue_stuck_jobs()
        self.assertEqual(result["stuck_jobs"], 2)
        self.assertEqual(result["stuck_jobs_requeued"], 1)
        self.assertEqual(calls, [("J1", "continue", "u1")])

    def test_handler_emits_drift_and_pending_metrics(self):
        self.patch(
            MAINT,
            "_daily_index_check",
            lambda: {"diffs": 2, "samples": [], "repaired": False},
        )
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            MAINT.handler(
                {"source": "aws.scheduler", "task": "daily_index_check", "schedule": "rate(1 day)"},
                None,
            )
        log = [json.loads(line) for line in buf.getvalue().splitlines() if line.strip()][-1]
        self.assertEqual(log["IndexDrift"], 1)
        self.assertIn({"Name": "IndexDrift", "Unit": "Count"}, log["_aws"]["CloudWatchMetrics"][0]["Metrics"])

        self.patch(
            MAINT,
            "_daily_reconcile",
            lambda: {"auth_pending_stale": 1, "stuck_jobs_requeued": 1},
        )
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            MAINT.handler(
                {"source": "aws.scheduler", "task": "daily_reconcile", "schedule": "rate(1 day)"},
                None,
            )
        log = [json.loads(line) for line in buf.getvalue().splitlines() if line.strip()][-1]
        self.assertEqual(log["AuthPendingStale"], 1)
        self.assertEqual(log["StuckJobs"], 1)


class MaintenanceS3ConfigErrorTest(PatchCase):
    def test_handler_reports_s3_config_error_with_metric(self):
        self.patch(MAINT, "_daily_reconcile", lambda: (_ for _ in ()).throw(common.S3ConfigError("NoSuchBucket")))
        event = {"source": "aws.scheduler", "task": "daily_reconcile", "schedule": "rate(1 day)"}
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            result = MAINT.handler(event, None)
        self.assertFalse(result["ok"])
        self.assertEqual(result["status"], "failed")
        lines = [json.loads(line) for line in buf.getvalue().splitlines() if line.strip()]
        log = lines[-1]
        self.assertEqual(log["error_code"], const.LOG_CODE_S3_CONFIG_ERROR)
        self.assertEqual(log[const.METRIC_S3_CONFIG_ERROR], 1)
        self.assertIn(
            {"Name": const.METRIC_S3_CONFIG_ERROR, "Unit": "Count"},
            log["_aws"]["CloudWatchMetrics"][0]["Metrics"],
        )


if __name__ == "__main__":
    unittest.main()
