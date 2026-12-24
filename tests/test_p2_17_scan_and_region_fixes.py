"""P2 反查/扫描路径与归属地异步回填回归测试。

覆盖：
- DELETE /assets 只按当前用户前缀查询，不存在与非 owner 统一 404，不再全量扫描前缀；
- admin 用户列表 / profile 访问记录只读已回填的 access_logs 归属地，不在请求路径调用第三方；
- notes_create 建索引失败时回滚正文对象，条件失败不删除既有索引行；
- files_url 公开链接有效性优先走 _by_note 反查，索引就绪后不再读笔记正文；
- dirs_list 共享根按 owner 复用索引/目录聚合结果，note 级共享读索引行而非正文；
- jobs 索引重建一次扫描 publinks 归集所有 owner token。

运行：python -m unittest discover -s tests -v
"""

from __future__ import annotations

import contextlib
import importlib.util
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
from cloudjian_common import common, const  # noqa: E402


def _load_route(name: str, relative: str):
    path = ROOT / "src" / relative / "lambda_funtion.py"
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


ADMIN_MOD = _load_route("cj_p2_17_admin_users", "cloudjian-get-admin_users_list")
ACCESS_MOD = _load_route("cj_p2_17_access_logs", "cloudjian-get-profile_access_logs")
ASSETS_MOD = _load_route("cj_p2_17_assets_delete", "cloudjian-delete-assets_delete")
CREATE_MOD = _load_route("cj_p2_17_notes_create", "cloudjian-post-notes_create")
FILES_MOD = _load_route("cj_p2_17_files_url", "cloudjian-get-files_url")
DIRS_MOD = _load_route("cj_p2_17_dirs_list", "cloudjian-get-dirs_list")
JOBS_MOD = _load_route("cj_p2_17_jobs_run", "cloudjian-jobs_run")

ULID = "01JCG4A9P3R5S7W9W1Y3Z5B7C1"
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


class RegionLookupTest(PatchCase):
    def test_admin_last_login_region_uses_stored_log_and_never_calls_third_party(self):
        rows = [
            {
                "user_uuid": "u1",
                "username": "alice",
                "created_at": 1,
                "last_login_ip": "8.8.8.8",
                "access_logs": [{"ip": "8.8.8.8", "location": "美国 · 加利福尼亚", "accessed_at": 1}],
            },
            {
                "user_uuid": "u2",
                "username": "bob",
                "created_at": 2,
                "last_login_ip": "9.9.9.9",
                "access_logs": [],
            },
        ]
        self.patch(common, "auth_guard", lambda event, require_admin=False: {"user_uuid": "admin"})
        self.patch(common, "parse_query", lambda event, code=None: {})
        self.patch(common, "read_registry", lambda: rows)
        self.patch(common, "attach_log", lambda *a, **k: None)
        self.patch(common, "ok", lambda body, **k: {"body": body})
        self.patch(common, "region_of_ip", lambda ip: (_ for _ in ()).throw(AssertionError("third-party call")))
        result = ADMIN_MOD.logic({"headers": {}, "queryStringParameters": {}})
        by_user = {item["user_uuid"]: item for item in result["body"]["items"]}
        self.assertEqual(by_user["u1"]["last_login_region"], "美国 · 加利福尼亚")
        self.assertEqual(by_user["u2"]["last_login_region"], "未知地区")
        self.assertEqual(ADMIN_MOD._last_login_region({"last_login_ip": ""}), None)

    def test_profile_access_logs_current_location_uses_effective_access_log(self):
        row = {
            "access_logs": [
                {"ip": "8.8.8.8", "location": "日本 · 东京", "accessed_at": 10},
                {"ip": "8.8.8.8", "location": "未知地区", "accessed_at": 5},
            ]
        }
        self.patch(common, "auth_guard", lambda event: {"user_uuid": "u1"})
        self.patch(common, "registry_row", lambda owner: row)
        self.patch(common, "client_ip", lambda event: "8.8.8.8")
        self.patch(common, "attach_log", lambda *a, **k: None)
        self.patch(common, "ok", lambda body, **k: {"body": body})
        self.patch(common, "region_of_ip", lambda ip: (_ for _ in ()).throw(AssertionError("third-party call")))
        result = ACCESS_MOD.logic({"headers": {}})
        self.assertEqual(result["body"]["current"]["location"], "日本 · 东京")
        self.patch(common, "client_ip", lambda event: "1.1.1.1")
        result = ACCESS_MOD.logic({"headers": {}})
        self.assertEqual(result["body"]["current"]["location"], "未知地区")

    def test_admin_last_login_region_normalizes_legacy_traditional_text(self):
        row = {
            "last_login_ip": "8.8.8.8",
            "access_logs": [{"ip": "8.8.8.8", "location": "日本 · 東京都"}],
        }
        self.assertEqual(ADMIN_MOD._last_login_region(row), "日本 · 东京都")

    def test_profile_access_logs_normalizes_legacy_traditional_text_without_mutating_row(self):
        row = {
            "access_logs": [
                {
                    "log_id": "x",
                    "app": "Web",
                    "accessed_at": 10,
                    "ip": "8.8.8.8",
                    "location": "美国 · 聖荷西",
                }
            ]
        }
        self.patch(common, "auth_guard", lambda event: {"user_uuid": "u1"})
        self.patch(common, "registry_row", lambda owner: row)
        self.patch(common, "client_ip", lambda event: "8.8.8.8")
        self.patch(common, "attach_log", lambda *a, **k: None)
        self.patch(common, "ok", lambda body, **k: {"body": body})
        result = ACCESS_MOD.logic({"headers": {}})
        self.assertEqual(result["body"]["current"]["location"], "美国 · 圣荷西")
        self.assertEqual(result["body"]["items"][0]["location"], "美国 · 圣荷西")
        self.assertEqual(row["access_logs"][0]["location"], "美国 · 聖荷西")


class AssetsDeleteLookupTest(PatchCase):
    def test_missing_meta_is_uniform_404_without_prefix_scan(self):
        self.patch(common, "auth_guard", lambda event: {"user_uuid": "u1"})
        self.patch(common, "path_params", lambda event: {"asset_id": ULID})
        self.patch(common, "asset_meta", lambda owner, asset_id: (None, None))
        self.patch(
            common,
            "list_common_prefixes",
            lambda prefix: (_ for _ in ()).throw(AssertionError("prefix scan")),
        )
        with self.assertRaises(common.ApiError) as ctx:
            ASSETS_MOD.logic({"headers": {}})
        self.assertEqual(ctx.exception.status, 404)
        self.assertEqual(ctx.exception.code, "ASSET_NOT_FOUND")

    def test_meta_owner_mismatch_still_forbidden(self):
        self.patch(common, "auth_guard", lambda event: {"user_uuid": "u1"})
        self.patch(common, "path_params", lambda event: {"asset_id": ULID})
        self.patch(common, "asset_meta", lambda owner, asset_id: ({"owner_uuid": "other"}, "e"))
        self.patch(
            common,
            "list_common_prefixes",
            lambda prefix: (_ for _ in ()).throw(AssertionError("prefix scan")),
        )
        with self.assertRaises(common.ApiError) as ctx:
            ASSETS_MOD.logic({"headers": {}})
        self.assertEqual(ctx.exception.status, 403)
        self.assertEqual(ctx.exception.code, "ASSET_FORBIDDEN")


class NotesCreateRollbackTest(PatchCase):
    def test_rollback_deletes_body_and_only_removes_index_on_exception(self):
        deleted: list[str] = []
        removed: list[tuple[str, str]] = []
        self.patch(common, "delete", lambda key: deleted.append(key))
        self.patch(common, "delete_note_map", lambda owner, note_id: removed.append((owner, note_id)))
        CREATE_MOD._rollback_created_note("u1", "n1", "users/u1/notes/a.md", delete_index=True)
        self.assertEqual(deleted, ["users/u1/notes/a.md"])
        self.assertEqual(removed, [("u1", "n1")])
        CREATE_MOD._rollback_created_note("u1", "n1", "users/u1/notes/a.md", delete_index=False)
        self.assertEqual(len(deleted), 2)
        self.assertEqual(len(removed), 1)

    def test_rollback_soft_logs_failures(self):
        logs: list[dict[str, Any]] = []
        self.patch(common, "delete", lambda key: (_ for _ in ()).throw(RuntimeError("s3")))
        self.patch(common, "delete_note_map", lambda owner, note_id: (_ for _ in ()).throw(RuntimeError("ddb")))
        self.patch(common, "record_soft_log", lambda **kw: logs.append(kw))
        CREATE_MOD._rollback_created_note("u1", "n1", "k", delete_index=True)
        self.assertEqual(logs, [{"note_create_rollback_s3_failed": "RuntimeError"}, {"note_create_rollback_index_failed": "RuntimeError"}])


class FilesPublicLinkTest(PatchCase):
    def test_uses_by_note_index_without_reading_note_body(self):
        self.patch(
            common,
            "read_publish_by_note_index",
            lambda note_id: {"owner_uuid": "u1", "token": "tok1"},
        )
        self.patch(common, "publish_by_note_index_ready", lambda: True)
        self.patch(common, "get_note", lambda owner, note_id, generation=None: (_ for _ in ()).throw(AssertionError("body read")))
        self.patch(
            common,
            "get_json",
            lambda key, missing_ok=False: (
                {"status": const.TARGET_ACTIVE, "expires_at": None, "owner_uuid": "u1", "note_id": "n1"},
                "e",
            ),
        )
        self.patch(common, "now_ms", lambda: NOW)
        self.assertTrue(FILES_MOD._public_link_active("u1", "n1"))

    def test_ready_index_missing_pointer_does_not_fallback_to_body(self):
        self.patch(common, "read_publish_by_note_index", lambda note_id: None)
        self.patch(common, "publish_by_note_index_ready", lambda: True)
        self.patch(common, "get_note", lambda owner, note_id, generation=None: (_ for _ in ()).throw(AssertionError("body read")))
        self.assertFalse(FILES_MOD._public_link_active("u1", "n1"))

    def test_pointer_owner_mismatch_rejected(self):
        self.patch(
            common,
            "read_publish_by_note_index",
            lambda note_id: {"owner_uuid": "u2", "token": "tok1"},
        )
        self.patch(common, "publish_by_note_index_ready", lambda: True)
        self.assertFalse(FILES_MOD._public_link_active("u1", "n1"))

    def test_legacy_fallback_when_index_not_ready(self):
        self.patch(common, "read_publish_by_note_index", lambda note_id: None)
        self.patch(common, "publish_by_note_index_ready", lambda: False)
        self.patch(
            common,
            "get_note",
            lambda owner, note_id, generation=None: (None, {"public_token": "tok1"}, "", "", "e"),
        )
        self.patch(
            common,
            "get_json",
            lambda key, missing_ok=False: (
                {"status": const.TARGET_ACTIVE, "expires_at": None, "owner_uuid": "u1", "note_id": "n1"},
                "e",
            ),
        )
        self.patch(common, "now_ms", lambda: NOW)
        self.assertTrue(FILES_MOD._public_link_active("u1", "n1"))


class DirsSharedRootsTest(PatchCase):
    def test_shared_roots_reuses_owner_reads_and_uses_note_row(self):
        shares = [
            {"share_id": "s1", "owner_uuid": "u1", "status": const.TARGET_ACTIVE},
            {"share_id": "s2", "owner_uuid": "u1", "status": const.TARGET_ACTIVE},
            {"share_id": "s3", "owner_uuid": "u1", "status": const.TARGET_ACTIVE},
        ]
        records = {
            "s1": {"owner_uuid": "u1", "owner_name": "owner", "status": const.TARGET_ACTIVE, "target_type": "dir", "target_dir": "A", "level": "read"},
            "s2": {"owner_uuid": "u1", "owner_name": "owner", "status": const.TARGET_ACTIVE, "target_type": "note", "target_note_id": "n1", "level": "read"},
            "s3": {"owner_uuid": "u1", "owner_name": "owner", "status": const.TARGET_ACTIVE, "target_type": "dir", "target_dir": "D", "level": "read"},
        }
        index_calls: list[str] = []
        dir_calls: list[str] = []
        self.patch(common, "find_incoming_shares", lambda user: shares)
        self.patch(common, "get_share_record", lambda owner, share_id: records[share_id])
        self.patch(common, "dir_meta", lambda owner, path: ({"icon": None}, None))
        self.patch(
            common,
            "read_index_rows",
            lambda owner, missing_ok=True: index_calls.append(owner) or {
                "n1": {
                    "note_id": "n1",
                    "state": const.TARGET_ACTIVE,
                    "slug": "hello",
                    "category_path": "A/B",
                    "title": "Hello",
                    "created_at": 1,
                    "updated_at": 2,
                }
            },
        )
        self.patch(common, "list_all_dir_paths", lambda owner: dir_calls.append(owner) or ["D/E"])
        self.patch(common, "get_note_row", lambda owner, note_id: {"state": const.TARGET_ACTIVE, "slug": "shared", "category_path": "A", "title": "Shared", "created_at": 3, "updated_at": 4})
        self.patch(common, "get_note", lambda *a, **k: (_ for _ in ()).throw(AssertionError("body read")))
        self.patch(common, "get_note_map", lambda *a, **k: (_ for _ in ()).throw(AssertionError("pointer read")))
        items = DIRS_MOD._shared_roots("viewer")
        self.assertEqual(index_calls, ["u1"])
        self.assertEqual(dir_calls, ["u1"])
        by_share = {item["share_id"]: item for item in items}
        self.assertTrue(by_share["s1"]["has_children"])
        self.assertEqual(by_share["s2"]["title"], "Shared")
        self.assertEqual(by_share["s2"]["path"], "A/shared.md")
        self.assertTrue(by_share["s3"]["has_children"])


class JobsPublisherOwnerScanTest(PatchCase):
    def test_owner_index_rebuild_scans_publinks_once_for_all_owners(self):
        keys = [
            "publinks/tok1.json",
            "publinks/tok2.json",
            "publinks/_owners/u1.json",
            "publinks/_by_note/n1.json",
        ]
        scan_calls: list[str] = []
        puts: dict[str, Any] = {}

        def list_all(prefix):
            scan_calls.append(prefix)
            return [{"key": key} for key in keys]

        def get_json(key, missing_ok=False):
            if key.endswith("tok1.json"):
                return {"token": "tok1", "owner_uuid": "u1", "note_id": "n1", "status": "active"}, "e"
            if key.endswith("tok2.json"):
                return {"token": "tok2", "owner_uuid": "u2", "note_id": "n2", "status": "revoked"}, "e"
            return None, None

        self.patch(common, "list_all", list_all)
        self.patch(common, "get_json", get_json)
        self.patch(common, "put_json", lambda key, value, **kw: puts.setdefault(key, value))
        self.patch(common, "now_ms", lambda: NOW)
        cache: dict[str, Any] = {}
        JOBS_MOD._rebuild_write_publish_owner("u1", "g1", cache)
        JOBS_MOD._rebuild_write_publish_owner("u2", "g1", cache)
        self.assertEqual(scan_calls, [const.PUBLINKS])
        self.assertEqual(
            puts[common.publish_owner_key("u1", "g1")]["tokens"],
            [{"token": "tok1", "note_id": "n1", "status": "active"}],
        )
        self.assertEqual(
            puts[common.publish_owner_key("u2", "g1")]["tokens"],
            [{"token": "tok2", "note_id": "n2", "status": "revoked"}],
        )


if __name__ == "__main__":
    unittest.main()
