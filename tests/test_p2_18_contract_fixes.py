"""P2/P3 契约修复回归测试。

覆盖：
- POST /notes 共享 edit 分支要求目标笔记本已存在，缺失嵌套路径 404 且不自动建目录；
- DELETE /notes/{note_id}/versions/{ts} 对非 active 笔记按 404 NOTE_NOT_FOUND；
- POST /notes/{note_id}/versions/{ts}/restore 按保存口径追加 contributors。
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


CREATE_MOD = _load_route("cj_p2_18_notes_create", "cloudjian-post-notes_create")
DELETE_MOD = _load_route("cj_p2_18_versions_delete", "cloudjian-delete-versions_delete")
RESTORE_MOD = _load_route("cj_p2_18_versions_restore", "cloudjian-post-versions_restore")

CALLER = "caller-uuid"
OWNER = "owner-uuid"
SHARE_ID = "share-1"
NOTE_ID = "01ARZ3NDEKTSV4RRFFQ69G5FAV"
TS = "1795741200000"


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


class NotesCreateSharedDirTest(PatchCase):
    def _patch_share(self):
        self.patch(common, "find_incoming_shares", lambda caller: [{"share_id": SHARE_ID, "owner_uuid": OWNER}])
        self.patch(
            common,
            "get_share_record",
            lambda owner, share_id: {
                "share_id": share_id,
                "owner_uuid": OWNER,
                "grantee_uuid": CALLER,
                "status": const.TARGET_ACTIVE,
                "target_type": "dir",
                "target_dir": "root",
                "level": "edit",
            },
        )
        self.patch(common, "account_readable", lambda owner, cache=None: True)

    def test_shared_edit_missing_nested_dir_returns_404_without_creating_dirs(self):
        self._patch_share()
        self.patch(common, "dir_exists", lambda owner, path: False)
        self.patch(
            common,
            "ensure_ancestor_dirs",
            lambda *a, **k: (_ for _ in ()).throw(AssertionError("auto create dir")),
        )
        self.patch(common, "auth_guard", lambda event, **kw: {"user_uuid": CALLER})
        self.patch(
            common,
            "parse_json_body",
            lambda event: {"share_id": SHARE_ID, "category_path": "root/sub", "title": "t", "content": "x"},
        )
        self.patch(common, "validate_category_path", lambda value, code="NOTE_PATH_INVALID": value)
        self.patch(common, "normalize_title", lambda value: "t")
        self.patch(common, "parse_tags", lambda value: [])
        self.patch(common, "validate_lang", lambda value: "unknown")
        with self.assertRaises(common.ApiError) as ctx:
            CREATE_MOD.logic({"headers": {}})
        self.assertEqual(ctx.exception.status, 404)
        self.assertEqual(ctx.exception.code, "DIR_NOT_FOUND")

    def test_shared_edit_existing_nested_dir_allowed(self):
        self._patch_share()
        self.patch(common, "dir_exists", lambda owner, path: path == "root/sub")
        self.assertEqual(CREATE_MOD._resolve_owner(CALLER, "root/sub", SHARE_ID), OWNER)


class VersionsDeleteStateTest(PatchCase):
    def _base(self):
        self.patch(common, "auth_guard", lambda event: {"user_uuid": OWNER})
        self.patch(common, "path_params", lambda event: {"note_id": NOTE_ID, "ts": TS})
        self.patch(common, "find_note_owner", lambda caller, note_id: OWNER)
        self.patch(common, "rebuild_conflict", lambda owner: None)

        @contextlib.contextmanager
        def guard(owner, wait_sec=2.0):
            yield "online"

        self.patch(common, "rebuild_write_guard", guard)
        self.patch(common, "active_index_generation", lambda owner: "0")

    def test_trashed_note_returns_404_without_reading_or_deleting_version(self):
        self._base()
        self.patch(
            common,
            "get_note_map",
            lambda owner, note_id, generation=None: {"state": const.TARGET_TRASHED},
        )
        self.patch(common, "head", lambda key: (_ for _ in ()).throw(AssertionError("head")))
        self.patch(common, "delete", lambda *a, **k: (_ for _ in ()).throw(AssertionError("delete")))
        with self.assertRaises(common.ApiError) as ctx:
            DELETE_MOD.logic({"headers": {}})
        self.assertEqual(ctx.exception.status, 404)
        self.assertEqual(ctx.exception.code, "NOTE_NOT_FOUND")

    def test_active_note_deletes_version(self):
        self._base()
        self.patch(
            common,
            "get_note_map",
            lambda owner, note_id, generation=None: {"state": const.TARGET_ACTIVE},
        )
        self.patch(common, "head", lambda key: {"etag": '"e"'})
        deleted: list[str] = []
        self.patch(common, "delete", lambda key: deleted.append(key))
        self.patch(common, "attach_log", lambda *a, **k: None)
        response = DELETE_MOD.logic({"headers": {}})
        self.assertEqual(response.status, 204)
        self.assertEqual(deleted, [common.version_key(OWNER, NOTE_ID, TS)])


class VersionsRestoreContributorsTest(PatchCase):
    def _run_restore(self, current_contributors: list[str], caller: str) -> dict[str, Any]:
        captured: dict[str, Any] = {}
        self.patch(common, "auth_guard", lambda event: {"user_uuid": caller})
        self.patch(common, "path_params", lambda event: {"note_id": NOTE_ID, "ts": TS})
        self.patch(common, "parse_json_body", lambda event: {"base_version": 1})
        self.patch(common, "find_note_owner", lambda user, note_id: OWNER)
        self.patch(common, "note_job_conflict", lambda owner, note_id: None)

        @contextlib.contextmanager
        def lock(owner, note_id):
            yield

        self.patch(common, "note_write_lock", lock)
        self.patch(common, "active_index_generation", lambda owner: "0")
        self.patch(common, "public_index_write_generation", lambda: "0")
        pointer = {
            "note_id": NOTE_ID,
            "key": "users/owner/notes/a.md",
            "category_path": "",
            "state": const.TARGET_ACTIVE,
        }
        self.patch(common, "get_note_map", lambda owner, note_id, generation=None: pointer)
        self.patch(common, "require_note_access", lambda *a, **k: None)
        current_fm = {
            "note_id": NOTE_ID,
            "title": "Current",
            "slug": "a",
            "category": "",
            "version": 1,
            "tags": [],
            "lang": "zh",
            "contributors": current_contributors,
        }
        self.patch(
            common,
            "get_note",
            lambda owner, note_id, generation=None: (pointer, current_fm, "old body", "old text", '"e1"'),
        )
        self.patch(common, "save_version_snapshot", lambda *a, **k: (True, TS))
        self.patch(common, "now_ms", lambda: 2000)
        target_doc = common.render_document({"title": "Target", "tags": ["t"], "lang": "en"}, "target body")
        self.patch(common, "get_object", lambda key, missing_ok=True: {"body": target_doc.encode("utf-8")})

        def put_bytes(key, data, *args, **kwargs):
            captured["body"] = data
            return '"e2"'

        self.patch(common, "put_bytes", put_bytes)
        self.patch(common, "note_index_row", lambda *a, **k: {})
        self.patch(common, "update_index_row", lambda *a, **k: True)
        self.patch(common, "write_search_update", lambda *a, **k: None)
        self.patch(common, "sync_note_asset_refs", lambda *a, **k: None)
        self.patch(common, "attach_log", lambda *a, **k: None)
        response = RESTORE_MOD.logic({"headers": {}})
        self.assertEqual(response.status, 200)
        fm, _body = common.document_from_bytes(captured["body"])
        return fm

    def test_restore_appends_caller_after_owner(self):
        fm = self._run_restore([OWNER], "editor-uuid")
        self.assertEqual(fm["contributors"], [OWNER, "editor-uuid"])
        self.assertEqual(fm["updated_by"], "editor-uuid")

    def test_restore_repairs_missing_owner_and_dedupes_caller(self):
        fm = self._run_restore(["editor-uuid"], "editor-uuid")
        self.assertEqual(fm["contributors"], [OWNER, "editor-uuid"])


if __name__ == "__main__":
    unittest.main()
